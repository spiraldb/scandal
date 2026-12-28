// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O bitset gather kernel for dictionary-encoded filter codes.

use crate::plan::BoundFieldExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, Extension, Primitive, PrimitiveArray, Struct};
use vortex_array::dtype::PType;
use vortex_array::expr::BoundExpression;
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar_fn::builtin::{compare::Compare, operators::CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{BitBuffer, BufferMut, collect_bool_word};
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_temporal::datetime::AnyTemporal;

/// Compare two independent dictionary domains without materializing either
/// expanded column. Other encodings and null semantics stay with the executor.
pub fn compare_columns(rows: &ArrayRef, expr: &BoundExpression) -> Option<Mask> {
    let op = expr.as_opt::<Compare>()?.operator();
    let fields = rows.as_opt::<Struct>()?;
    let column = |i| {
        let key = expr.child(i);
        let field = fields.unmasked_field(key.physical_field(rows.dtype())?.0);
        let dict = field.as_opt::<Dict>()?;
        let codes = dict.codes().as_opt::<Primitive>()?;
        let mut values = dict.values().clone();
        if let Some(ext) = values.dtype().as_extension_opt() {
            ext.metadata_opt::<AnyTemporal>()?;
            values = values.as_opt::<Extension>()?.storage_array().clone();
        }
        if codes.ptype() != PType::U32 || !values.dtype().is_int() {
            return None;
        }
        Some((
            codes.into_owned(),
            values.as_opt::<Primitive>()?.into_owned(),
        ))
    };
    if expr.child(0).dtype() != expr.child(1).dtype() || expr.child(0).dtype().is_nullable() {
        return None;
    }
    let (a, x) = column(0)?;
    let (b, y) = column(1)?;
    let (a, b) = (a.as_slice::<u32>(), b.as_slice::<u32>());
    let mut valid = true;
    let bits = match_each_integer_ptype!(x.ptype(), |T| {
        let (x, y) = (x.as_slice::<T>(), y.as_slice::<T>());
        BitBuffer::collect_bool(rows.len(), |i| {
            let (Some(u), Some(v)) = (x.get(a[i] as usize), y.get(b[i] as usize)) else {
                valid = false;
                return false;
            };
            match op {
                CompareOperator::Eq => u == v,
                CompareOperator::NotEq => u != v,
                CompareOperator::Lt => u < v,
                CompareOperator::Lte => u <= v,
                CompareOperator::Gt => u > v,
                CompareOperator::Gte => u >= v,
            }
        })
    });
    valid.then(|| Mask::from(bits))
}

/// Evaluates a dictionary `val_mask` against `codes`, returning a `Mask` of length `codes.len()`
/// where null or out-of-bounds codes evaluate to `false`.
pub fn eval_codes_mask(
    codes: &ArrayRef,
    val_mask: &Mask,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = codes.len();
    if len == 0 {
        return Ok(Mask::new_false(0));
    }

    if val_mask.is_empty() {
        return Ok(Mask::new_false(len));
    }
    if matches!(val_mask, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }
    if let Mask::AllTrue(n) = val_mask
        && let vortex_array::dtype::DType::Primitive(ptype, _) = codes.dtype()
        && ((*n >= 256 && *ptype == PType::U8) || (*n >= 65_536 && *ptype == PType::U16))
    {
        return codes.validity()?.execute_mask(len, exec_ctx);
    }

    let prim_owned;
    let prim = match codes.as_opt::<Primitive>() {
        Some(p) => p,
        None => {
            prim_owned = codes.clone().execute::<PrimitiveArray>(exec_ctx)?;
            prim_owned.as_view()
        }
    };

    let validity_mask = prim.as_ref().validity()?.execute_mask(len, exec_ctx)?;
    if matches!(validity_mask, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }

    let out_buf = match prim.ptype() {
        PType::U8 => eval_indices(prim.as_slice::<u8>(), val_mask),
        PType::U16 => eval_indices(prim.as_slice::<u16>(), val_mask),
        PType::U32 => eval_u32(prim.as_slice::<u32>(), val_mask),
        PType::U64 => eval_indices(prim.as_slice::<u64>(), val_mask),
        PType::I8 => eval_indices(prim.as_slice::<i8>(), val_mask),
        PType::I16 => eval_indices(prim.as_slice::<i16>(), val_mask),
        PType::I32 => eval_indices(prim.as_slice::<i32>(), val_mask),
        PType::I64 => eval_indices(prim.as_slice::<i64>(), val_mask),
        _ => {
            return Err(vortex_error::vortex_err!(
                "unsupported dict code ptype: {}",
                prim.ptype()
            ));
        }
    };
    match validity_mask {
        Mask::AllTrue(_) => Ok(Mask::from_buffer(out_buf)),
        Mask::Values(v) => Ok(Mask::from_buffer(&out_buf & v.bit_buffer())),
        Mask::AllFalse(_) => Ok(Mask::new_false(len)),
    }
}

/// Evaluates `val_bits` at `u8` code indices.
#[inline(always)]
#[must_use]
pub fn eval_u8_codes(codes: &[u8], val_bits: &BitBuffer, val_len: usize) -> BitBuffer {
    eval_unsigned_codes(codes, |&c| c as usize, val_bits, val_len)
}

/// Evaluates `val_bits` at `u16` code indices.
#[inline(always)]
#[must_use]
pub fn eval_u16_codes(codes: &[u16], val_bits: &BitBuffer, val_len: usize) -> BitBuffer {
    eval_unsigned_codes(codes, |&c| c as usize, val_bits, val_len)
}

/// Evaluates `val_bits` at `u32` code indices.
#[inline(always)]
#[must_use]
pub fn eval_u32_codes(codes: &[u32], val_bits: &BitBuffer, val_len: usize) -> BitBuffer {
    eval_unsigned_codes(codes, |&c| c as usize, val_bits, val_len)
}

/// Evaluates `val_bits` at `u64` code indices.
#[inline(always)]
#[must_use]
pub fn eval_u64_codes(codes: &[u64], val_bits: &BitBuffer, val_len: usize) -> BitBuffer {
    eval_unsigned_codes(
        codes,
        |&c| usize::try_from(c).unwrap_or(usize::MAX),
        val_bits,
        val_len,
    )
}

#[inline]
fn pack_lut_u64(val_bits: &BitBuffer, val_len: usize) -> u64 {
    let mut lut = 0u64;
    for i in 0..val_len.min(64) {
        if val_bits.value(i) {
            lut |= 1u64 << i;
        }
    }
    lut
}

#[inline(always)]
fn eval_unsigned_codes<T: Copy>(
    codes: &[T],
    to_idx: impl Fn(&T) -> usize,
    val_bits: &BitBuffer,
    val_len: usize,
) -> BitBuffer {
    let len = codes.len();
    if len == 0 || val_len == 0 {
        return BitBuffer::new_unset(len);
    }
    let num_words = len.div_ceil(64);
    let mut words = BufferMut::<u64>::with_capacity(num_words);

    #[inline(always)]
    fn gather<T>(
        codes: &[T],
        words: &mut BufferMut<u64>,
        to_idx: impl Fn(&T) -> usize,
        lookup: impl Fn(usize) -> bool,
    ) {
        #[cfg(test)]
        GATHERED.set(GATHERED.get() + codes.len());
        for chunk in codes.chunks(64) {
            let mut word = 0u64;
            for (i, code) in chunk.iter().enumerate() {
                word |= u64::from(lookup(to_idx(code))) << i;
            }
            words.push(word);
        }
    }
    if val_len <= 64 {
        let lut = pack_lut_u64(val_bits, val_len);
        gather(codes, &mut words, to_idx, |i| i < 64 && (lut >> i) & 1 != 0);
    } else if val_len <= 256 {
        let mut lut = [false; 256];
        for (idx, slot) in lut.iter_mut().take(val_len).enumerate() {
            *slot = val_bits.value(idx);
        }
        gather(codes, &mut words, to_idx, |i| {
            lut.get(i).copied().unwrap_or(false)
        });
    } else if val_bits.offset() == 0 {
        let bytes = val_bits.inner().as_slice();
        gather(codes, &mut words, to_idx, |i| {
            i < val_len && bytes.get(i >> 3).is_some_and(|&b| (b >> (i & 7)) & 1 != 0)
        });
    } else {
        gather(codes, &mut words, to_idx, |i| {
            i < val_len && val_bits.value(i)
        });
    }
    BitBuffer::new(words.freeze().into_byte_buffer(), len)
}

#[cfg(test)]
thread_local! {
    static GATHERED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// A fixed-size input lets the compiler vectorize comparisons without
// a bounds check for each code in the packing loop.
fn compare_codes<T: Copy>(codes: &[T], matches: impl Fn(T) -> bool) -> BitBuffer {
    let (blocks, tail) = codes.as_chunks::<64>();
    let mut words = BufferMut::with_capacity(codes.len().div_ceil(64));
    for block in blocks {
        words.push(collect_bool_word(64, |i| matches(block[i])));
    }
    if !tail.is_empty() {
        words.push(collect_bool_word(tail.len(), |i| matches(tail[i])));
    }
    BitBuffer::new(words.freeze().into_byte_buffer(), codes.len())
}

fn eval_u32(codes: &[u32], mask: &Mask) -> BitBuffer {
    #[cfg(target_arch = "x86_64")]
    if let Mask::Values(values) = mask
        && mask.true_count() > 1
        && mask.false_count() > 1
        && values.bit_buffer().offset() == 0
        && values.bit_buffer().inner().len() >= 4
        && let Ok(len) = u32::try_from(mask.len())
        && std::is_x86_feature_detected!("avx512f")
    {
        // SAFETY: checked CPU support. The bitmap starts at bit zero.
        return unsafe { simd::lookup(codes, values.bit_buffer().inner().as_slice(), len) };
    }
    eval_indices(codes, mask)
}

#[cfg(target_arch = "x86_64")]
mod simd {
    use std::arch::x86_64::*;

    use vortex_buffer::{BitBuffer, BufferMut};

    // Load the word containing the requested bit. Clamp the start to the
    // last full word even for invalid codes and short final dictionary words.
    #[target_feature(enable = "avx512f")]
    pub(super) fn lookup(codes: &[u32], bits: &[u8], len: u32) -> BitBuffer {
        assert!(bits.len() >= 4);
        let end = (bits.len() - 4).min((u32::MAX >> 3) as usize);
        let last = _mm512_set1_epi32(end as i32);
        let limit = _mm512_set1_epi32(len as i32);
        let mut words = BufferMut::<u16>::with_capacity(codes.len().div_ceil(16));
        for chunk in codes.chunks(16) {
            let active = u16::MAX >> (16 - chunk.len());
            // SAFETY: only the lanes inside chunk are read. Offsets into
            // bits are nonnegative and leave at least four readable bytes.
            unsafe {
                let code = _mm512_maskz_loadu_epi32(active, chunk.as_ptr().cast());
                let at = _mm512_min_epu32(_mm512_srli_epi32::<3>(code), last);
                let word = _mm512_i32gather_epi32::<1>(at, bits.as_ptr().cast());
                let shift = _mm512_sub_epi32(code, _mm512_slli_epi32::<3>(at));
                let bit = _mm512_sllv_epi32(_mm512_set1_epi32(1), shift);
                let valid = _mm512_cmplt_epu32_mask(code, limit);
                words.push(active & valid & _mm512_test_epi32_mask(word, bit));
            }
        }
        BitBuffer::new(words.freeze().into_byte_buffer(), codes.len())
    }
}

fn eval_indices<T: Copy + TryInto<usize>>(codes: &[T], mask: &Mask) -> BitBuffer {
    let index = |code: &T| (*code).try_into().unwrap_or(usize::MAX);
    match mask {
        Mask::AllTrue(n) => BitBuffer::from_iter(codes.iter().map(|c| index(c) < *n)),
        Mask::AllFalse(_) => BitBuffer::new_unset(codes.len()),
        Mask::Values(v) => {
            // A single exception turns the gather into a comparison. Limit
            // the search to one bitmap word per code for sparse selections.
            let len = mask.len();
            if len.div_ceil(64) <= codes.len() {
                if mask.true_count() == 1
                    && let Some(hit) = mask.first()
                {
                    return compare_codes(codes, |c| index(&c) == hit);
                }
                if mask.false_count() == 1
                    && let Some(miss) = v.bit_buffer().select_unset(0)
                {
                    return compare_codes(codes, |c| {
                        let code = index(&c);
                        (code < len) & (code != miss)
                    });
                }
            }
            eval_unsigned_codes(codes, index, v.bit_buffer(), len)
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::{DictArray, PrimitiveArray, StructArray};
    use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
    use vortex_array::validity::Validity;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_buffer::{BitBuffer, Buffer};
    use vortex_error::VortexResult;
    use vortex_expr::{col, compare_with_mode};
    use vortex_mask::Mask;
    use vortex_session::VortexSession;

    use super::{GATHERED, eval_codes_mask};

    #[test]
    fn independent_domains_compare_values_instead_of_code_order() -> VortexResult<()> {
        let dict = |values: [i32; 3], stride: usize| {
            let codes = PrimitiveArray::from_iter((0..133).map(|i| ((i / stride) % 3) as u32));
            DictArray::try_new(
                codes.into_array(),
                PrimitiveArray::from_iter(values).into_array(),
            )
        };
        let x = [7, -3, 7];
        let y = [-3, 7, 10];
        let rows = StructArray::from_fields(&[
            ("x", dict(x, 1)?.into_array()),
            ("y", dict(y, 3)?.into_array()),
        ])?
        .into_array();
        let expr = compare_with_mode(
            CompareOperator::Lt,
            CompareMode::TOTAL_ORDER,
            col("x"),
            col("y"),
        )
        .bind(rows.dtype())?;
        let got = super::compare_columns(&rows, &expr).unwrap();
        let want: Mask = (0..133).map(|i| x[i % 3] < y[i / 3 % 3]).collect();
        assert_eq!(got, want);
        Ok(())
    }

    #[test]
    fn single_exception_masks_compare_without_gathering() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let pattern = [Some(-1i32), Some(0), None, Some(260), Some(261)];
        let codes =
            PrimitiveArray::from_option_iter(pattern.into_iter().cycle().take(131)).into_array();
        GATHERED.set(0);
        for hit in [true, false] {
            let bits = BitBuffer::from_iter((0..264).map(|i| (i == 263) == hit));
            let mask = Mask::from_buffer(bits.slice(3..264));
            let rows = eval_codes_mask(&codes, &mask, &mut ctx)?;
            let expected = [false, !hit, false, hit, false];
            assert!(rows.iter().eq(expected.into_iter().cycle().take(131)));
        }
        assert_eq!(GATHERED.take(), 0);
        Ok(())
    }

    fn make_val_mask(dict_len: usize, selectivity_ppm: u32) -> Mask {
        if selectivity_ppm == 0 {
            return Mask::new_false(dict_len);
        }
        if selectivity_ppm >= 1_000_000 {
            return Mask::new_true(dict_len);
        }
        let bits: Vec<bool> = (0..dict_len)
            .map(|i| ((i as u64 * 2654435761) % 1_000_000) < u64::from(selectivity_ppm))
            .collect();
        Mask::from_buffer(BitBuffer::from_iter(bits))
    }

    fn oracle_eval(codes: &[Option<u32>], val_mask: &Mask) -> Vec<bool> {
        codes
            .iter()
            .map(|c| match c {
                Some(idx) => (*idx as usize) < val_mask.len() && val_mask.value(*idx as usize),
                None => false,
            })
            .collect()
    }

    #[test]
    fn invalid_codes_never_match_including_all_true_dictionary() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        for n in [1i32, 64, 65, 256, 257] {
            let codes =
                PrimitiveArray::new(Buffer::from(vec![-1, 0, n - 1, n]), Validity::NonNullable)
                    .into_array();
            let result = eval_codes_mask(&codes, &Mask::new_true(n as usize), &mut ctx)?;
            assert_eq!(
                result.to_bit_buffer().set_indices().collect::<Vec<_>>(),
                vec![1, 2]
            );
        }
        Ok(())
    }

    #[test]
    fn dictionary_word_tails_and_invalid_codes() {
        for seed in 0..2000usize {
            let len = 1 + seed % 577;
            let values = Mask::from_buffer(BitBuffer::collect_bool(len, |i| (i + seed) % 7 < 3));
            let codes = (0..seed % 259)
                .map(|i| match i % 7 {
                    0 => u32::MAX,
                    1 => len as u32,
                    2 => (len - 1) as u32,
                    _ => ((i * 31 + seed) % len) as u32,
                })
                .collect::<Vec<_>>();
            let bits = super::eval_u32(&codes, &values);
            assert_eq!(bits, super::eval_indices(&codes, &values));
            for (code, matched) in codes.into_iter().zip(bits.iter()) {
                let i = code as usize;
                assert_eq!(matched, i < len && values.value(i));
            }
        }
    }

    #[test]
    fn differential_eval_codes_mask() -> VortexResult<()> {
        let session = VortexSession::empty();
        let mut ctx = ExecutionCtx::new(session);
        let dict_lens = [1usize, 7, 11, 50, 64, 65, 256, 257, 2500];
        let selectivities = [0u32, 1_000, 500_000, 999_000, 1_000_000];
        let n_rows = 259;

        for &dict_len in &dict_lens {
            for &sel in &selectivities {
                let val_mask = make_val_mask(dict_len, sel);
                for &nullable in &[false, true] {
                    let logical_codes: Vec<Option<u32>> = (0..n_rows)
                        .map(|i| -> VortexResult<Option<u32>> {
                            if nullable && i % 7 == 0 {
                                Ok(None)
                            } else {
                                Ok(Some(u32::try_from((i * 31 + 5) % dict_len)?))
                            }
                        })
                        .collect::<VortexResult<Vec<_>>>()?;
                    let expected = oracle_eval(&logical_codes, &val_mask);
                    let validity = if nullable {
                        Validity::from_iter(logical_codes.iter().map(Option::is_some))
                    } else {
                        Validity::NonNullable
                    };

                    if dict_len <= u8::MAX as usize {
                        let raw: Vec<u8> = logical_codes
                            .iter()
                            .map(|c| u8::try_from(c.unwrap_or(0)))
                            .collect::<Result<Vec<_>, _>>()?;
                        let arr =
                            PrimitiveArray::new(Buffer::from(raw), validity.clone()).into_array();
                        let got = eval_codes_mask(&arr, &val_mask, &mut ctx)?;
                        let got_vec: Vec<bool> = (0..n_rows).map(|i| got.value(i)).collect();
                        assert_eq!(got_vec, expected, "u8 dict_len={dict_len} sel={sel}");
                    }
                    if dict_len <= u16::MAX as usize {
                        let raw: Vec<u16> = logical_codes
                            .iter()
                            .map(|c| u16::try_from(c.unwrap_or(0)))
                            .collect::<Result<Vec<_>, _>>()?;
                        let arr =
                            PrimitiveArray::new(Buffer::from(raw), validity.clone()).into_array();
                        let got = eval_codes_mask(&arr, &val_mask, &mut ctx)?;
                        let got_vec: Vec<bool> = (0..n_rows).map(|i| got.value(i)).collect();
                        assert_eq!(got_vec, expected, "u16 dict_len={dict_len} sel={sel}");
                    }
                    let raw: Vec<u32> = logical_codes.iter().map(|c| c.unwrap_or(0)).collect();
                    let arr = PrimitiveArray::new(Buffer::from(raw), validity).into_array();
                    let got = eval_codes_mask(&arr, &val_mask, &mut ctx)?;
                    let got_vec: Vec<bool> = (0..n_rows).map(|i| got.value(i)).collect();
                    assert_eq!(got_vec, expected, "u32 dict_len={dict_len} sel={sel}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn branchless_lut_handles_oob_codes_and_nonzero_offset() {
        use super::eval_unsigned_codes;
        let val_bits = BitBuffer::from_iter([false, false, false, true, false, true, false]);
        let sliced = val_bits.slice(3..7);
        assert_eq!(sliced.offset(), 3);
        let got_u8 = eval_unsigned_codes(
            &[0_u8, 1, 2, 3, 4, 64, 255],
            |&c| usize::from(c),
            &sliced,
            4,
        );
        let got: Vec<bool> = (0..7).map(|i| got_u8.value(i)).collect();
        assert_eq!(got, vec![true, false, true, false, false, false, false]);
    }
}
