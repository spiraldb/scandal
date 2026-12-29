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
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{BitBuffer, BufferAllocatorRef, collect_bool_word};
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_temporal::datetime::AnyTemporal;

/// Compare all-present integers in their storage type. Either column can
/// still have a dictionary when it is consumed only by the comparison.
pub fn compare_columns(
    rows: &ArrayRef,
    expr: &BoundExpression,
    alloc: &BufferAllocatorRef,
) -> Option<Mask> {
    let op = expr.as_opt::<Compare>()?.operator();
    if expr.child(0).dtype() != expr.child(1).dtype() {
        return None;
    }
    let fields = rows.as_opt::<Struct>()?;
    let column = |i| {
        let field = fields.unmasked_field(expr.child(i).physical_field(rows.dtype())?.0);
        let present =
            |a: &ArrayRef| matches!(a.validity(), Ok(Validity::NonNullable | Validity::AllValid));
        let (codes, mut values) = if let Some(dict) = field.as_opt::<Dict>() {
            let codes = dict.codes().as_opt::<Primitive>()?;
            if codes.ptype() != PType::U32
                || !codes.buffer_handle().is_on_host()
                || !present(dict.codes())
            {
                return None;
            }
            (Some(codes.into_owned()), dict.values().clone())
        } else {
            (None, field.clone())
        };
        if let Some(ext) = values.dtype().as_extension_opt() {
            ext.metadata_opt::<AnyTemporal>()?;
            values = values.as_opt::<Extension>()?.storage_array().clone();
        }
        if !values.dtype().is_int() || !present(&values) {
            return None;
        }
        let values = values.as_opt::<Primitive>()?;
        values
            .buffer_handle()
            .is_on_host()
            .then(|| (codes, values.into_owned()))
    };
    let (a, x) = column(0)?;
    let (b, y) = column(1)?;
    let a = a.as_ref().map(|a| a.as_slice::<u32>());
    let b = b.as_ref().map(|b| b.as_slice::<u32>());
    match_each_integer_ptype!(x.ptype(), |T| {
        let x = (x.as_slice::<T>(), a);
        let y = (y.as_slice::<T>(), b);
        match op {
            CompareOperator::Eq => compare_inputs(alloc, x, y, |u, v| u == v),
            CompareOperator::NotEq => compare_inputs(alloc, x, y, |u, v| u != v),
            CompareOperator::Lt => compare_inputs(alloc, x, y, |u, v| u < v),
            CompareOperator::Lte => compare_inputs(alloc, x, y, |u, v| u <= v),
            CompareOperator::Gt => compare_inputs(alloc, x, y, |u, v| u > v),
            CompareOperator::Gte => compare_inputs(alloc, x, y, |u, v| u >= v),
        }
    })
}

/// Resolve the operator and both storage forms outside the row loop.
fn compare_inputs<T: Copy>(
    alloc: &BufferAllocatorRef,
    (x, a): (&[T], Option<&[u32]>),
    (y, b): (&[T], Option<&[u32]>),
    compare: impl Fn(T, T) -> bool,
) -> Option<Mask> {
    let left = |i: u32| x.get(i as usize).copied();
    let right = |i: u32| y.get(i as usize).copied();
    match (a, b) {
        (None, None) => compare_pairs(alloc, x, y, |u, v| Some(compare(u, v))),
        (Some(a), None) => compare_pairs(alloc, a, y, |i, v| Some(compare(left(i)?, v))),
        (None, Some(b)) => compare_pairs(alloc, x, b, |u, j| Some(compare(u, right(j)?))),
        (Some(a), Some(b)) => compare_pairs(alloc, a, b, |i, j| Some(compare(left(i)?, right(j)?))),
    }
}

/// Both inputs advance by a word of the output mask, whether each
/// input holds values or indices. Resolve dictionary lookups on the store.
fn compare_pairs<L: Copy, R: Copy>(
    alloc: &BufferAllocatorRef,
    left: &[L],
    right: &[R],
    compare: impl Fn(L, R) -> Option<bool>,
) -> Option<Mask> {
    let mut valid = true;
    let mut test = |u, v| {
        compare(u, v).unwrap_or_else(|| {
            valid = false;
            false
        })
    };
    let len = left.len();
    let mut words = alloc.with_capacity(len.div_ceil(64));
    let (left, a_tail) = left.as_chunks::<64>();
    let (right, b_tail) = right.as_chunks::<64>();
    for (u, v) in left.iter().zip(right) {
        words.push(collect_bool_word(64, |i| test(u[i], v[i])));
    }
    if !a_tail.is_empty() {
        words.push(collect_bool_word(a_tail.len(), |i| {
            test(a_tail[i], b_tail[i])
        }));
    }
    valid.then(|| Mask::from_buffer(BitBuffer::new(words.freeze().into_byte_buffer(), len)))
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

    if !prim.ptype().is_int() {
        return Err(vortex_error::vortex_err!(
            "unsupported dict code ptype: {}",
            prim.ptype()
        ));
    }
    let out_buf = match_each_integer_ptype!(prim.ptype(), |T| {
        eval_indices(exec_ctx.allocator(), prim.as_slice::<T>(), val_mask)
    });
    match validity_mask {
        Mask::AllTrue(_) => Ok(Mask::from_buffer(out_buf)),
        Mask::Values(v) => Ok(Mask::from_buffer(out_buf & v.bit_buffer())),
        Mask::AllFalse(_) => Ok(Mask::new_false(len)),
    }
}

#[inline(always)]
fn eval_unsigned_codes<T: Copy>(
    alloc: &BufferAllocatorRef,
    codes: &[T],
    to_idx: impl Fn(&T) -> usize,
    val_bits: &BitBuffer,
    val_len: usize,
) -> BitBuffer {
    let len = codes.len();
    if len == 0 || val_len == 0 {
        return BitBuffer::new_unset_in(len, alloc.clone());
    }

    #[cfg(test)]
    GATHERED.set(GATHERED.get() + len);

    // A small part of a large dictionary doesn't repay expanding it.
    if len < val_len {
        return compare_codes(alloc, codes, |code| {
            let i = to_idx(&code);
            i < val_len && val_bits.value(i)
        });
    }
    // Expand each dictionary bit once. Each row then needs just one
    // indexed byte load before the shared word packer.
    let hits: Vec<bool> = val_bits.iter().take(val_len).collect();
    compare_codes(alloc, codes, |code| {
        hits.get(to_idx(&code)).copied().unwrap_or(false)
    })
}

#[cfg(test)]
thread_local! {
    static GATHERED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// A fixed-size input lets the compiler vectorize comparisons without
// a bounds check for each code in the packing loop.
fn compare_codes<T: Copy>(
    alloc: &BufferAllocatorRef,
    codes: &[T],
    matches: impl Fn(T) -> bool,
) -> BitBuffer {
    let (blocks, tail) = codes.as_chunks::<64>();
    let mut words = alloc.with_capacity(codes.len().div_ceil(64));
    for block in blocks {
        words.push(collect_bool_word(64, |i| matches(block[i])));
    }
    if !tail.is_empty() {
        words.push(collect_bool_word(tail.len(), |i| matches(tail[i])));
    }
    BitBuffer::new(words.freeze().into_byte_buffer(), codes.len())
}

fn eval_indices<T: Copy + TryInto<usize>>(
    alloc: &BufferAllocatorRef,
    codes: &[T],
    mask: &Mask,
) -> BitBuffer {
    let index = |code: &T| (*code).try_into().unwrap_or(usize::MAX);
    match mask {
        Mask::AllTrue(n) => compare_codes(alloc, codes, |c| index(&c) < *n),
        Mask::AllFalse(_) => BitBuffer::new_unset_in(codes.len(), alloc.clone()),
        Mask::Values(v) => {
            // A single exception turns the gather into a comparison. Limit
            // the search to one bitmap word per code for sparse selections.
            let len = mask.len();
            if len.div_ceil(64) <= codes.len() {
                if mask.true_count() == 1
                    && let Some(hit) = mask.first()
                {
                    return compare_codes(alloc, codes, |c| index(&c) == hit);
                }
                if mask.false_count() == 1
                    && let Some(miss) = v.bit_buffer().select_unset(0)
                {
                    return compare_codes(alloc, codes, |c| {
                        let code = index(&c);
                        (code < len) & (code != miss)
                    });
                }
            }
            eval_unsigned_codes(alloc, codes, index, v.bit_buffer(), len)
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::{DictArray, PrimitiveArray, StructArray};
    use vortex_array::scalar_fn::builtin::operators::CompareOperator::{
        Eq, Gt, Gte, Lt, Lte, NotEq,
    };
    use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
    use vortex_array::validity::Validity;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_buffer::{BitBuffer, Buffer, BufferAllocatorRef};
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
        let columns = |values: [i32; 3], stride| -> VortexResult<_> {
            let flat = PrimitiveArray::from_iter((0..133).map(|i| values[i / stride % 3]));
            Ok([dict(values, stride)?.into_array(), flat.into_array()])
        };
        for op in [Eq, NotEq, Lt, Lte, Gt, Gte] {
            let expr = compare_with_mode(op, CompareMode::TOTAL_ORDER, col("x"), col("y"));
            let predicate = op.to_predicate::<i32>();
            let want: Mask = (0..133)
                .map(|i| predicate(x[i % 3], y[i / 3 % 3]))
                .collect();
            for left in columns(x, 1)? {
                for right in columns(y, 3)? {
                    let rows = StructArray::from_fields(&[("x", left.clone()), ("y", right)])?
                        .into_array();
                    let bound = expr.clone().bind(rows.dtype())?;
                    assert_eq!(
                        super::compare_columns(&rows, &bound, BufferAllocatorRef::static_ref())
                            .unwrap(),
                        want
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn nullable_dictionaries_require_valid_codes_and_entries() -> VortexResult<()> {
        let compare = |codes, values| -> VortexResult<_> {
            let dict = DictArray::try_new(
                PrimitiveArray::new(vortex_buffer::buffer![1u32, 0], codes).into_array(),
                PrimitiveArray::new(vortex_buffer::buffer![3i32, 1], values).into_array(),
            )?
            .into_array();
            let rows = StructArray::from_fields(&[("x", dict.clone()), ("y", dict)])?.into_array();
            let expr = compare_with_mode(
                CompareOperator::Eq,
                CompareMode::TOTAL_ORDER,
                col("x"),
                col("y"),
            )
            .bind(rows.dtype())?;
            Ok(super::compare_columns(
                &rows,
                &expr,
                BufferAllocatorRef::static_ref(),
            ))
        };
        assert_eq!(
            compare(Validity::AllValid, Validity::AllValid)?,
            Some(Mask::new_true(2))
        );
        assert!(compare(Validity::AllInvalid, Validity::AllValid)?.is_none());
        assert!(compare(Validity::AllValid, Validity::AllInvalid)?.is_none());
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
    fn lookup_handles_oob_codes_and_nonzero_offset() {
        use super::eval_unsigned_codes;
        let val_bits = BitBuffer::from_iter([false, false, false, true, false, true, false]);
        let sliced = val_bits.slice(3..7);
        assert_eq!(sliced.offset(), 3);
        let codes = [255_u8, 0, 1, 2, 3, 4, 64];
        let expected = [false, true, false, true, false, false, false];
        // Fewer codes than entries read the bits, the others a byte table.
        for n in 1..=codes.len() {
            let got = eval_unsigned_codes(
                BufferAllocatorRef::static_ref(),
                &codes[..n],
                |&c| usize::from(c),
                &sliced,
                4,
            );
            assert!(got.iter().eq(expected[..n].iter().copied()), "{n}");
        }
    }
}
