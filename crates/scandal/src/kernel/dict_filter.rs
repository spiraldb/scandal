// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O bitset gather kernel for dictionary-encoded filter codes.

use vortex_array::arrays::{Primitive, PrimitiveArray};
use vortex_array::dtype::PType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{BitBuffer, Buffer, BufferMut};
use vortex_error::VortexResult;
use vortex_mask::Mask;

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
    let val_buf = match val_mask {
        Mask::AllFalse(_) => return Ok(Mask::new_false(len)),
        Mask::AllTrue(_) => return codes.validity()?.execute_mask(len, exec_ctx),
        Mask::Values(v) => v.bit_buffer(),
    };
    let val_len = val_mask.len();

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
        PType::U8 => eval_u8_codes(prim.as_slice::<u8>(), val_buf, val_len),
        PType::U16 => eval_u16_codes(prim.as_slice::<u16>(), val_buf, val_len),
        PType::U32 => eval_u32_codes(prim.as_slice::<u32>(), val_buf, val_len),
        PType::U64 => eval_u64_codes(prim.as_slice::<u64>(), val_buf, val_len),
        PType::I8 => eval_signed_codes(
            prim.as_slice::<i8>(),
            |c| usize::try_from(c).ok(),
            val_buf,
            val_len,
        ),
        PType::I16 => eval_signed_codes(
            prim.as_slice::<i16>(),
            |c| usize::try_from(c).ok(),
            val_buf,
            val_len,
        ),
        PType::I32 => eval_signed_codes(
            prim.as_slice::<i32>(),
            |c| usize::try_from(c).ok(),
            val_buf,
            val_len,
        ),
        PType::I64 => eval_signed_codes(
            prim.as_slice::<i64>(),
            |c| usize::try_from(c).ok(),
            val_buf,
            val_len,
        ),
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

    if val_len <= 256 {
        let mut lut = [0u8; 256];
        for (i, slot) in lut.iter_mut().take(val_len).enumerate() {
            *slot = u8::from(val_bits.value(i));
        }
        let mut chunks = codes.chunks_exact(64);
        for chunk in &mut chunks {
            let mut w = 0u64;
            for g in 0..8 {
                let base = g * 8;
                let mut byte = 0u64;
                for b in 0..8 {
                    let idx = to_idx(&chunk[base + b]);
                    let bit = if idx < 256 { u64::from(lut[idx]) } else { 0 };
                    byte |= bit << b;
                }
                w |= byte << base;
            }
            words.push(w);
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            let mut w = 0u64;
            for (bit_idx, code) in rem.iter().enumerate() {
                let idx = to_idx(code);
                if idx < 256 {
                    w |= u64::from(lut[idx]) << bit_idx;
                }
            }
            words.push(w);
        }
    } else {
        let lut_words_len = val_len.div_ceil(64);
        let mut lut_words = vec![0u64; lut_words_len];
        for (word_idx, word) in lut_words.iter_mut().enumerate() {
            let base = word_idx * 64;
            let end = (base + 64).min(val_len);
            let mut w = 0u64;
            for i in base..end {
                if val_bits.value(i) {
                    w |= 1u64 << (i - base);
                }
            }
            *word = w;
        }
        let mut chunks = codes.chunks_exact(64);
        for chunk in &mut chunks {
            let mut w = 0u64;
            for g in 0..8 {
                let base = g * 8;
                let mut byte = 0u64;
                for b in 0..8 {
                    let idx = to_idx(&chunk[base + b]);
                    let bit = if idx < val_len {
                        (lut_words[idx >> 6] >> (idx & 63)) & 1
                    } else {
                        0
                    };
                    byte |= bit << b;
                }
                w |= byte << base;
            }
            words.push(w);
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            let mut w = 0u64;
            for (bit_idx, code) in rem.iter().enumerate() {
                let idx = to_idx(code);
                if idx < val_len {
                    w |= ((lut_words[idx >> 6] >> (idx & 63)) & 1) << bit_idx;
                }
            }
            words.push(w);
        }
    }

    BitBuffer::new(words.freeze().into_byte_buffer(), len)
}

fn eval_signed_codes<T: Copy>(
    codes: &[T],
    to_idx: impl Fn(T) -> Option<usize>,
    val_bits: &BitBuffer,
    val_len: usize,
) -> BitBuffer {
    let len = codes.len();
    let num_words = len.div_ceil(64);
    let mut words = vec![0u64; num_words];

    if val_len <= 64 {
        let lut = pack_lut_u64(val_bits, val_len);
        for (word_idx, chunk) in codes.chunks(64).enumerate() {
            let mut w = 0u64;
            for (bit_idx, &code) in chunk.iter().enumerate() {
                if let Some(idx) = to_idx(code)
                    && idx < val_len
                {
                    w |= ((lut >> idx) & 1) << bit_idx;
                }
            }
            words[word_idx] = w;
        }
    } else {
        for (word_idx, chunk) in codes.chunks(64).enumerate() {
            let mut w = 0u64;
            for (bit_idx, &code) in chunk.iter().enumerate() {
                if let Some(idx) = to_idx(code)
                    && idx < val_len
                    && val_bits.value(idx)
                {
                    w |= 1u64 << bit_idx;
                }
            }
            words[word_idx] = w;
        }
    }

    BitBuffer::new(Buffer::from(words).into_byte_buffer(), len)
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_buffer::{BitBuffer, Buffer};
    use vortex_error::VortexResult;
    use vortex_mask::Mask;
    use vortex_session::VortexSession;

    use super::eval_codes_mask;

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
