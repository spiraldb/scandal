//! Decode dictionary codes for the selected rows.
use crate::pages::{HybridRleDecoder, PageValidity};
use vortex_buffer::filter::append_filtered;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::pages::hybrid_codes::{SelectedCodes, scatter_slice_into};
/// Appends the codes of selected rows of one dictionary-encoded page. Null rows get code zero.
#[expect(clippy::too_many_arguments)]
pub fn append_dict_codes(
    encoded: &[u8],
    page_rows: usize,
    page_valid: &PageValidity,
    dict_len: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    expected_count: usize,
    codes: &mut BufferMut<u32>,
    scratch: &mut BufferMut<u32>,
    validity: &mut Option<BitBufferMut>,
) -> VortexResult<()> {
    let selected = mask.map_or(slice_len, Mask::true_count);
    if selected == 0 {
        return Ok(());
    }
    let prior = codes.len();

    match page_valid {
        PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
            if mask.is_none() && slice_offset == 0 && slice_len == page_rows {
                let (&width, stream) = encoded
                    .split_first()
                    .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
                HybridRleDecoder::decode_u32_append(
                    stream,
                    width,
                    page_rows,
                    Some(dict_len),
                    codes,
                )?;
            } else if selected >= (slice_offset + slice_len).div_ceil(32) {
                let unpack_end = slice_offset + slice_len;
                let (&width, stream) = encoded
                    .split_first()
                    .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
                scratch.clear();
                HybridRleDecoder::decode_u32_append(stream, width, unpack_end, None, scratch)?;
                let span = &scratch.as_slice()[slice_offset..unpack_end];
                let start = codes.len();
                match mask {
                    None => codes.extend_from_slice(span),
                    Some(Mask::Values(values)) => {
                        append_filtered(span, values.selection(), codes);
                    }
                    Some(Mask::AllTrue(_)) => codes.extend_from_slice(span),
                    Some(Mask::AllFalse(_)) => return Ok(()),
                }
                vortex_ensure!(
                    codes.as_slice()[start..]
                        .iter()
                        .all(|&code| (code as usize) < dict_len),
                    "Selected dictionary code out of bounds (dict_len = {dict_len})"
                );
            } else {
                let mut cursor = SelectedCodes::new(encoded, page_rows)?;
                match mask {
                    None => {
                        for row in slice_offset..slice_offset + slice_len {
                            let code = cursor.code(row)?;
                            vortex_ensure!(
                                (code as usize) < dict_len,
                                "Dictionary code {code} out of bounds (dict_len = {dict_len})"
                            );
                            codes.push(code);
                        }
                    }
                    Some(mask) => {
                        for i in mask.to_bit_buffer().set_indices() {
                            let code = cursor.code(slice_offset + i)?;
                            vortex_ensure!(
                                (code as usize) < dict_len,
                                "Dictionary code {code} out of bounds (dict_len = {dict_len})"
                            );
                            codes.push(code);
                        }
                    }
                }
            }
            if let Some(vbits) = validity {
                vbits.append_n(true, selected);
            }
        }
        PageValidity::Nullable {
            valid,
            present_count,
        } => {
            let vbits = validity.get_or_insert_with(|| {
                let mut b = BitBufferMut::with_capacity(expected_count);
                b.append_n(true, prior);
                b
            });
            if *present_count == 0 {
                codes.push_n(0, selected);
                vbits.append_n(false, selected);
                return Ok(());
            }
            append_nullable_dict_codes(
                encoded,
                valid,
                *present_count,
                dict_len,
                slice_offset,
                slice_len,
                mask,
                codes,
                scratch,
                vbits,
            )?;
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn append_nullable_dict_codes(
    encoded: &[u8],
    valid: &BitBuffer,
    present_count: usize,
    dict_len: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    codes: &mut BufferMut<u32>,
    scratch: &mut BufferMut<u32>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let selected = mask.map_or(slice_len, Mask::true_count);
    let Some(mask) = mask else {
        let is_full = slice_offset == 0 && slice_len == valid.len();
        let (p_start, unpack_end, sub_valid) = if is_full {
            (0, present_count, valid.clone())
        } else {
            let p_start = valid.count_range(0, slice_offset);
            let sub = valid.slice(slice_offset..slice_offset + slice_len);
            let sub_present = sub.true_count();
            (p_start, p_start + sub_present, sub)
        };
        out_valid.append_buffer(&sub_valid);
        let sub_present = unpack_end - p_start;
        if sub_present == 0 {
            codes.push_n(0, slice_len);
            return Ok(());
        }
        if sub_present >= unpack_end.div_ceil(32) {
            let (&width, stream) = encoded
                .split_first()
                .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
            scratch.clear();
            HybridRleDecoder::decode_u32_append(
                stream,
                width,
                unpack_end,
                is_full.then_some(dict_len),
                scratch,
            )?;
            let present = &scratch.as_slice()[p_start..unpack_end];
            if !is_full {
                vortex_ensure!(
                    present.iter().all(|&c| (c as usize) < dict_len),
                    "Dictionary code out of bounds (dict_len = {dict_len})"
                );
            }
            scatter_slice_into(&sub_valid, present, codes);
        } else {
            let mut cursor = SelectedCodes::new(encoded, present_count)?;
            crate::pages::hybrid_codes::scatter_try_fn_into(
                &sub_valid,
                0u32,
                codes,
                p_start,
                |p| {
                    let code = cursor.code(p)?;
                    vortex_ensure!(
                        (code as usize) < dict_len,
                        "Dictionary code {code} out of bounds (dict_len = {dict_len})"
                    );
                    Ok(code)
                },
            )?;
        }
        return Ok(());
    };

    let unpack_end = valid.count_range(0, slice_offset + slice_len);
    let selection = mask.to_bit_buffer();
    let present = valid.slice(slice_offset..slice_offset + slice_len);
    let start = unpack_end - present.true_count();
    let check = |code: u32| {
        vortex_ensure!(
            (code as usize) < dict_len,
            "Dictionary code {code} out of bounds (dict_len = {dict_len})"
        );
        Ok(code)
    };
    if selected >= unpack_end.div_ceil(32) {
        let (&width, stream) = encoded
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        scratch.clear();
        HybridRleDecoder::decode_u32_append(stream, width, unpack_end, None, scratch)?;
        let values = scratch.as_slice();
        gather_selected(&present, &selection, start, codes, out_valid, |i| {
            check(values[i])
        })
    } else {
        let mut cursor = SelectedCodes::new(encoded, present_count)?;
        gather_selected(&present, &selection, start, codes, out_valid, |i| {
            check(cursor.code(i)?)
        })
    }
}

/// Definition levels index the packed stream by rank. Count each word once,
/// then rank selected rows within it, including those at unaligned slice ends.
pub(super) fn gather_selected<T: Copy + Default + 'static>(
    valid: &BitBuffer,
    selected: &BitBuffer,
    mut base: usize,
    values: &mut BufferMut<T>,
    validity: &mut BitBufferMut,
    mut read: impl FnMut(usize) -> VortexResult<T>,
) -> VortexResult<()> {
    // Reserve both outputs once. A selected null consumes an output slot
    // but no physical value. Only those holes need to edit the validity.
    let count = selected.true_count();
    let start = values.len();
    values.push_n(T::default(), count);
    let mut out = &mut values.as_mut_slice()[start..];
    let first = validity.len();
    validity.append_n(true, count);
    let words = valid.chunks();
    let keep = selected.chunks();
    for (bits, mut rows) in words.iter_padded().zip(keep.iter_padded()) {
        let n = rows.count_ones() as usize;
        let offset = first + count - out.len();
        let (slots, rest) = out.split_at_mut(n);
        out = rest;
        for (i, slot) in slots.iter_mut().enumerate() {
            let bit = rows & rows.wrapping_neg();
            if bits & bit != 0 {
                *slot = read(base + (bits & (bit - 1)).count_ones() as usize)?;
            } else {
                validity.unset(offset + i);
            }
            rows &= rows - 1;
        }
        base += bits.count_ones() as usize;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_codes_rank_across_unaligned_words() -> VortexResult<()> {
        for len in [1, 63, 64, 65, 191, 256] {
            let valid = BitBuffer::collect_bool(len + 5, |i| i % 3 != 0).slice(5..len + 5);
            let keep = BitBuffer::collect_bool(len + 7, |i| i % 5 != 0).slice(7..len + 7);
            let mut codes = BufferMut::empty();
            let mut out = BitBufferMut::with_capacity(len);
            let mut rank = 17;
            codes.push(11);
            out.append(true);
            let mut expected = vec![(11, true)];
            for (present, selected) in valid.iter().zip(keep.iter()) {
                if selected {
                    expected.push((if present { rank } else { 0 }, present));
                }
                rank += u32::from(present);
            }
            gather_selected(&valid, &keep, 17, &mut codes, &mut out, |i| {
                u32::try_from(i).map_err(|e| vortex_err!("{e}"))
            })?;
            assert_eq!(codes.len(), expected.len());
            assert_eq!(
                codes
                    .as_slice()
                    .iter()
                    .copied()
                    .zip(out.freeze().iter())
                    .collect::<Vec<_>>(),
                expected
            );
        }
        Ok(())
    }
}
