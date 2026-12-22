//! Single-pass `RLE_DICTIONARY` / `PLAIN_DICTIONARY` append helpers for
//! [`super::decode::PageAccumulator`].

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use vortex_array::arrays::varbinview::BinaryView;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::plain::visit_selected_rows;
use crate::pages::hybrid_codes::SelectedCodes;
use crate::pages::{HybridRleDecoder, PlainDecoder};

fn for_each_selected_code(
    payload: &[u8],
    page_rows: usize,
    dict_len: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    mut f: impl FnMut(usize) -> VortexResult<()>,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let count = mask.map_or(slice_len, Mask::true_count);
    // The SIMD unpacker works in blocks of 32; once selected rows can touch every block, bulk-unpack.
    if count >= page_rows.div_ceil(32) {
        let all = HybridRleDecoder::decode_u32_checked(stream, width, page_rows, Some(dict_len))?;
        let slice = all.as_slice();
        visit_selected_rows(slice_offset, slice_len, mask, |row| f(slice[row] as usize))
    } else {
        let mut codes = SelectedCodes::new(payload, page_rows)?;
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            let idx = codes.code(row)? as usize;
            vortex_ensure!(
                idx < dict_len,
                "Dictionary index {idx} out of bounds (dict_len = {dict_len})"
            );
            f(idx)
        })
    }
}

pub(super) fn append_dict_fixed<T: Copy + 'static>(
    payload: &[u8],
    page_rows: usize,
    dict: &[T],
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out: &mut BufferMut<T>,
) -> VortexResult<()> {
    if mask.is_none() && slice_offset == 0 && slice_len == page_rows {
        let (&width, stream) = payload
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        return HybridRleDecoder::expand_fixed(stream, width, dict, page_rows, out);
    }
    for_each_selected_code(
        payload,
        page_rows,
        dict.len(),
        slice_offset,
        slice_len,
        mask,
        |code| {
            out.push(dict[code]);
            Ok(())
        },
    )
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_dict_fixed_nullable<T: Copy + Default + 'static>(
    payload: &[u8],
    valid: &BitBuffer,
    present_count: usize,
    dict: &[T],
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out: &mut BufferMut<T>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let selected = mask.map_or(slice_len, Mask::true_count);
    if mask.is_none() && slice_offset == 0 && slice_len == valid.len() {
        let codes =
            HybridRleDecoder::decode_u32_checked(stream, width, present_count, Some(dict.len()))?;
        let slice = codes.as_slice();
        out_valid.append_buffer(valid);
        let mut p = 0usize;
        for is_v in valid.iter() {
            if is_v {
                out.push(dict[slice[p] as usize]);
                p += 1;
            } else {
                out.push(T::default());
            }
        }
        return Ok(());
    }
    let mut prior = 0usize;
    let mut p = 0usize;
    if selected >= present_count.div_ceil(32) {
        let all =
            HybridRleDecoder::decode_u32_checked(stream, width, present_count, Some(dict.len()))?;
        let slice = all.as_slice();
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                out.push(dict[slice[p] as usize]);
                out_valid.append(true);
                p += 1;
            } else {
                out.push(T::default());
                out_valid.append(false);
            }
            Ok(())
        })
    } else {
        let mut codes = SelectedCodes::new(payload, present_count)?;
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = codes.code(p)? as usize;
                vortex_ensure!(
                    code < dict.len(),
                    "Dictionary index {code} out of bounds (dict_len = {})",
                    dict.len()
                );
                out.push(dict[code]);
                out_valid.append(true);
                p += 1;
            } else {
                out.push(T::default());
                out_valid.append(false);
            }
            Ok(())
        })
    }
}

#[inline]
fn rewrite_view_buf_index(view: BinaryView, buf_idx: u32) -> BinaryView {
    if view.is_inlined() || buf_idx == 0 {
        view
    } else {
        let v = view.as_view();
        BinaryView::new_ref(v.size, v.prefix, buf_idx, v.offset)
    }
}

#[inline]
fn ensure_dict_utf8_validated(
    dict_len: usize,
    selected_count: usize,
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    all_utf8_validated: &AtomicBool,
) -> bool {
    if validated.is_none() || all_utf8_validated.load(Ordering::Acquire) {
        return true;
    }
    // Dense fast path: bulk-validate the dictionary once instead of per-row atomic checks.
    // If an unreferenced entry has invalid UTF-8, fall through to lazy per-code validation.
    if selected_count.saturating_mul(2) >= dict_len
        && PlainDecoder::validate_plain_utf8(backing.as_ref(), dict_len).is_ok()
    {
        all_utf8_validated.store(true, Ordering::Release);
        return true;
    }
    false
}

#[inline]
fn validate_lazy_dict_entry(
    code: usize,
    view: BinaryView,
    backing: &ByteBuffer,
    bits: &[AtomicU64],
) -> VortexResult<()> {
    let (word, bit) = (code >> 6, 1u64 << (code & 63));
    if (bits[word].load(Ordering::Relaxed) & bit) == 0 {
        let slice = if view.is_inlined() {
            view.as_inlined().value()
        } else {
            let v = view.as_view();
            let s = v.offset as usize;
            &backing[s..s + v.size as usize]
        };
        vortex_ensure!(
            PlainDecoder::is_valid_utf8_slice(slice),
            "Invalid UTF-8 at dictionary index {code}"
        );
        bits[word].fetch_or(bit, Ordering::Relaxed);
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_dict_views(
    payload: &[u8],
    page_rows: usize,
    dict_views: &[BinaryView],
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    all_utf8_validated: &AtomicBool,
    buf_idx: u32,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    views: &mut BufferMut<BinaryView>,
) -> VortexResult<()> {
    let selected = mask.map_or(slice_len, Mask::true_count);
    let all_valid_utf8 = ensure_dict_utf8_validated(
        dict_views.len(),
        selected,
        backing,
        validated,
        all_utf8_validated,
    );

    if all_valid_utf8
        && buf_idx == 0
        && mask.is_none()
        && slice_offset == 0
        && slice_len == page_rows
    {
        let (&width, stream) = payload
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        return HybridRleDecoder::expand_fixed(stream, width, dict_views, page_rows, views);
    }

    let check_bits = if all_valid_utf8 { None } else { validated };
    for_each_selected_code(
        payload,
        page_rows,
        dict_views.len(),
        slice_offset,
        slice_len,
        mask,
        |code| {
            let view = dict_views[code];
            if let Some(bits) = check_bits {
                validate_lazy_dict_entry(code, view, backing, bits)?;
            }
            views.push(rewrite_view_buf_index(view, buf_idx));
            Ok(())
        },
    )
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_dict_views_nullable(
    payload: &[u8],
    valid: &BitBuffer,
    present_count: usize,
    dict_views: &[BinaryView],
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    all_utf8_validated: &AtomicBool,
    buf_idx: u32,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    views: &mut BufferMut<BinaryView>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let selected = mask.map_or(slice_len, Mask::true_count);
    let all_valid_utf8 = ensure_dict_utf8_validated(
        dict_views.len(),
        selected.min(present_count),
        backing,
        validated,
        all_utf8_validated,
    );
    let check_bits = if all_valid_utf8 { None } else { validated };

    if mask.is_none() && slice_offset == 0 && slice_len == valid.len() {
        let codes = HybridRleDecoder::decode_u32_checked(
            stream,
            width,
            present_count,
            Some(dict_views.len()),
        )?;
        let slice = codes.as_slice();
        out_valid.append_buffer(valid);
        let mut p = 0usize;
        for is_v in valid.iter() {
            if is_v {
                let code = slice[p] as usize;
                let view = dict_views[code];
                if let Some(bits) = check_bits {
                    validate_lazy_dict_entry(code, view, backing, bits)?;
                }
                views.push(rewrite_view_buf_index(view, buf_idx));
                p += 1;
            } else {
                views.push(BinaryView::empty_view());
            }
        }
        return Ok(());
    }

    let mut prior = 0usize;
    let mut p = 0usize;
    if selected >= present_count.div_ceil(32) {
        let all = HybridRleDecoder::decode_u32_checked(
            stream,
            width,
            present_count,
            Some(dict_views.len()),
        )?;
        let slice = all.as_slice();
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = slice[p] as usize;
                let view = dict_views[code];
                if let Some(bits) = check_bits {
                    validate_lazy_dict_entry(code, view, backing, bits)?;
                }
                views.push(rewrite_view_buf_index(view, buf_idx));
                out_valid.append(true);
                p += 1;
            } else {
                views.push(BinaryView::empty_view());
                out_valid.append(false);
            }
            Ok(())
        })
    } else {
        let mut codes = SelectedCodes::new(payload, present_count)?;
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = codes.code(p)? as usize;
                vortex_ensure!(
                    code < dict_views.len(),
                    "Dictionary index {code} out of bounds (dict_len = {})",
                    dict_views.len()
                );
                let view = dict_views[code];
                if let Some(bits) = check_bits {
                    validate_lazy_dict_entry(code, view, backing, bits)?;
                }
                views.push(rewrite_view_buf_index(view, buf_idx));
                out_valid.append(true);
                p += 1;
            } else {
                views.push(BinaryView::empty_view());
                out_valid.append(false);
            }
            Ok(())
        })
    }
}
