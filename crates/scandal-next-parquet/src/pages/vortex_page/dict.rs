//! Single-pass `RLE_DICTIONARY` / `PLAIN_DICTIONARY` append helpers for
//! [`super::decode::PageAccumulator`].

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use vortex_array::arrays::varbinview::BinaryView;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::plain::visit_selected_rows;
use super::{DICT_UTF8_ALL_VALID, DICT_UTF8_BULK_FAILED};
use crate::pages::hybrid_codes::{SelectedCodes, scatter_try_fn_into};
use crate::pages::{HybridRleDecoder, PlainDecoder};

#[expect(clippy::too_many_arguments)]
fn for_each_selected_code(
    payload: &[u8],
    page_rows: usize,
    dict_len: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    scratch: &mut BufferMut<u32>,
    mut f: impl FnMut(usize) -> VortexResult<()>,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let count = mask.map_or(slice_len, Mask::true_count);
    let unpack_end = slice_offset + slice_len;
    // The SIMD unpacker works in blocks of 32; once selected rows can touch every block in
    // `0..unpack_end`, bulk-unpack into the reusable `scratch` buffer and stop at `unpack_end`!
    if count >= unpack_end.div_ceil(32) {
        let check_all = mask.is_none() && slice_offset == 0;
        scratch.clear();
        HybridRleDecoder::decode_u32_append(
            stream,
            width,
            unpack_end,
            check_all.then_some(dict_len),
            scratch,
        )?;
        let slice = scratch.as_slice();
        if check_all {
            for &code in &slice[..slice_len] {
                f(code as usize)?;
            }
            Ok(())
        } else {
            visit_selected_rows(slice_offset, slice_len, mask, |row| {
                let idx = slice[row] as usize;
                vortex_ensure!(
                    idx < dict_len,
                    "Dictionary index {idx} out of bounds (dict_len = {dict_len})"
                );
                f(idx)
            })
        }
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

#[expect(clippy::too_many_arguments)]
pub(super) fn append_dict_fixed<T: Copy + 'static>(
    payload: &[u8],
    page_rows: usize,
    dict: &[T],
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    scratch: &mut BufferMut<u32>,
    out: &mut BufferMut<T>,
) -> VortexResult<()> {
    if mask.is_none() && slice_offset == 0 && slice_len == page_rows {
        let (&width, stream) = payload
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        return HybridRleDecoder::expand_fixed(stream, width, dict, page_rows, out);
    }
    let selected = mask.map_or(slice_len, Mask::true_count);
    out.reserve(selected);
    for_each_selected_code(
        payload,
        page_rows,
        dict.len(),
        slice_offset,
        slice_len,
        mask,
        scratch,
        |code| {
            // SAFETY: `for_each_selected_code` verified `code < dict.len()`.
            out.push(unsafe { *dict.get_unchecked(code) });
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
    scratch: &mut BufferMut<u32>,
    out: &mut BufferMut<T>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let selected = mask.map_or(slice_len, Mask::true_count);
    if mask.is_none() {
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
            out.push_n(T::default(), slice_len);
            return Ok(());
        }
        if sub_present >= unpack_end.div_ceil(32) {
            scratch.clear();
            HybridRleDecoder::decode_u32_append(
                stream,
                width,
                unpack_end,
                is_full.then_some(dict.len()),
                scratch,
            )?;
            let slice = scratch.as_slice();
            if !is_full {
                vortex_ensure!(
                    slice[p_start..unpack_end]
                        .iter()
                        .all(|&c| (c as usize) < dict.len()),
                    "Dictionary index out of bounds (dict_len = {})",
                    dict.len()
                );
            }
            scatter_try_fn_into(&sub_valid, T::default(), out, p_start, |p| {
                // SAFETY: Every code in `p_start..unpack_end` verified `< dict.len()`.
                Ok(unsafe { *dict.get_unchecked(slice[p] as usize) })
            })?;
        } else {
            let mut codes = SelectedCodes::new(payload, present_count)?;
            scatter_try_fn_into(&sub_valid, T::default(), out, p_start, |p| {
                let code = codes.code(p)? as usize;
                vortex_ensure!(
                    code < dict.len(),
                    "Dictionary index {code} out of bounds (dict_len = {})",
                    dict.len()
                );
                Ok(unsafe { *dict.get_unchecked(code) })
            })?;
        }
        return Ok(());
    }

    let unpack_end = valid.count_range(0, slice_offset + slice_len);
    let mut prior = 0usize;
    let mut p = 0usize;
    if selected >= unpack_end.div_ceil(32) {
        scratch.clear();
        HybridRleDecoder::decode_u32_append(stream, width, unpack_end, None, scratch)?;
        let slice = scratch.as_slice();
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = slice[p] as usize;
                vortex_ensure!(
                    code < dict.len(),
                    "Dictionary index {code} out of bounds (dict_len = {})",
                    dict.len()
                );
                out.push(unsafe { *dict.get_unchecked(code) });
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
                out.push(unsafe { *dict.get_unchecked(code) });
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
    window_expected_count: usize,
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    utf8_bulk_state: &AtomicU8,
) -> bool {
    if validated.is_none() {
        return true;
    }
    match utf8_bulk_state.load(Ordering::Acquire) {
        DICT_UTF8_ALL_VALID => return true,
        DICT_UTF8_BULK_FAILED => return false,
        _ => {}
    }
    // Dense fast path: bulk-validate the dictionary once using the window's `expected_count`
    // instead of a single page's row count so multi-page RGs hit `expand_fixed` on every page!
    if window_expected_count.saturating_mul(2) >= dict_len {
        if PlainDecoder::validate_plain_utf8(backing.as_ref(), dict_len).is_ok() {
            utf8_bulk_state.store(DICT_UTF8_ALL_VALID, Ordering::Release);
            return true;
        }
        utf8_bulk_state.store(DICT_UTF8_BULK_FAILED, Ordering::Release);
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
    window_expected_count: usize,
    dict_views: &[BinaryView],
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    utf8_bulk_state: &AtomicU8,
    buf_idx: u32,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    scratch: &mut BufferMut<u32>,
    views: &mut BufferMut<BinaryView>,
) -> VortexResult<()> {
    let selected = mask.map_or(slice_len, Mask::true_count);
    let all_valid_utf8 = ensure_dict_utf8_validated(
        dict_views.len(),
        window_expected_count.max(selected),
        backing,
        validated,
        utf8_bulk_state,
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
    views.reserve(selected);
    for_each_selected_code(
        payload,
        page_rows,
        dict_views.len(),
        slice_offset,
        slice_len,
        mask,
        scratch,
        |code| {
            // SAFETY: `for_each_selected_code` verified `code < dict_views.len()`.
            let view = unsafe { *dict_views.get_unchecked(code) };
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
    window_expected_count: usize,
    dict_views: &[BinaryView],
    backing: &ByteBuffer,
    validated: Option<&[AtomicU64]>,
    utf8_bulk_state: &AtomicU8,
    buf_idx: u32,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    scratch: &mut BufferMut<u32>,
    views: &mut BufferMut<BinaryView>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let (&width, stream) = payload
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
    let selected = mask.map_or(slice_len, Mask::true_count);
    let all_valid_utf8 = ensure_dict_utf8_validated(
        dict_views.len(),
        window_expected_count.max(selected.min(present_count)),
        backing,
        validated,
        utf8_bulk_state,
    );
    let check_bits = if all_valid_utf8 { None } else { validated };

    if mask.is_none() {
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
            views.push_n(BinaryView::empty_view(), slice_len);
            return Ok(());
        }
        if sub_present >= unpack_end.div_ceil(32) {
            scratch.clear();
            HybridRleDecoder::decode_u32_append(
                stream,
                width,
                unpack_end,
                is_full.then_some(dict_views.len()),
                scratch,
            )?;
            let slice = scratch.as_slice();
            if !is_full {
                vortex_ensure!(
                    slice[p_start..unpack_end]
                        .iter()
                        .all(|&c| (c as usize) < dict_views.len()),
                    "Dictionary index out of bounds (dict_len = {})",
                    dict_views.len()
                );
            }
            scatter_try_fn_into(&sub_valid, BinaryView::empty_view(), views, p_start, |p| {
                let code = slice[p] as usize;
                let view = unsafe { *dict_views.get_unchecked(code) };
                if let Some(bits) = check_bits {
                    validate_lazy_dict_entry(code, view, backing, bits)?;
                }
                Ok(rewrite_view_buf_index(view, buf_idx))
            })?;
        } else {
            let mut codes = SelectedCodes::new(payload, present_count)?;
            scatter_try_fn_into(&sub_valid, BinaryView::empty_view(), views, p_start, |p| {
                let code = codes.code(p)? as usize;
                vortex_ensure!(
                    code < dict_views.len(),
                    "Dictionary index {code} out of bounds (dict_len = {})",
                    dict_views.len()
                );
                let view = unsafe { *dict_views.get_unchecked(code) };
                if let Some(bits) = check_bits {
                    validate_lazy_dict_entry(code, view, backing, bits)?;
                }
                Ok(rewrite_view_buf_index(view, buf_idx))
            })?;
        }
        return Ok(());
    }

    let unpack_end = valid.count_range(0, slice_offset + slice_len);
    let mut prior = 0usize;
    let mut p = 0usize;
    if selected >= unpack_end.div_ceil(32) {
        scratch.clear();
        HybridRleDecoder::decode_u32_append(stream, width, unpack_end, None, scratch)?;
        let slice = scratch.as_slice();
        visit_selected_rows(slice_offset, slice_len, mask, |row| {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = slice[p] as usize;
                vortex_ensure!(
                    code < dict_views.len(),
                    "Dictionary index {code} out of bounds (dict_len = {})",
                    dict_views.len()
                );
                let view = unsafe { *dict_views.get_unchecked(code) };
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
                let view = unsafe { *dict_views.get_unchecked(code) };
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
