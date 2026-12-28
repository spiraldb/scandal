//! Direct Vortex [`DictArray`] emission when in-memory Parquet page headers prove all touched
//! data pages are dictionary-encoded, even when writers (e.g. DuckDB) omit `encoding_stats`.

#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::{
    _mm512_mask_compressstoreu_epi32, _mm512_maskz_expandloadu_epi32, _pext_u64,
};
use std::ops::Range;
use std::sync::Arc;

use parquet::basic::Type as PhysicalType;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescPtr;
use scandal::plan::RowSet;
use vortex_array::arrays::{DictArray, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::filter::append_filtered;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::decode::finalize_validity;
use super::stream::{PageSelectionPlan, page_overlaps_selection, page_selection};
use crate::chunk::{data_page_encodings, uses_dictionary};
use crate::pages::array_reader::SingleColumnRowGroup;
use crate::pages::hybrid_codes::{SelectedCodes, scatter_slice_into};
use crate::pages::{
    DecodedDictValues, DefLevelSplitter, HybridRleDecoder, PageValidity, ParquetDictDecoder,
};

/// Upfront metadata check for [`SingleColumnRowGroup::try_decode_dict_array`].
fn col_meta_may_be_dictionary_encoded(
    col_meta: &ColumnChunkMetaData,
    is_full_row_group: bool,
) -> bool {
    if col_meta.dictionary_page_offset().is_none() {
        return false;
    }
    let mut stats = data_page_encodings(col_meta).peekable();
    if stats.peek().is_some() {
        return if is_full_row_group {
            stats.all(uses_dictionary)
        } else {
            stats.any(uses_dictionary)
        };
    }
    col_meta.encodings().any(uses_dictionary)
}

impl SingleColumnRowGroup<'_> {
    /// Emits a Vortex [`DictArray`] directly when actual in-memory page headers prove all touched
    /// data pages are dictionary-encoded (`RLE_DICTIONARY` / `PLAIN_DICTIONARY`), without
    /// requiring `ColumnMetaData.encoding_stats`.
    ///
    /// Pre-scans resident Thrift page headers before decompressing any page so mixed dict+`PLAIN`
    /// columns decline cleanly with zero wasted decompression.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_decode_dict_array(
        &self,
        allocator: &BufferAllocatorRef,
        descr: &ColumnDescPtr,
        dtype: &DType,
        rows: &RowSet,
        runs: Option<&[Range<u64>]>,
        mut page_start: u64,
        expected_count: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        let is_full_row_group = u64::try_from(expected_count).ok() == Some(self.rg_rows);
        if descr.physical_type() == PhysicalType::INT96
            || !col_meta_may_be_dictionary_encoded(self.col_meta, is_full_row_group)
        {
            return Ok(None);
        }
        if expected_count == 0 {
            return Ok(Some(Canonical::empty(dtype).into_array()));
        }

        let max_def_level = descr.max_def_level();
        let mut reader = self
            .page_reader_borrowed()
            .map_err(|e| vortex_err!("{e}"))?;

        let has_cached_dict = self
            .shared_dict_values
            .as_ref()
            .is_some_and(|c| c.get().is_some());
        // Zero-decompress Thrift header pre-scan over all touched pages prevents double
        // decompression on mixed dict+PLAIN columns before decompressing a single page.
        if !reader.all_touched_data_pages_dictionary(
            self.last_needed_row,
            has_cached_dict,
            |p_start, p_end| {
                page_overlaps_selection(
                    rows,
                    runs,
                    self.window_range.start,
                    self.first_needed_row,
                    self.last_needed_row,
                    p_start,
                    p_end,
                )
            },
        ) {
            return Ok(None);
        }

        let mut dict: Option<Arc<DecodedDictValues>> = self
            .shared_dict_values
            .as_ref()
            .and_then(|c| c.get().map(Arc::clone));
        let mut saved_dict_page: Option<Page> = None;
        let mut codes: BufferMut<u32> = allocator.with_capacity(expected_count);
        let mut scratch: BufferMut<u32> = BufferMut::empty();
        let mut validity: Option<BitBufferMut> = None;

        while page_start < self.last_needed_row {
            let Some(meta) = reader.peek_next_page().map_err(|e| vortex_err!("{e}"))? else {
                break;
            };
            if meta.is_dict {
                if reader.supports_deferred_dictionary() {
                    reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                } else {
                    saved_dict_page = reader.get_next_page().map_err(|e| vortex_err!("{e}"))?;
                }
                continue;
            }
            let Some(n) = meta.num_rows.or(meta.num_levels) else {
                return Ok(None);
            };
            vortex_ensure!(
                n as u64 <= self.rg_rows.saturating_sub(page_start),
                "Invalid Parquet page row count {n}"
            );
            if n == 0 {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            }
            let page_end = page_start + n as u64;
            let plan = page_selection(
                rows,
                runs,
                self.window_range.start,
                self.first_needed_row,
                self.last_needed_row,
                page_start,
                page_end,
            );
            page_start = page_end;

            if matches!(plan, PageSelectionPlan::Skip) {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            }

            if let Some(enc) = reader.peek_next_encoding()
                && !uses_dictionary(enc)
            {
                return Ok(None);
            }

            let page = reader
                .get_next_page()
                .map_err(|e| vortex_err!("{e}"))?
                .ok_or_else(|| vortex_err!("Missing selected Parquet data page"))?;
            vortex_ensure!(
                page.is_data_page() && page.num_values() as usize == n,
                "Parquet page row count mismatch"
            );
            if !uses_dictionary(page.encoding()) {
                return Ok(None);
            }

            let dict_ref = match &dict {
                Some(d) => d,
                None => {
                    let Some(dict_page) =
                        self.resolve_raw_dict_page(&mut reader, &mut saved_dict_page)?
                    else {
                        return Ok(None);
                    };
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &dict_page, descr, dtype,
                    )?);
                    if let Some(slot) = &self.shared_dict_values {
                        let _ = slot.set(Arc::clone(&decoded));
                    }
                    dict.insert(decoded)
                }
            };

            let (encoded, page_valid) = DefLevelSplitter::split_flat_page(&page, max_def_level)?;
            let (slice_offset, slice_len, mask) = plan.as_slice_and_mask(n);
            append_dict_codes(
                &encoded,
                n,
                &page_valid,
                dict_ref.len(),
                slice_offset,
                slice_len,
                mask,
                expected_count,
                &mut codes,
                &mut scratch,
                &mut validity,
            )?;
        }

        vortex_ensure!(
            codes.len() == expected_count,
            "DictArray decoder produced {} rows, expected {expected_count}",
            codes.len()
        );
        let Some(dict) = dict else {
            return Ok(None);
        };

        let values = if !dict.needs_present_codes_for_validation() {
            dict.resolve_values_for_codes(&[])?
        } else if let Some(vbits) = &validity {
            let bits = vbits.as_slice();
            let bit_len = vbits.len();
            let full_bytes = bit_len >> 3;
            let rem_bits = bit_len & 7;
            let (chunks, tail) = bits[..full_bytes].as_chunks::<8>();
            let mut present_count = 0usize;
            for &c in chunks {
                present_count += u64::from_ne_bytes(c).count_ones() as usize;
            }
            for &b in tail {
                present_count += b.count_ones() as usize;
            }
            if rem_bits != 0 {
                present_count += (bits[full_bytes] & ((1u8 << rem_bits) - 1)).count_ones() as usize;
            }
            if let Some(arr) = dict.try_resolve_dense(present_count) {
                arr
            } else {
                let code_slice = codes.as_slice();
                let mut present_codes = Vec::with_capacity(present_count);
                for (idx, &c) in code_slice.iter().enumerate() {
                    if (bits[idx >> 3] & (1u8 << (idx & 7))) != 0 {
                        present_codes.push(c);
                    }
                }
                dict.resolve_values_for_codes(&present_codes)?
            }
        } else if let Some(arr) = dict.try_resolve_dense(codes.len()) {
            arr
        } else {
            dict.resolve_values_for_codes(codes.as_slice())?
        };

        let final_validity = finalize_validity(validity, dtype)?;
        let codes_arr = PrimitiveArray::new(codes.freeze(), final_validity).into_array();
        Ok(Some(DictArray::try_new(codes_arr, values)?.into_array()))
    }
}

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
            #[cfg(target_arch = "x86_64")]
            if std::is_x86_feature_detected!("avx512f") && std::is_x86_feature_detected!("bmi2") {
                // SAFETY: checked the target feature.
                unsafe { expand(&sub_valid, None, present, codes) };
                return Ok(());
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
        #[cfg(target_arch = "x86_64")]
        if dict_len != 0
            && std::is_x86_feature_detected!("avx512f")
            && std::is_x86_feature_detected!("bmi2")
        {
            let first = codes.len();
            // SAFETY: checked both target features.
            unsafe {
                expand(
                    &present,
                    Some((&selection, out_valid)),
                    &values[start..],
                    codes,
                );
            }
            if let Some(&max) = codes.as_slice()[first..].iter().max() {
                check(max)?;
            }
            return Ok(());
        }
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

/// Expand physical codes into logical rows and compact the selected lanes.
/// A short last word is padded with zeros in both masks.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,bmi2")]
fn expand(
    present: &BitBuffer,
    selected: Option<(&BitBuffer, &mut BitBufferMut)>,
    mut input: &[u32],
    codes: &mut BufferMut<u32>,
) {
    let first = codes.len();
    let count = selected
        .as_ref()
        .map_or(present.len(), |(s, _)| s.true_count());
    codes.push_n(0, count);
    let mut output = &mut codes.as_mut_slice()[first..];
    let masks = selected.as_ref().map(|(rows, _)| rows.chunks());
    let mut keep = masks.as_ref().zip(selected).map(|(rows, (_, validity))| {
        validity.append_n(true, count);
        (rows.iter_padded(), validity)
    });
    for (i, word) in present.chunks().iter_padded().enumerate() {
        let n = (present.len() - i * 64).min(64);
        if n == 0 {
            break;
        }
        let selected = if let Some((rows, validity)) = &mut keep {
            let rows = rows.next().unwrap_or_default();
            let base = validity.len() - output.len();
            let mut nulls = _pext_u64(!word, rows);
            while nulls != 0 {
                validity.unset(base + nulls.trailing_zeros() as usize);
                nulls &= nulls - 1;
            }
            rows
        } else {
            u64::MAX >> (64 - n)
        };
        #[expect(
            clippy::cast_possible_truncation,
            reason = "each SIMD instruction consumes only the next 16 mask bits"
        )]
        for shift in (0..n).step_by(16) {
            let load = (word >> shift) as u16;
            let store = (selected >> shift) as u16;
            let (src, rest) = input.split_at(load.count_ones() as usize);
            input = rest;
            let (dst, rest) = output.split_at_mut(store.count_ones() as usize);
            output = rest;
            // SAFETY: the instructions touch exactly popcount(mask) consecutive
            // elements, checked by the slice splits, with no alignment requirement.
            unsafe {
                let values = _mm512_maskz_expandloadu_epi32(load, src.as_ptr().cast());
                _mm512_mask_compressstoreu_epi32(dst.as_mut_ptr().cast(), store, values);
            }
        }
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

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn expand_matches_packed_rows() -> VortexResult<()> {
        if !(std::is_x86_feature_detected!("avx512f") && std::is_x86_feature_detected!("bmi2")) {
            return Ok(());
        }
        for seed in 0..2000usize {
            let len = seed % 269;
            let valid =
                BitBuffer::collect_bool(len + 3, |i| i % (1 + seed % 19) != 0).slice(3..len + 3);
            let rows =
                BitBuffer::collect_bool(len + 5, |i| i % (1 + seed % 23) != 0).slice(5..len + 5);
            let values = (1u32..).take(valid.true_count()).collect::<Vec<_>>();
            let mut codes = BufferMut::empty();
            let mut out = BitBufferMut::with_capacity(len);
            // SAFETY: checked both target features.
            unsafe { expand(&valid, Some((&rows, &mut out)), &values, &mut codes) };
            let mut plain = BufferMut::empty();
            let mut validity = BitBufferMut::with_capacity(len);
            gather_selected(&valid, &rows, 0, &mut plain, &mut validity, |i| {
                Ok(values[i])
            })?;
            assert_eq!(out.freeze(), validity.freeze());
            assert_eq!(codes.as_slice(), plain.as_slice());

            codes.clear();
            plain.clear();
            // SAFETY: the same feature checks cover the unfiltered call.
            unsafe { expand(&valid, None, &values, &mut codes) };
            scatter_slice_into(&valid, &values, &mut plain);
            assert_eq!(codes.as_slice(), plain.as_slice());
        }
        Ok(())
    }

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
