//! Direct Vortex [`DictArray`] emission when in-memory Parquet page headers prove all touched
//! data pages are dictionary-encoded, even when writers (e.g. DuckDB) omit `encoding_stats`.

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
use crate::pages::hybrid_codes::SelectedCodes;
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
            append_dict_codes_from_page(
                &encoded,
                n,
                &page_valid,
                dict_ref.len(),
                &plan,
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
            let code_slice = codes.as_slice();
            let mut present_codes = Vec::with_capacity(code_slice.len());
            for (idx, &c) in code_slice.iter().enumerate() {
                if (bits[idx >> 3] & (1u8 << (idx & 7))) != 0 {
                    present_codes.push(c);
                }
            }
            dict.resolve_values_for_codes(&present_codes)?
        } else {
            dict.resolve_values_for_codes(codes.as_slice())?
        };

        let final_validity = finalize_validity(validity, dtype)?;
        let codes_arr = PrimitiveArray::new(codes.freeze(), final_validity).into_array();
        Ok(Some(DictArray::try_new(codes_arr, values)?.into_array()))
    }
}

#[expect(clippy::too_many_arguments)]
fn append_dict_codes_from_page(
    encoded: &[u8],
    page_rows: usize,
    page_valid: &PageValidity,
    dict_len: usize,
    plan: &PageSelectionPlan,
    expected_count: usize,
    codes: &mut BufferMut<u32>,
    scratch: &mut BufferMut<u32>,
    validity: &mut Option<BitBufferMut>,
) -> VortexResult<()> {
    let selected = plan.selected_count(page_rows);
    if selected == 0 {
        return Ok(());
    }
    let prior = codes.len();
    let (slice_offset, slice_len, mask) = plan.as_slice_and_mask(page_rows);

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
            } else if selected >= page_rows.div_ceil(32) {
                let (&width, stream) = encoded
                    .split_first()
                    .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
                scratch.clear();
                HybridRleDecoder::decode_u32_append(stream, width, page_rows, None, scratch)?;
                let span = &scratch.as_slice()[slice_offset..slice_offset + slice_len];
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
    if mask.is_none() && slice_offset == 0 && slice_len == valid.len() {
        let (&width, stream) = encoded
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        scratch.clear();
        HybridRleDecoder::decode_u32_append(stream, width, present_count, Some(dict_len), scratch)?;
        let present = scratch.as_slice();
        out_valid.append_buffer(valid);
        let mut p = 0usize;
        for is_v in valid.iter() {
            if is_v {
                codes.push(present[p]);
                p += 1;
            } else {
                codes.push(0);
            }
        }
        return Ok(());
    }

    let mut prior = 0usize;
    let mut p = 0usize;
    if selected >= present_count.div_ceil(32) {
        let (&width, stream) = encoded
            .split_first()
            .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream"))?;
        scratch.clear();
        HybridRleDecoder::decode_u32_append(stream, width, present_count, None, scratch)?;
        let present = scratch.as_slice();
        let mut visit = |row: usize| -> VortexResult<()> {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = present[p];
                vortex_ensure!(
                    (code as usize) < dict_len,
                    "Dictionary code {code} out of bounds (dict_len = {dict_len})"
                );
                codes.push(code);
                out_valid.append(true);
                p += 1;
            } else {
                codes.push(0);
                out_valid.append(false);
            }
            Ok(())
        };
        match mask {
            None => (slice_offset..slice_offset + slice_len).try_for_each(&mut visit),
            Some(mask) => mask
                .to_bit_buffer()
                .set_indices()
                .try_for_each(|i| visit(slice_offset + i)),
        }
    } else {
        let mut cursor = SelectedCodes::new(encoded, present_count)?;
        let mut visit = |row: usize| -> VortexResult<()> {
            p += valid.count_range(prior, row);
            prior = row + 1;
            if valid.value(row) {
                let code = cursor.code(p)?;
                vortex_ensure!(
                    (code as usize) < dict_len,
                    "Dictionary code {code} out of bounds (dict_len = {dict_len})"
                );
                codes.push(code);
                out_valid.append(true);
                p += 1;
            } else {
                codes.push(0);
                out_valid.append(false);
            }
            Ok(())
        };
        match mask {
            None => (slice_offset..slice_offset + slice_len).try_for_each(&mut visit),
            Some(mask) => mask
                .to_bit_buffer()
                .set_indices()
                .try_for_each(|i| visit(slice_offset + i)),
        }
    }
}
