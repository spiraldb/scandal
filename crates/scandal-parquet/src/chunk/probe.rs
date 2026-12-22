//! Sorted lookup over encoded pages. Probe comparisons borrow dictionary values.
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use scandal::kernel::{CompressedProbe, ParsedProbeKeys, SortOrder};
use scandal::plan::{KeySlice, ReadBuffers, RowSet};
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_temporal::datetime::AnyTemporal;

use super::{ParquetColumnChunk, slice_range_pairs_from_read_buffers};
use crate::pages::decompress::SequentialPageStream;
use crate::pages::{
    DecodedDictValues, DefLevelSplitter, HybridRleDecoder, PageStream, PageValidity,
    ParquetDictDecoder, PlainDecoder, SparseChunkReader,
};

impl ParquetColumnChunk {
    pub(super) fn probe_window(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        if self.col_descr.physical_type() == PhysicalType::INT96 {
            return None;
        }
        let storage_dtype = probe_storage_dtype(&self.dtype)?;
        let win_len = self
            .window_range
            .end
            .saturating_sub(self.window_range.start);
        if (keys.len == 0 && keys.data.is_empty()) || win_len == 0 {
            return Some(Ok(RowSet::empty()));
        }
        // The page kernels search complete pages. The input promises order
        // only within the logical window, so both edges must be page cuts.
        if self.window_range != (0..self.rg_rows) {
            let locs = self.page_locations.as_deref()?;
            for edge in [self.window_range.start, self.window_range.end] {
                if edge != 0
                    && edge != self.rg_rows
                    && locs
                        .binary_search_by_key(&i64::try_from(edge).ok()?, |p| p.first_row_index)
                        .is_err()
                {
                    return None;
                }
            }
        }
        Some(self.probe_sorted_inner(storage_dtype, keys, *order, win_len, bufs))
    }
}

impl ParquetColumnChunk {
    fn probe_sorted_inner(
        &self,
        storage_dtype: &DType,
        keys: &KeySlice<'_>,
        order: SortOrder,
        win_len: u64,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let parsed_keys = ParsedProbeKeys::parse(storage_dtype, keys)?;
        let full_window = RowSet::from_range(0..win_len);
        let needed = self.planned_ranges(&full_window)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;

        let reader = Arc::new(SparseChunkReader::from_slices(self.file_len, &slices)?);
        let sound_locs = self.page_locations.as_deref();

        let mut window_runs: Vec<Range<u64>> = Vec::new();
        let mut local_dict: Option<Arc<DecodedDictValues>> = self.state.values.get().cloned();

        if let Some(locs) = sound_locs {
            let first_p = locs
                .partition_point(|l| {
                    u64::try_from(l.first_row_index).unwrap_or(0) <= self.window_range.start
                })
                .saturating_sub(1);

            for (off_i, loc) in locs[first_p..].iter().enumerate() {
                let p_idx = first_p + off_i;
                let p_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                if p_start >= self.window_range.end {
                    break;
                }
                let p_end = locs
                    .get(p_idx + 1)
                    .and_then(|n| u64::try_from(n.first_row_index).ok())
                    .unwrap_or(self.rg_rows);
                if p_end <= self.window_range.start {
                    continue;
                }

                let page = PageStream::indexed_page(
                    &reader,
                    &self.col_meta,
                    self.rg_rows,
                    loc,
                    self.boundary_page_cache.as_deref(),
                )?;
                let page_matched = self.probe_single_data_page(
                    &page,
                    storage_dtype,
                    &parsed_keys,
                    order,
                    &reader,
                    &mut local_dict,
                )?;
                append_clipped_page_runs(
                    &page_matched,
                    p_start,
                    &self.window_range,
                    &mut window_runs,
                );
            }
        } else {
            let mut stream =
                SequentialPageStream::try_new(Arc::clone(&reader), &self.col_meta, self.rg_rows)?;
            let mut page_row_cursor = 0u64;

            while let Some(peek) = stream.peek_next()? {
                if peek.is_dictionary {
                    let Some(dict_page) = stream.next_page()? else {
                        break;
                    };
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &dict_page,
                        &self.col_descr,
                        &self.dtype,
                    )?);
                    let _ = self.state.values.set(Arc::clone(&decoded));
                    local_dict = Some(decoded);
                    continue;
                }
                if page_row_cursor >= self.window_range.end {
                    break;
                }
                let p_start = page_row_cursor;
                let p_end = p_start.saturating_add(peek.num_rows);
                page_row_cursor = p_end;

                if p_end <= self.window_range.start {
                    stream.skip_next()?;
                    continue;
                }
                let Some(page) = stream.next_page()? else {
                    break;
                };
                let page_matched = self.probe_single_data_page(
                    &page,
                    storage_dtype,
                    &parsed_keys,
                    order,
                    &reader,
                    &mut local_dict,
                )?;
                append_clipped_page_runs(
                    &page_matched,
                    p_start,
                    &self.window_range,
                    &mut window_runs,
                );
            }
        }

        Ok(RowSet::from_ranges(window_runs))
    }

    fn ensure_probe_dict(
        &self,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<Arc<DecodedDictValues>> {
        if let Some(d) = local_dict {
            return Ok(Arc::clone(d));
        }
        if let Some(d) = self.state.values.get() {
            *local_dict = Some(Arc::clone(d));
            return Ok(Arc::clone(d));
        }

        if let Some(cached_page) = self.state.page.get() {
            let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                cached_page,
                &self.col_descr,
                &self.dtype,
            )?);
            let _ = self.state.values.set(Arc::clone(&decoded));
            *local_dict = Some(Arc::clone(&decoded));
            return Ok(decoded);
        }

        let first = self
            .page_locations
            .as_deref()
            .and_then(|pages| pages.first())
            .ok_or_else(|| vortex_err!("Missing dictionary before sequential data page"))?;
        let dict_page = PageStream::decode_dictionary_only(
            Arc::clone(reader),
            &self.col_meta,
            self.rg_rows,
            first.clone(),
        )?
        .ok_or_else(|| vortex_err!("Missing dictionary before indexed data page"))?;
        let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
            &dict_page,
            &self.col_descr,
            &self.dtype,
        )?);
        let _ = self.state.values.set(Arc::clone(&decoded));
        let _ = self.state.page.set(dict_page);
        *local_dict = Some(Arc::clone(&decoded));
        Ok(decoded)
    }

    #[allow(deprecated)]
    fn probe_single_data_page(
        &self,
        page: &Page,
        storage_dtype: &DType,
        keys: &ParsedProbeKeys<'_>,
        order: SortOrder,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<Vec<Range<u64>>> {
        let (val_bytes, page_valid) =
            DefLevelSplitter::split_flat_page(page, self.col_descr.max_def_level())?;
        let present = page_valid.present_count();
        if present == 0 {
            return Ok(Vec::new());
        }

        let enc = page.encoding();
        let present_matched = match enc {
            Encoding::PLAIN => probe_plain_present_values(
                self.col_descr.physical_type(),
                self.col_descr.type_length(),
                &val_bytes,
                present,
                keys,
                order,
            )?,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let dict = self.ensure_probe_dict(reader, local_dict)?;
                probe_dict_present_values(&val_bytes, present, &dict, keys, order)?
            }
            _ => {
                let non_null_dt = storage_dtype.as_nonnullable();
                let decoded_present = PlainDecoder::decode_present_values(
                    enc,
                    self.col_descr.physical_type(),
                    self.col_descr.type_length(),
                    &val_bytes,
                    present,
                    &non_null_dt,
                )?;
                keys.probe_present(&decoded_present, decoded_present.len(), |i| i, order)?
            }
        };

        Ok(match page_valid {
            PageValidity::Nullable {
                valid,
                present_count,
            } => CompressedProbe::expand_present(present_matched, &valid, present_count),
            _ => present_matched,
        })
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    let storage = match dtype {
        // Temporal values sort by the signed integer in their declared unit.
        DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some() => ext.storage_dtype(),
        other => other,
    };
    ParsedProbeKeys::supports(storage).then_some(storage)
}

fn probe_plain_present_values(
    phys: PhysicalType,
    fixed_type_len: i32,
    val_bytes: &Bytes,
    present: usize,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<Vec<Range<u64>>> {
    // Borrow fixed-width chunks directly, including unaligned payloads.
    // Only pivots touched during the search are decoded.
    macro_rules! fixed {
        ($ty:ty, $keys:expr, $kernel:ident) => {{
            let (values, _) = val_bytes.as_chunks::<{ size_of::<$ty>() }>();
            vortex_ensure!(values.len() >= present, "Truncated PLAIN {phys:?} page");
            Ok(CompressedProbe::$kernel(
                0..present,
                |i| <$ty>::from_le_bytes(values[i]).into(),
                $keys,
                order,
            ))
        }};
    }
    match (phys, keys) {
        (PhysicalType::INT32, ParsedProbeKeys::Signed(k)) => fixed!(i32, k, gallop_ord),
        (PhysicalType::INT32, ParsedProbeKeys::Unsigned(k)) => fixed!(u32, k, gallop_ord),
        (PhysicalType::INT64, ParsedProbeKeys::Signed(k)) => fixed!(i64, k, gallop_ord),
        (PhysicalType::INT64, ParsedProbeKeys::Unsigned(k)) => fixed!(u64, k, gallop_ord),
        (PhysicalType::FLOAT, ParsedProbeKeys::Float(k)) => fixed!(f32, k, gallop_float),
        (PhysicalType::DOUBLE, ParsedProbeKeys::Float(k)) => fixed!(f64, k, gallop_float),
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, ParsedProbeKeys::Bytes(b_keys)) => {
            let width = usize::try_from(fixed_type_len).map_err(|e| {
                vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length {fixed_type_len}: {e}")
            })?;
            let need = present
                .checked_mul(width)
                .ok_or_else(|| vortex_err!("PLAIN FIXED_LEN_BYTE_ARRAY byte len overflow"))?;
            vortex_ensure!(
                val_bytes.len() >= need,
                "Truncated PLAIN FIXED_LEN_BYTE_ARRAY page"
            );
            let raw = &val_bytes[..need];
            Ok(CompressedProbe::gallop_ord(
                0..present,
                |idx| &raw[idx * width..(idx + 1) * width],
                b_keys,
                order,
            ))
        }
        (PhysicalType::BYTE_ARRAY, ParsedProbeKeys::Bytes(b_keys)) => {
            let mut spans: Vec<Range<usize>> = Vec::with_capacity(present);
            let mut pos = 0usize;
            let raw = val_bytes.as_ref();
            for _ in 0..present {
                let Some(hdr) = raw.get(pos..pos + 4) else {
                    vortex_bail!("Truncated PLAIN BYTE_ARRAY length header at {pos}");
                };
                let len = usize::try_from(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
                    .map_err(|e| vortex_err!("PLAIN BYTE_ARRAY len overflow: {e}"))?;
                pos += 4;
                let end = pos
                    .checked_add(len)
                    .ok_or_else(|| vortex_err!("PLAIN BYTE_ARRAY end overflow"))?;
                vortex_ensure!(end <= raw.len(), "Truncated PLAIN BYTE_ARRAY payload");
                spans.push(pos..end);
                pos = end;
            }
            Ok(CompressedProbe::gallop_ord(
                0..present,
                |idx| &raw[spans[idx].clone()],
                b_keys,
                order,
            ))
        }
        _ => vortex_bail!(
            "Incompatible physical type {phys:?} and probe key domain in probe_plain_present_values"
        ),
    }
}

fn probe_dict_present_values(
    encoded_codes: &Bytes,
    present: usize,
    dict: &DecodedDictValues,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<Vec<Range<u64>>> {
    if present == 0 {
        return Ok(Vec::new());
    }
    let (&bit_width, code_stream) = encoded_codes
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream (missing bit_width)"))?;
    let codes_buf =
        HybridRleDecoder::decode_u32_checked(code_stream, bit_width, present, Some(dict.len()))?;
    let codes = codes_buf.as_slice();
    // Codes were checked against dict.len(). Search the ordered page
    // through them directly, regardless of the dictionary's physical order.
    let index = |row: usize| codes[row] as usize;
    match (dict, keys) {
        (
            DecodedDictValues::DeferredUtf8 {
                raw_bytes, slices, ..
            },
            ParsedProbeKeys::Bytes(keys),
        ) => Ok(CompressedProbe::gallop_ord(
            0..present,
            |row| &raw_bytes[slices[index(row)].clone()],
            keys,
            order,
        )),
        (DecodedDictValues::Ready { array, .. }, _) => {
            // probe_storage_dtype admits only order-preserving temporal extensions.
            // Projection still needs the logical dictionary held in the cache.
            let extension = array.as_opt::<Extension>();
            let storage = extension.as_ref().map_or(array, |ext| ext.storage_array());
            keys.probe_present(storage, present, index, order)
        }
        _ => vortex_bail!("Incompatible dictionary and probe key domain"),
    }
}

fn append_clipped_page_runs(
    page_matched: &[Range<u64>],
    page_rg_start: u64,
    window_range: &Range<u64>,
    out_window_runs: &mut Vec<Range<u64>>,
) {
    if page_matched.is_empty() {
        return;
    }
    for local in page_matched {
        let rg_lo = page_rg_start.saturating_add(local.start);
        let rg_hi = page_rg_start.saturating_add(local.end);
        let clip_lo = rg_lo.max(window_range.start);
        let clip_hi = rg_hi.min(window_range.end);
        if clip_lo < clip_hi {
            out_window_runs.push((clip_lo - window_range.start)..(clip_hi - window_range.start));
        }
    }
}
