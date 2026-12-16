//! Sorted lookup over encoded pages. Probe comparisons borrow dictionary values.
use std::cmp::Ordering as CmpOrdering;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use scandal::kernel::{CompressedProbe, NullsOrder, SortOrder, SortedNullSpan, ZoneGallop};
use scandal::plan::{KeySlice, ReadBuffers, RowSet};
use vortex_array::ArrayRef;
use vortex_array::arrays::{Primitive, VarBinView};
use vortex_array::dtype::{DType, PType};
use vortex_buffer::{Alignment, Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::{ParquetColumnChunk, slice_range_pairs_from_read_buffers};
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
        if keys.len == 0 || win_len == 0 {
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
                PageStream::try_new(Arc::clone(&reader), &self.col_meta, self.rg_rows, None)?;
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
    ) -> VortexResult<RowSet> {
        let (val_bytes, page_valid) =
            DefLevelSplitter::split_flat_page(page, self.col_descr.max_def_level())?;
        let present = page_valid.present_count();
        if present == 0 {
            return Ok(RowSet::empty());
        }

        let enc = page.encoding();
        let present_matched = match enc {
            Encoding::PLAIN => probe_plain_present_values(
                self.col_descr.physical_type(),
                self.col_descr.type_length(),
                storage_dtype,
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
                let decoded_present = PlainDecoder::decode_values_with_validity(
                    enc,
                    self.col_descr.physical_type(),
                    self.col_descr.type_length(),
                    &val_bytes,
                    &PageValidity::NonNullable(present),
                    &non_null_dt,
                )?;
                probe_decoded_present_array(&decoded_present, keys, order)?
            }
        };

        map_present_runs_to_page_runs(present_matched, &page_valid, order)
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    match dtype {
        DType::Primitive(
            PType::I8
            | PType::I16
            | PType::I32
            | PType::I64
            | PType::U8
            | PType::U16
            | PType::U32
            | PType::U64
            | PType::F32
            | PType::F64,
            _,
        )
        | DType::Utf8(_)
        | DType::Binary(_) => Some(dtype),
        DType::Extension(ext) => probe_storage_dtype(ext.storage_dtype()),
        _ => None,
    }
}

enum ParsedProbeKeys<'a> {
    Signed(Vec<i64>),
    Unsigned(Vec<u64>),
    Float(Vec<f64>),
    Bytes(Vec<&'a [u8]>),
}

impl<'a> ParsedProbeKeys<'a> {
    fn parse(storage_dtype: &DType, keys: &'a KeySlice<'a>) -> VortexResult<Self> {
        match storage_dtype {
            DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid signed integer KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<i64> = match width {
                    #[expect(clippy::cast_possible_wrap, reason = "i8 LE byte encoding")]
                    1 => keys.data.iter().map(|&b| i64::from(b as i8)).collect(),
                    2 => keys
                        .data
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| i64::from(i16::from_le_bytes(*c)))
                        .collect(),
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| i64::from(i32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| i64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported signed integer KeySlice width {width}"),
                };
                Ok(Self::Signed(out))
            }
            DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid unsigned integer KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<u64> = match width {
                    1 => keys.data.iter().map(|&b| u64::from(b)).collect(),
                    2 => keys
                        .data
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| u64::from(u16::from_le_bytes(*c)))
                        .collect(),
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| u64::from(u32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| u64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported unsigned integer KeySlice width {width}"),
                };
                Ok(Self::Unsigned(out))
            }
            DType::Primitive(PType::F32 | PType::F64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid float KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<f64> = match width {
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| f64::from(f32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| f64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported float KeySlice width {width}"),
                };
                Ok(Self::Float(out))
            }
            DType::Utf8(_) | DType::Binary(_) => {
                let mut out = Vec::with_capacity(keys.len);
                let mut pos = 0usize;
                for _ in 0..keys.len {
                    let Some(hdr) = keys.data.get(pos..pos + 4) else {
                        vortex_bail!("Truncated variable-width KeySlice length prefix at {pos}");
                    };
                    let item_len =
                        usize::try_from(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
                            .map_err(|e| vortex_err!("KeySlice item length overflow: {e}"))?;
                    pos += 4;
                    let end = pos
                        .checked_add(item_len)
                        .ok_or_else(|| vortex_err!("KeySlice item end overflow"))?;
                    let Some(slice) = keys.data.get(pos..end) else {
                        vortex_bail!(
                            "Truncated variable-width KeySlice payload {pos}..{end} (len={})",
                            keys.data.len()
                        );
                    };
                    out.push(slice);
                    pos = end;
                }
                vortex_ensure!(
                    pos == keys.data.len(),
                    "Trailing {} bytes in variable-width KeySlice",
                    keys.data.len() - pos
                );
                Ok(Self::Bytes(out))
            }
            other => vortex_bail!("Unsupported DType {other} in ParquetColumnChunk::probe_sorted"),
        }
    }
}

#[inline]
fn gallop_ord_fn<T: Ord, F: Fn(usize) -> T>(
    len: usize,
    val_at: F,
    keys: &[T],
    order: SortOrder,
) -> RowSet {
    if len == 0 || keys.is_empty() {
        return RowSet::empty();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = 0usize;
    for key in keys {
        if cursor >= len {
            break;
        }
        let lo = ZoneGallop::partition_point_from(cursor, len, |idx| {
            order.cmp_ord(&val_at(idx), key) == CmpOrdering::Less
        });
        cursor = lo;
        if lo < len && &val_at(lo) == key {
            let hi = ZoneGallop::partition_point_from(lo, len, |idx| &val_at(idx) == key);
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    RowSet::from_ranges(runs)
}

#[inline]
fn gallop_float_fn<F: Fn(usize) -> f64>(
    len: usize,
    val_at: F,
    keys: &[f64],
    order: SortOrder,
) -> RowSet {
    if len == 0 || keys.is_empty() {
        return RowSet::empty();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = 0usize;
    for &key in keys {
        if cursor >= len {
            break;
        }
        if key.is_nan() && !order.nan_eq {
            continue;
        }
        let lo = ZoneGallop::partition_point_from(cursor, len, |idx| {
            order.cmp_f64_order(val_at(idx), key) == CmpOrdering::Less
        });
        cursor = lo;
        if lo < len && order.float_eq(val_at(lo), key) {
            let hi =
                ZoneGallop::partition_point_from(lo, len, |idx| order.float_eq(val_at(idx), key));
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    RowSet::from_ranges(runs)
}

fn probe_plain_present_values(
    phys: PhysicalType,
    fixed_type_len: i32,
    _storage_dtype: &DType,
    val_bytes: &Bytes,
    present: usize,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    match (phys, keys) {
        (PhysicalType::INT32, ParsedProbeKeys::Signed(i_keys)) => {
            let need = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN INT32 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT32 page");
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 4;
                    i64::from(i32::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                    ]))
                },
                i_keys,
                order,
            ))
        }
        (PhysicalType::INT32, ParsedProbeKeys::Unsigned(u_keys)) => {
            let need = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN INT32 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT32 page");
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 4;
                    u64::from(u32::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                    ]))
                },
                u_keys,
                order,
            ))
        }
        (PhysicalType::INT64, ParsedProbeKeys::Signed(i_keys)) => {
            let need = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN INT64 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT64 page");
            if cfg!(target_endian = "little") {
                let bb = ByteBuffer::from(val_bytes.slice(..need));
                if bb.is_aligned(Alignment::of::<i64>()) {
                    let buf = Buffer::<i64>::from_byte_buffer(bb);
                    return Ok(CompressedProbe::probe_plain_ord(
                        buf.as_slice(),
                        SortedNullSpan::non_null(present),
                        i_keys,
                        false,
                        order,
                    ));
                }
            }
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 8;
                    i64::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                        raw[o + 4],
                        raw[o + 5],
                        raw[o + 6],
                        raw[o + 7],
                    ])
                },
                i_keys,
                order,
            ))
        }
        (PhysicalType::INT64, ParsedProbeKeys::Unsigned(u_keys)) => {
            let need = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN INT64 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT64 page");
            if cfg!(target_endian = "little") {
                let bb = ByteBuffer::from(val_bytes.slice(..need));
                if bb.is_aligned(Alignment::of::<u64>()) {
                    let buf = Buffer::<u64>::from_byte_buffer(bb);
                    return Ok(CompressedProbe::probe_plain_ord(
                        buf.as_slice(),
                        SortedNullSpan::non_null(present),
                        u_keys,
                        false,
                        order,
                    ));
                }
            }
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 8;
                    u64::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                        raw[o + 4],
                        raw[o + 5],
                        raw[o + 6],
                        raw[o + 7],
                    ])
                },
                u_keys,
                order,
            ))
        }
        (PhysicalType::FLOAT, ParsedProbeKeys::Float(f_keys)) => {
            let need = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN FLOAT byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN FLOAT page");
            let raw = &val_bytes[..need];
            Ok(gallop_float_fn(
                present,
                |idx| {
                    let o = idx * 4;
                    f64::from(f32::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                    ]))
                },
                f_keys,
                order,
            ))
        }
        (PhysicalType::DOUBLE, ParsedProbeKeys::Float(f_keys)) => {
            let need = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN DOUBLE byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN DOUBLE page");
            let raw = &val_bytes[..need];
            Ok(gallop_float_fn(
                present,
                |idx| {
                    let o = idx * 8;
                    f64::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                        raw[o + 4],
                        raw[o + 5],
                        raw[o + 6],
                        raw[o + 7],
                    ])
                },
                f_keys,
                order,
            ))
        }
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
            Ok(gallop_ord_fn(
                present,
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
            Ok(gallop_ord_fn(
                present,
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
) -> VortexResult<RowSet> {
    if present == 0 {
        return Ok(RowSet::empty());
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
        ) => Ok(gallop_ord_fn(
            present,
            |row| &raw_bytes[slices[index(row)].clone()],
            keys,
            order,
        )),
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Bytes(keys)) => {
            let vbv = array
                .as_opt::<VarBinView>()
                .ok_or_else(|| vortex_err!("Expected VarBinView dictionary array"))?;
            let views = vbv.views();
            Ok(gallop_ord_fn(
                present,
                |row| {
                    let v = &views[index(row)];
                    if v.is_inlined() {
                        v.as_inlined().value()
                    } else {
                        let view = v.as_view();
                        let off = view.offset as usize;
                        &vbv.buffer(view.buffer_index as usize).as_slice()
                            [off..off + view.size as usize]
                    }
                },
                keys,
                order,
            ))
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Signed(keys)) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected Primitive dictionary array"))?;
            match prim.ptype() {
                PType::I64 => {
                    let values = prim.as_slice::<i64>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| values[index(row)],
                        keys,
                        order,
                    ))
                }
                PType::I32 => {
                    let values = prim.as_slice::<i32>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| i64::from(values[index(row)]),
                        keys,
                        order,
                    ))
                }
                PType::I16 => {
                    let values = prim.as_slice::<i16>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| i64::from(values[index(row)]),
                        keys,
                        order,
                    ))
                }
                PType::I8 => {
                    let values = prim.as_slice::<i8>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| i64::from(values[index(row)]),
                        keys,
                        order,
                    ))
                }
                other => vortex_bail!("Unexpected integer dict ptype {other}"),
            }
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Unsigned(keys)) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected Primitive dictionary array"))?;
            match prim.ptype() {
                PType::U64 => {
                    let values = prim.as_slice::<u64>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| values[index(row)],
                        keys,
                        order,
                    ))
                }
                PType::U32 => {
                    let values = prim.as_slice::<u32>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| u64::from(values[index(row)]),
                        keys,
                        order,
                    ))
                }
                PType::U16 => {
                    let values = prim.as_slice::<u16>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| u64::from(values[index(row)]),
                        keys,
                        order,
                    ))
                }
                PType::U8 => {
                    let values = prim.as_slice::<u8>();
                    Ok(gallop_ord_fn(
                        present,
                        |row| u64::from(values[index(row)]),
                        keys,
                        order,
                    ))
                }
                other => vortex_bail!("Unexpected integer dict ptype {other}"),
            }
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Float(f_keys)) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected float Primitive dictionary array"))?;
            match prim.ptype() {
                PType::F64 => {
                    let s = prim.as_slice::<f64>();
                    Ok(gallop_float_fn(
                        present,
                        |idx| s[codes[idx] as usize],
                        f_keys,
                        order,
                    ))
                }
                PType::F32 => {
                    let s = prim.as_slice::<f32>();
                    Ok(gallop_float_fn(
                        present,
                        |idx| f64::from(s[codes[idx] as usize]),
                        f_keys,
                        order,
                    ))
                }
                other => vortex_bail!("Unexpected float dict ptype {other}"),
            }
        }
        _ => vortex_bail!(
            "Incompatible dictionary and probe key domain in probe_dict_present_values"
        ),
    }
}

fn probe_decoded_present_array(
    arr: &ArrayRef,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    let n = arr.len();
    if n == 0 {
        return Ok(RowSet::empty());
    }
    let non_null = SortedNullSpan::non_null(n);
    if let Some(prim) = arr.as_opt::<Primitive>() {
        return match (prim.ptype(), keys) {
            (PType::I64, ParsedProbeKeys::Signed(i_keys)) => Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<i64>(),
                non_null,
                i_keys,
                false,
                order,
            )),
            (PType::I32, ParsedProbeKeys::Signed(i_keys)) => {
                let s = prim.as_slice::<i32>();
                Ok(gallop_ord_fn(n, |i| i64::from(s[i]), i_keys, order))
            }
            (PType::I16, ParsedProbeKeys::Signed(i_keys)) => {
                let s = prim.as_slice::<i16>();
                Ok(gallop_ord_fn(n, |i| i64::from(s[i]), i_keys, order))
            }
            (PType::I8, ParsedProbeKeys::Signed(i_keys)) => {
                let s = prim.as_slice::<i8>();
                Ok(gallop_ord_fn(n, |i| i64::from(s[i]), i_keys, order))
            }
            (PType::U64, ParsedProbeKeys::Unsigned(u_keys)) => {
                Ok(CompressedProbe::probe_plain_ord(
                    prim.as_slice::<u64>(),
                    non_null,
                    u_keys,
                    false,
                    order,
                ))
            }
            (PType::U32, ParsedProbeKeys::Unsigned(u_keys)) => {
                let s = prim.as_slice::<u32>();
                Ok(gallop_ord_fn(n, |i| u64::from(s[i]), u_keys, order))
            }
            (PType::U16, ParsedProbeKeys::Unsigned(u_keys)) => {
                let s = prim.as_slice::<u16>();
                Ok(gallop_ord_fn(n, |i| u64::from(s[i]), u_keys, order))
            }
            (PType::U8, ParsedProbeKeys::Unsigned(u_keys)) => {
                let s = prim.as_slice::<u8>();
                Ok(gallop_ord_fn(n, |i| u64::from(s[i]), u_keys, order))
            }
            (PType::F64, ParsedProbeKeys::Float(f_keys)) => {
                let s = prim.as_slice::<f64>();
                Ok(gallop_float_fn(n, |i| s[i], f_keys, order))
            }
            (PType::F32, ParsedProbeKeys::Float(f_keys)) => {
                let s = prim.as_slice::<f32>();
                Ok(gallop_float_fn(n, |i| f64::from(s[i]), f_keys, order))
            }
            (pt, _) => vortex_bail!("Unexpected fallback Primitive ptype {pt} in probe_sorted"),
        };
    }

    if let (Some(vbv), ParsedProbeKeys::Bytes(b_keys)) = (arr.as_opt::<VarBinView>(), keys) {
        let views = vbv.views();
        let slice_at = |idx: usize| -> &[u8] {
            let v = &views[idx];
            if v.is_inlined() {
                v.as_inlined().value()
            } else {
                let view = v.as_view();
                let off = view.offset as usize;
                let len = view.size as usize;
                &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]
            }
        };
        return Ok(gallop_ord_fn(n, slice_at, b_keys, order));
    }

    vortex_bail!(
        "Unsupported decoded fallback array {:?} in ParquetColumnChunk::probe_sorted",
        arr.dtype()
    )
}

fn map_present_runs_to_page_runs(
    present_matched: RowSet,
    page_valid: &PageValidity,
    order: SortOrder,
) -> VortexResult<RowSet> {
    if present_matched.is_empty() {
        return Ok(RowSet::empty());
    }
    match page_valid {
        PageValidity::NonNullable(_) | PageValidity::AllValid(_) => Ok(present_matched),
        PageValidity::Nullable {
            valid,
            present_count,
        } => {
            let page_rows = valid.len();
            let null_count = page_rows.saturating_sub(*present_count);
            if null_count == 0 {
                return Ok(present_matched);
            }
            if matches!(order.nulls, NullsOrder::First) && valid.count_range(0, null_count) == 0 {
                return present_matched.shifted_forward(null_count as u64);
            }
            if matches!(order.nulls, NullsOrder::Last)
                && valid.count_range(*present_count, page_rows) == 0
            {
                return Ok(present_matched);
            }
            let mut phys_to_logical: Vec<u64> = Vec::with_capacity(*present_count);
            for (row_idx, is_v) in valid.iter().enumerate() {
                if is_v {
                    phys_to_logical.push(row_idx as u64);
                }
            }
            let mut indices: Vec<u64> = Vec::new();
            for r in present_matched.to_runs_vec() {
                let lo = usize::try_from(r.start).unwrap_or(usize::MAX);
                let hi = usize::try_from(r.end)
                    .unwrap_or(usize::MAX)
                    .min(phys_to_logical.len());
                if lo < hi {
                    indices.extend_from_slice(&phys_to_logical[lo..hi]);
                }
            }
            RowSet::from_indices(indices)
        }
    }
}

fn append_clipped_page_runs(
    page_matched: &RowSet,
    page_rg_start: u64,
    window_range: &Range<u64>,
    out_window_runs: &mut Vec<Range<u64>>,
) {
    if page_matched.is_empty() {
        return;
    }
    for local in page_matched.to_runs_vec() {
        let rg_lo = page_rg_start.saturating_add(local.start);
        let rg_hi = page_rg_start.saturating_add(local.end);
        let clip_lo = rg_lo.max(window_range.start);
        let clip_hi = rg_hi.min(window_range.end);
        if clip_lo < clip_hi {
            out_window_runs.push((clip_lo - window_range.start)..(clip_hi - window_range.start));
        }
    }
}
