//! Pure-Rust FSST symbol table importer/decompressor and DuckDB string/blob decoders
//! (`Constant`, `Uncompressed` + overflow block chains, `Dictionary`, `DictFsst`, `Fsst`).

use std::ops::Range;
use std::sync::OnceLock;

use vortex_array::arrays::{ChunkedArray, DictArray, PrimitiveArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use super::BlockPayloadMap;
use super::bitpack::{DuckDbFastPFor, read_u32_le_infallible, read_u64_le_infallible};
use super::primitive::PrimitiveDecoder;
use super::validity::{DecodedValidity, shift_row_set_left};
use crate::catalog::{DuckDbColumnDef, DuckDbSegmentDesc};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbType};

mod dict_fsst;
mod fsst;

use self::dict_fsst::{
    DictFsstHeader, ParsedDictFsstDict, apply_validity_to_zero_code, new_vbv_builder,
    overflow_missing_block, read_overflow_string, unpack_selected_u32_codes,
};
pub use self::fsst::{FsstImport, FsstSymbolTable};

/// Per-segment cache of decoded `Dictionary`/`DictFsst` value arrays (`seg_idx -> ArrayRef`).
///
/// Stored on [`DuckDbColumnLeaf`](crate::plan::DuckDbColumnLeaf) so splits reading the same
/// row-group segment reuse one decoded, UTF-8-validated dictionary array and expose a stable
/// `values.addr()` to downstream caches.
pub struct SegmentDictCache {
    slots: Box<[OnceLock<ArrayRef>]>,
}

impl SegmentDictCache {
    /// Creates a cache sized for `num_segments` data segments.
    #[must_use]
    pub fn new(num_segments: usize) -> Self {
        let slots = std::iter::repeat_with(OnceLock::new)
            .take(num_segments)
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { slots }
    }

    /// Creates an empty (no-op) cache for columns without dictionary-encoded string segments.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            slots: Box::new([]),
        }
    }

    /// Dictionary values that are already decoded, one slot per data segment.
    #[must_use]
    pub fn from_values(values: Vec<Option<ArrayRef>>) -> Self {
        let slots = values
            .into_iter()
            .map(|v| v.map_or_else(OnceLock::new, OnceLock::from))
            .collect();
        Self { slots }
    }

    /// Returns the cached dictionary values array for `seg_idx`, or initializes and caches it.
    pub fn get_or_try_init(
        &self,
        seg_idx: usize,
        init: impl FnOnce() -> VortexResult<ArrayRef>,
    ) -> VortexResult<ArrayRef> {
        let Some(slot) = self.slots.get(seg_idx) else {
            return init();
        };
        if let Some(cached) = slot.get() {
            return Ok(cached.clone());
        }
        let decoded = init()?;
        Ok(slot.get_or_init(|| decoded).clone())
    }
}

#[inline]
fn get_or_decode_dict_values(
    dict_cache: Option<&SegmentDictCache>,
    seg_idx: usize,
    init: impl FnOnce() -> VortexResult<ArrayRef>,
) -> VortexResult<ArrayRef> {
    match dict_cache {
        Some(cache) => cache.get_or_try_init(seg_idx, init),
        None => init(),
    }
}

/// An `Uncompressed` string segment: end offsets, then bytes that grow down from `dict_end`.
struct UncompressedStrings<'a> {
    bytes: &'a [u8],
    offsets_end: usize,
    dict_end: usize,
}

impl<'a> UncompressedStrings<'a> {
    fn parse(bytes: &'a [u8], seg_count: usize) -> VortexResult<Self> {
        vortex_ensure!(bytes.len() >= 8, "Truncated Uncompressed string header");
        let dict_end = read_u32_le_infallible(bytes, 4) as usize;
        let offsets_end = 8usize
            .checked_add(seg_count * 4)
            .ok_or_else(|| vortex_err!("Uncompressed string offset table overflow"))?;
        vortex_ensure!(
            offsets_end <= dict_end && dict_end <= bytes.len(),
            "Uncompressed string layout out of bounds (offsets_end={offsets_end}, dict_end={dict_end}, len={})",
            bytes.len()
        );
        Ok(Self {
            bytes,
            offsets_end,
            dict_end,
        })
    }

    /// The bytes of row `idx`, and whether they say where the string is instead of holding it.
    #[inline]
    fn entry(&self, idx: usize) -> VortexResult<(&'a [u8], bool)> {
        let offset = |idx: usize| {
            i32::from_ne_bytes(read_u32_le_infallible(self.bytes, 8 + idx * 4).to_ne_bytes())
        };
        let raw_cur = offset(idx);
        let raw_prev = if idx > 0 { offset(idx - 1) } else { 0 };
        vortex_ensure!(
            raw_cur != i32::MIN && raw_prev != i32::MIN,
            "Corrupt INT32_MIN string offset"
        );
        let (cur, prev) = (
            raw_cur.unsigned_abs() as usize,
            raw_prev.unsigned_abs() as usize,
        );
        vortex_ensure!(
            cur >= prev && self.dict_end >= self.offsets_end + cur,
            "Corrupt Uncompressed string offset at row {idx}"
        );
        let start = self.dict_end - cur;
        Ok((
            &self.bytes[start..start + cur - prev],
            raw_cur < 0 && cur > prev,
        ))
    }
}

/// Where a long string starts, outside its segment.
#[derive(Clone, Copy, Debug)]
pub struct OverflowStart {
    /// Row of the segment.
    pub row: u64,
    pub block: i64,
    pub offset: i32,
}

impl OverflowStart {
    fn parse(marker: &[u8], row: u64) -> VortexResult<Self> {
        vortex_ensure!(
            marker.len() == 12,
            "Corrupt overflow string marker length {} (expected 12)",
            marker.len()
        );
        Ok(Self {
            row,
            block: i64::from_ne_bytes(read_u64_le_infallible(marker, 0).to_ne_bytes()),
            offset: i32::from_ne_bytes(read_u32_le_infallible(marker, 8).to_ne_bytes()),
        })
    }

    /// Every long string of a segment, in row order. Needs only the segment's own block.
    pub fn of_segment(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
    ) -> VortexResult<Vec<Self>> {
        let count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("String segment tuple_count overflow"))?;
        let strings = UncompressedStrings::parse(blocks.segment_slice(seg)?, count)?;
        let mut starts = Vec::new();
        for row in 0..count {
            if let (marker, true) = strings.entry(row)? {
                starts.push(Self::parse(marker, row as u64)?);
            }
        }
        Ok(starts)
    }

    /// The first block of this string that is not among `blocks`.
    pub fn missing_block(&self, blocks: &BlockPayloadMap) -> VortexResult<Option<i64>> {
        overflow_missing_block(blocks, self.block, self.offset)
    }
}

/// Layout of a `Dictionary` segment.
struct DictionaryHeader {
    dict: Range<usize>,
    index: Range<usize>,
    /// Entries, the null entry included.
    count: usize,
    width: u8,
}

impl DictionaryHeader {
    fn parse(seg_bytes: &[u8]) -> VortexResult<Self> {
        vortex_ensure!(seg_bytes.len() >= 20, "Truncated Dictionary segment header");

        let dict_size = read_u32_le_infallible(seg_bytes, 0) as usize;
        let dict_end = read_u32_le_infallible(seg_bytes, 4) as usize;
        let index_buf_off = read_u32_le_infallible(seg_bytes, 8) as usize;
        let index_buf_cnt = read_u32_le_infallible(seg_bytes, 12) as usize;
        let bp_width_u32 = read_u32_le_infallible(seg_bytes, 16);
        vortex_ensure!(
            index_buf_cnt >= 1 && bp_width_u32 <= 32,
            "Invalid Dictionary header counts"
        );
        #[expect(clippy::cast_possible_truncation)]
        let bp_width = bp_width_u32 as u8;
        let index_buf_end = index_buf_off
            .checked_add(index_buf_cnt * 4)
            .ok_or_else(|| vortex_err!("Dictionary index_buffer_end overflow"))?;
        vortex_ensure!(
            index_buf_off >= 20
                && dict_size <= dict_end
                && dict_end <= seg_bytes.len()
                && dict_end - dict_size >= index_buf_end,
            "Dictionary segment layout out of bounds"
        );
        Ok(Self {
            dict: dict_end - dict_size..dict_end,
            index: index_buf_off..index_buf_end,
            count: index_buf_cnt,
            width: bp_width,
        })
    }
}

/// Decoder for DuckDB `VARCHAR`, `BLOB`, `UUID`, and `UHUGEINT` columns.
pub struct StringDecoder;

impl StringDecoder {
    /// Decodes a variable-width or 16-byte binary column across `data_segs` over `rows`.
    pub fn decode_varbin_column(
        col: &DuckDbColumnDef,
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        validity: &DecodedValidity,
    ) -> VortexResult<ArrayRef> {
        Self::decode_varbin_column_cached(col, data_segs, blocks, rows, validity, None)
    }

    /// Decodes a variable-width or 16-byte binary column across `data_segs` over `rows`,
    /// reusing decoded `Dictionary`/`DictFsst` value arrays from `dict_cache` when provided.
    pub(crate) fn decode_varbin_column_cached(
        col: &DuckDbColumnDef,
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        validity: &DecodedValidity,
        dict_cache: Option<&SegmentDictCache>,
    ) -> VortexResult<ArrayRef> {
        if matches!(col.duckdb_type, DuckDbType::Uuid | DuckDbType::UHugeInt) {
            return Self::decode_fixed_16_binary(col, data_segs, blocks, rows, validity);
        }

        let sel_len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("Selected string row count overflow"))?;
        if sel_len == 0 {
            let mut builder = new_vbv_builder(col.vortex_dtype.clone(), 0);
            return Ok(builder.finish());
        }

        // Validity is indexed by selected position, while local rows are
        // segment-relative source offsets. Keep each segment's code space
        // independent so repeated strings are decoded only once.
        let mut chunks = Vec::new();
        let mut offset = 0;
        for (seg_idx, seg) in data_segs.iter().enumerate() {
            let end = seg.row_start.saturating_add(seg.tuple_count);
            let span = seg.row_start..end;
            if !rows.overlaps_range(span.clone()) {
                continue;
            }
            let overlap = rows.intersect(&RowSet::from_range(span));
            let local = shift_row_set_left(&overlap, seg.row_start);
            let len = usize::try_from(local.len())
                .map_err(|_| vortex_err!("segment selection overflow"))?;
            vortex_ensure!(len <= sel_len - offset, "overlapping string segments");
            let valid = match validity {
                DecodedValidity::Bitmap(bits) => {
                    DecodedValidity::Bitmap(bits.slice(offset..offset + len))
                }
                other => other.clone(),
            };
            let array = match seg.compression {
                DuckDbCompression::Dictionary => Self::decode_dictionary_as_dict_array(
                    col, seg_idx, seg, blocks, &local, &valid, dict_cache,
                )?,
                DuckDbCompression::DictFsst => Self::decode_dict_fsst(
                    col, seg_idx, seg, blocks, &local, &valid, len, dict_cache,
                )?,
                _ => {
                    let mut builder = new_vbv_builder(col.vortex_dtype.clone(), len);
                    Self::append_string_segment(
                        seg,
                        blocks,
                        &local,
                        &valid,
                        len,
                        col.vortex_dtype.is_utf8(),
                        &mut builder,
                    )?;
                    builder.finish()
                }
            };
            chunks.push(array);
            offset += len;
        }
        vortex_ensure!(offset == sel_len, "missing selected string rows");
        if chunks.len() == 1 {
            return Ok(chunks.remove(0));
        }
        Ok(ChunkedArray::try_new(chunks, col.vortex_dtype.clone())?.into_array())
    }

    fn decode_fixed_16_binary(
        col: &DuckDbColumnDef,
        data_segs: &[DuckDbSegmentDesc],
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        validity: &DecodedValidity,
    ) -> VortexResult<ArrayRef> {
        let raw_u128s = PrimitiveDecoder::collect_u128(data_segs, blocks, rows)?;
        let mut builder = new_vbv_builder(col.vortex_dtype.clone(), raw_u128s.len());
        let is_uuid = col.duckdb_type == DuckDbType::Uuid;

        for (i, raw_u128) in raw_u128s.into_iter().enumerate() {
            if !validity.is_valid(i) {
                builder.append_null();
            } else if is_uuid {
                // DuckDB flips the sign bit (`1 << 127`) of `hugeint_t` for ordered UUID storage,
                // and standard RFC-4122 16-byte UUID bytes are big-endian!
                let unflipped = raw_u128 ^ (1u128 << 127);
                builder.append_value(unflipped.to_be_bytes());
            } else {
                builder.append_value(raw_u128.to_le_bytes());
            }
        }
        Ok(builder.finish())
    }

    /// Segment-local selections. Entry zero is DuckDB's null placeholder.
    pub fn segment_codes(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        rows: &RowSet,
        validity: &DecodedValidity,
    ) -> VortexResult<PrimitiveArray> {
        let bytes = blocks.segment_slice(seg)?;
        let count = usize::try_from(seg.tuple_count)?;
        let (data, width, len) = match seg.compression {
            DuckDbCompression::Dictionary => {
                let h = DictionaryHeader::parse(bytes)?;
                (&bytes[20..h.index.start], h.width, h.count)
            }
            DuckDbCompression::DictFsst => {
                let h = DictFsstHeader::parse(bytes, count)?;
                vortex_ensure!(h.mode != 2, "literal DictFsst segment");
                (h.indices_bytes, h.indices_width, h.dict_count)
            }
            _ => vortex_bail!("expected dictionary segment"),
        };
        Self::indices(data, count, width, len, rows, validity)
    }

    fn indices(
        data: &[u8],
        count: usize,
        width: u8,
        len: usize,
        rows: &RowSet,
        validity: &DecodedValidity,
    ) -> VortexResult<PrimitiveArray> {
        let mut codes =
            unpack_selected_u32_codes(data, count, width, rows, usize::try_from(rows.len())?)?;
        vortex_ensure!(
            codes.iter().all(|&c| (c as usize) < len),
            "invalid DuckDB dictionary index"
        );
        apply_validity_to_zero_code(&mut codes, validity);
        Ok(PrimitiveArray::new(
            Buffer::from(codes),
            Validity::NonNullable,
        ))
    }

    /// The decoded dictionary of a `Dictionary` or `DictFsst` segment, `None` if it has none.
    pub fn segment_values(
        col: &DuckDbColumnDef,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
    ) -> VortexResult<Option<ArrayRef>> {
        if !matches!(col.duckdb_type, DuckDbType::Varchar | DuckDbType::Blob) {
            return Ok(None);
        }
        match seg.compression {
            DuckDbCompression::Dictionary => {
                let seg_bytes = blocks.segment_slice(seg)?;
                let header = DictionaryHeader::parse(seg_bytes)?;
                Self::decode_dictionary_values(col, seg_bytes, &header).map(Some)
            }
            DuckDbCompression::DictFsst => {
                let seg_count = usize::try_from(seg.tuple_count)
                    .map_err(|_| vortex_err!("DictFsst tuple_count overflow"))?;
                let header = DictFsstHeader::parse(blocks.segment_slice(seg)?, seg_count)?;
                if header.mode == 2 {
                    return Ok(None);
                }
                let dict = header.parse_dictionary()?;
                Self::decode_dict_fsst_values(col, &header, &dict).map(Some)
            }
            _ => Ok(None),
        }
    }

    fn decode_dictionary_as_dict_array(
        col: &DuckDbColumnDef,
        seg_idx: usize,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        dict_cache: Option<&SegmentDictCache>,
    ) -> VortexResult<ArrayRef> {
        let seg_bytes = blocks.segment_slice(seg)?;
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("Dictionary tuple_count overflow"))?;
        let header = DictionaryHeader::parse(seg_bytes)?;
        let values_arr = get_or_decode_dict_values(dict_cache, seg_idx, || {
            Self::decode_dictionary_values(col, seg_bytes, &header)
        })?;

        let codes_arr = Self::indices(
            &seg_bytes[20..header.index.start],
            seg_count,
            header.width,
            header.count,
            local_rows,
            validity,
        )?
        .into_array();
        Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
    }

    fn decode_dictionary_values(
        col: &DuckDbColumnDef,
        seg_bytes: &[u8],
        header: &DictionaryHeader,
    ) -> VortexResult<ArrayRef> {
        let dict_bytes = &seg_bytes[header.dict.clone()];
        let index_slice = &seg_bytes[header.index.clone()];
        let (dict_size, index_buf_cnt) = (dict_bytes.len(), header.count);
        let check_utf8 = col.vortex_dtype.is_utf8();
        let val_dtype = if col.nullable {
            col.vortex_dtype.as_nullable()
        } else {
            col.vortex_dtype.as_nonnullable()
        };
        let mut val_builder = new_vbv_builder(val_dtype, index_buf_cnt);
        if col.nullable {
            val_builder.append_null();
        } else {
            val_builder.append_value(b"");
        }
        let mut prev_off = 0usize;
        for k in 1..index_buf_cnt {
            let cur_off = read_u32_le_infallible(index_slice, k * 4) as usize;
            vortex_ensure!(
                cur_off >= prev_off && cur_off <= dict_size,
                "Corrupt Dictionary offset table at {k}: {cur_off} vs prev {prev_off}"
            );
            let len = cur_off - prev_off;
            let str_slice = if cur_off == 0 {
                &[][..]
            } else {
                &dict_bytes[dict_size - cur_off..dict_size - cur_off + len]
            };
            if check_utf8 && std::str::from_utf8(str_slice).is_err() {
                vortex_bail!("Invalid UTF-8 in DuckDB Dictionary entry {k}");
            }
            val_builder.append_value(str_slice);
            prev_off = cur_off;
        }
        Ok(val_builder.finish())
    }

    #[expect(clippy::too_many_arguments)]
    fn decode_dict_fsst(
        col: &DuckDbColumnDef,
        seg_idx: usize,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        sel_len: usize,
        dict_cache: Option<&SegmentDictCache>,
    ) -> VortexResult<ArrayRef> {
        let seg_bytes = blocks.segment_slice(seg)?;
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("DictFsst tuple_count overflow"))?;
        let header = DictFsstHeader::parse(seg_bytes, seg_count)?;
        if header.mode == 2 {
            // `FSST_ONLY` has 1 unique string per row (no dictionary sharing) -> flat VarBinView!
            let dict = header.parse_dictionary()?;
            let mut builder = new_vbv_builder(col.vortex_dtype.clone(), sel_len);
            Self::append_fsst_only(
                &header,
                &dict,
                local_rows,
                validity,
                col.vortex_dtype.is_utf8(),
                &mut builder,
            )?;
            return Ok(builder.finish());
        }

        let values_arr = get_or_decode_dict_values(dict_cache, seg_idx, || {
            let dict = header.parse_dictionary()?;
            Self::decode_dict_fsst_values(col, &header, &dict)
        })?;

        let codes_arr = Self::indices(
            header.indices_bytes,
            seg_count,
            header.indices_width,
            header.dict_count,
            local_rows,
            validity,
        )?
        .into_array();
        Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
    }

    fn decode_dict_fsst_values(
        col: &DuckDbColumnDef,
        header: &DictFsstHeader<'_>,
        dict: &ParsedDictFsstDict,
    ) -> VortexResult<ArrayRef> {
        let check_utf8 = col.vortex_dtype.is_utf8();
        let val_dtype = if col.nullable {
            col.vortex_dtype.as_nullable()
        } else {
            col.vortex_dtype.as_nonnullable()
        };
        let mut val_builder = new_vbv_builder(val_dtype, header.dict_count);
        if col.nullable {
            val_builder.append_null();
        } else {
            val_builder.append_value(b"");
        }

        let mut scratch = Vec::new();
        let mut dict_off = 0usize;
        if header.dict_count > 0 {
            dict_off += dict.string_lengths[0] as usize;
        }
        for k in 1..header.dict_count {
            let slen = dict.string_lengths[k] as usize;
            vortex_ensure!(
                dict_off + slen <= header.dict_bytes.len(),
                "DictFsst dictionary string {k} exceeds dict_size"
            );
            let raw = &header.dict_bytes[dict_off..dict_off + slen];
            dict_off += slen;
            let bytes_ref: &[u8] = if let Some(ref sym) = dict.fsst {
                if slen == 0 {
                    &[]
                } else {
                    sym.decompress(raw, &mut scratch)?;
                    &scratch
                }
            } else {
                raw
            };
            if check_utf8 && std::str::from_utf8(bytes_ref).is_err() {
                vortex_bail!("Invalid UTF-8 in DuckDB DictFsst entry {k}");
            }
            val_builder.append_value(bytes_ref);
        }
        Ok(val_builder.finish())
    }

    fn append_string_segment(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        sel_len: usize,
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("String segment tuple_count overflow"))?;
        match seg.compression {
            DuckDbCompression::Empty | DuckDbCompression::Constant => {
                let const_bytes: &[u8] = match &seg.stats.min_val {
                    Some(DuckDbStatValue::Bytes(b)) => b.as_slice(),
                    _ => &[],
                };
                if !seg.stats.has_null && check_utf8 && std::str::from_utf8(const_bytes).is_err() {
                    vortex_bail!("Invalid UTF-8 in Constant string segment");
                }
                if !seg.stats.has_no_null {
                    builder.append_nulls(sel_len);
                } else {
                    match validity {
                        DecodedValidity::NonNullable | DecodedValidity::AllValid => {
                            builder.append_n_values(const_bytes, sel_len);
                        }
                        DecodedValidity::AllInvalid => {
                            builder.append_nulls(sel_len);
                        }
                        DecodedValidity::Bitmap(bits) => {
                            for i in 0..sel_len {
                                if bits.value(i) {
                                    builder.append_value(const_bytes);
                                } else {
                                    builder.append_null();
                                }
                            }
                        }
                    }
                }
                Ok(())
            }
            DuckDbCompression::Uncompressed => Self::append_uncompressed_strings(
                seg, blocks, seg_count, local_rows, validity, check_utf8, builder,
            ),
            DuckDbCompression::Fsst => Self::append_legacy_fsst_strings(
                seg, blocks, seg_count, local_rows, validity, check_utf8, builder,
            ),
            other => vortex_bail!("Unsupported VARCHAR/BLOB compression {other:?}"),
        }
    }

    fn append_uncompressed_strings(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        seg_count: usize,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        let strings = UncompressedStrings::parse(blocks.segment_slice(seg)?, seg_count)?;
        let mut overflow_scratch = Vec::new();
        let mut v_cursor = 0usize;

        for r in local_rows.to_runs_vec() {
            #[expect(clippy::cast_possible_truncation)]
            for idx in (r.start as usize)..(r.end as usize) {
                let is_v = validity.is_valid(v_cursor);
                v_cursor += 1;
                if !is_v {
                    builder.append_null();
                    continue;
                }
                let (entry_bytes, is_marker) = strings.entry(idx)?;
                if is_marker {
                    vortex_ensure!(
                        !seg.overflow_blocks.is_empty(),
                        "Overflow string at row {idx} of a segment that lists no overflow blocks"
                    );
                    let start = OverflowStart::parse(entry_bytes, idx as u64)?;
                    read_overflow_string(blocks, start.block, start.offset, &mut overflow_scratch)?;
                    if check_utf8 && std::str::from_utf8(&overflow_scratch).is_err() {
                        vortex_bail!("Invalid UTF-8 in overflow string");
                    }
                    builder.append_value(&overflow_scratch);
                } else {
                    if check_utf8 && std::str::from_utf8(entry_bytes).is_err() {
                        vortex_bail!("Invalid UTF-8 in Uncompressed string");
                    }
                    builder.append_value(entry_bytes);
                }
            }
        }
        Ok(())
    }

    fn append_fsst_only(
        header: &DictFsstHeader<'_>,
        dict: &ParsedDictFsstDict,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        // Build cumulative forward byte offsets over `dict.string_lengths[..dict_count]`.
        let mut dict_offsets = Vec::with_capacity(header.dict_count + 1);
        let mut acc = 0usize;
        dict_offsets.push(0);
        for &slen in &dict.string_lengths[..header.dict_count] {
            acc = acc
                .checked_add(slen as usize)
                .ok_or_else(|| vortex_err!("DictFsst cumulative length overflow"))?;
            dict_offsets.push(acc);
        }
        vortex_ensure!(
            acc <= header.dict_bytes.len(),
            "DictFsst cumulative lengths exceed dict_size"
        );

        let mut scratch = Vec::new();
        let mut v_cursor = 0usize;
        for r in local_rows.to_runs_vec() {
            for row in r {
                let is_v = validity.is_valid(v_cursor);
                v_cursor += 1;
                if !is_v {
                    builder.append_null();
                    continue;
                }
                let k = usize::try_from(row + 1).map_err(|_| vortex_err!("FSST row overflow"))?;
                vortex_ensure!(k < header.dict_count, "DictFsst index {k} out of range");
                let s_off = dict_offsets[k];
                let e_off = dict_offsets[k + 1];
                let raw = &header.dict_bytes[s_off..e_off];
                let decoded: &[u8] = if let Some(ref sym) = dict.fsst {
                    if raw.is_empty() {
                        &[]
                    } else {
                        sym.decompress(raw, &mut scratch)?;
                        &scratch
                    }
                } else {
                    raw
                };
                if check_utf8 && std::str::from_utf8(decoded).is_err() {
                    vortex_bail!("Invalid UTF-8 in DictFsst string");
                }
                builder.append_value(decoded);
            }
        }
        Ok(())
    }

    fn append_legacy_fsst_strings(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        seg_count: usize,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        let seg_bytes = blocks.segment_slice(seg)?;
        vortex_ensure!(seg_bytes.len() >= 16, "Truncated legacy FSST header");
        let _dict_size = read_u32_le_infallible(seg_bytes, 0) as usize;
        let dict_end = read_u32_le_infallible(seg_bytes, 4) as usize;
        let bp_width_u32 = read_u32_le_infallible(seg_bytes, 8);
        let sym_off = read_u32_le_infallible(seg_bytes, 12) as usize;
        vortex_ensure!(
            bp_width_u32 <= 32 && sym_off <= dict_end && dict_end <= seg_bytes.len(),
            "Invalid legacy FSST segment layout"
        );
        #[expect(clippy::cast_possible_truncation)]
        let bp_width = bp_width_u32 as u8;
        let lengths_bytes = DuckDbFastPFor::required_size(seg_count, bp_width)?;
        vortex_ensure!(
            16 + lengths_bytes == sym_off,
            "Legacy FSST symbol_table_offset mismatch"
        );

        let mut lengths = vec![0u32; DuckDbFastPFor::round_up_group(seg_count)];
        DuckDbFastPFor::unpack_u32(&seg_bytes[16..sym_off], seg_count, bp_width, &mut lengths)?;

        let (fsst_opt, dict_slice) = match FsstSymbolTable::import(&seg_bytes[sym_off..dict_end])? {
            FsstImport::Loaded { table, consumed } => {
                (Some(table), &seg_bytes[sym_off + consumed..dict_end])
            }
            FsstImport::VersionMismatch => (None, &seg_bytes[sym_off..dict_end]),
        };

        let mut end_offsets = Vec::with_capacity(seg_count);
        let mut cum = 0usize;
        for &l in &lengths[..seg_count] {
            cum = cum
                .checked_add(l as usize)
                .ok_or_else(|| vortex_err!("FSST cumulative offset overflow"))?;
            vortex_ensure!(cum <= dict_slice.len(), "FSST string length exceeds dict");
            end_offsets.push(cum);
        }

        let mut scratch = Vec::new();
        let mut v_cursor = 0usize;
        for r in local_rows.to_runs_vec() {
            #[expect(clippy::cast_possible_truncation)]
            for idx in (r.start as usize)..(r.end as usize) {
                let is_v = validity.is_valid(v_cursor);
                v_cursor += 1;
                if !is_v {
                    builder.append_null();
                    continue;
                }
                let cur = end_offsets[idx];
                let prev = if idx > 0 { end_offsets[idx - 1] } else { 0 };
                let clen = cur - prev;
                if clen == 0 {
                    builder.append_value(b"");
                    continue;
                }
                let sym = fsst_opt
                    .as_ref()
                    .ok_or_else(|| vortex_err!("Non-empty FSST string without symbol table"))?;
                let comp = &dict_slice[dict_slice.len() - cur..dict_slice.len() - cur + clen];
                sym.decompress(comp, &mut scratch)?;
                if check_utf8 && std::str::from_utf8(&scratch).is_err() {
                    vortex_bail!("Invalid UTF-8 in legacy FSST string");
                }
                builder.append_value(&scratch);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
