//! Pure-Rust FSST symbol table importer/decompressor and DuckDB string/blob decoders
//! (`Constant`, `Uncompressed` + overflow block chains, `Dictionary`, `DictFsst`, `Fsst`).

use vortex_array::arrays::{ChunkedArray, DictArray, PrimitiveArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use super::BlockPayloadMap;
use super::bitpack::{DuckDbFastPFor, read_u32_le_infallible, read_u64_le_infallible};
use super::primitive::{PrimitiveDecoder, overlapping_segments};
use super::validity::DecodedValidity;
use crate::catalog::{DuckDbColumnDef, DuckDbSegmentDesc};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbType};

mod dict_fsst;
mod fsst;

use self::dict_fsst::{
    ParsedDictFsst, apply_validity_to_zero_code, new_vbv_builder, read_overflow_string,
    unpack_selected_u32_codes, validity_to_bool_vec,
};
pub use self::fsst::{FsstImport, FsstSymbolTable};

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
        if matches!(col.duckdb_type, DuckDbType::Uuid | DuckDbType::UHugeInt) {
            return Self::decode_fixed_16_binary(col, data_segs, blocks, rows, validity);
        }

        let sel_len = usize::try_from(rows.len())
            .map_err(|_| vortex_err!("Selected string row count overflow"))?;
        if sel_len == 0 {
            let mut builder = new_vbv_builder(col.vortex_dtype.clone(), 0);
            return Ok(builder.finish());
        }

        let overlaps = overlapping_segments(data_segs, rows);

        // Validity is indexed by selected position, while local rows are
        // segment-relative source offsets. Keep each segment's code space
        // independent so repeated strings are decoded only once.
        let mut chunks = Vec::with_capacity(overlaps.len());
        let mut offset = 0;
        for (seg, local) in overlaps {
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
                DuckDbCompression::Dictionary => {
                    Self::decode_dictionary_as_dict_array(col, seg, blocks, &local, &valid, len)?
                }
                DuckDbCompression::DictFsst => {
                    Self::decode_dict_fsst(col, seg, blocks, &local, &valid, len)?
                }
                _ => {
                    let mut builder = new_vbv_builder(col.vortex_dtype.clone(), len);
                    Self::append_string_segment(
                        seg,
                        blocks,
                        &local,
                        &validity_to_bool_vec(&valid, len),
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

    fn decode_dictionary_as_dict_array(
        col: &DuckDbColumnDef,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        sel_len: usize,
    ) -> VortexResult<ArrayRef> {
        let seg_bytes = blocks.segment_slice(seg)?;
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("Dictionary tuple_count overflow"))?;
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

        let dict_start = dict_end - dict_size;
        let dict_bytes = &seg_bytes[dict_start..dict_end];
        let index_slice = &seg_bytes[index_buf_off..index_buf_end];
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
        let values_arr = val_builder.finish();

        let mut codes = unpack_selected_u32_codes(
            &seg_bytes[20..index_buf_off],
            seg_count,
            bp_width,
            local_rows,
            sel_len,
        )?;
        for &c in &codes {
            vortex_ensure!(
                (c as usize) < index_buf_cnt,
                "Dictionary selection index {c} >= {index_buf_cnt}"
            );
        }
        if col.nullable {
            apply_validity_to_zero_code(&mut codes, validity);
        }
        let codes_arr =
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array();
        Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
    }

    fn decode_dict_fsst(
        col: &DuckDbColumnDef,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        sel_len: usize,
    ) -> VortexResult<ArrayRef> {
        let seg_bytes = blocks.segment_slice(seg)?;
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("DictFsst tuple_count overflow"))?;
        let parsed = ParsedDictFsst::parse(seg_bytes, seg_count)?;
        if parsed.mode == 2 {
            // `FSST_ONLY` has 1 unique string per row (no dictionary sharing) -> flat VarBinView!
            let mut builder = new_vbv_builder(col.vortex_dtype.clone(), sel_len);
            Self::append_fsst_only(
                &parsed,
                local_rows,
                &validity_to_bool_vec(validity, sel_len),
                col.vortex_dtype.is_utf8(),
                &mut builder,
            )?;
            return Ok(builder.finish());
        }

        let check_utf8 = col.vortex_dtype.is_utf8();
        let val_dtype = if col.nullable {
            col.vortex_dtype.as_nullable()
        } else {
            col.vortex_dtype.as_nonnullable()
        };
        let mut val_builder = new_vbv_builder(val_dtype, parsed.dict_count);
        if col.nullable {
            val_builder.append_null();
        } else {
            val_builder.append_value(b"");
        }

        let mut scratch = Vec::new();
        let mut dict_off = 0usize;
        if parsed.dict_count > 0 {
            dict_off += parsed.string_lengths[0] as usize;
        }
        for k in 1..parsed.dict_count {
            let slen = parsed.string_lengths[k] as usize;
            vortex_ensure!(
                dict_off + slen <= parsed.dict_bytes.len(),
                "DictFsst dictionary string {k} exceeds dict_size"
            );
            let raw = &parsed.dict_bytes[dict_off..dict_off + slen];
            dict_off += slen;
            let bytes_ref: &[u8] = if let Some(ref sym) = parsed.fsst {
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
        let values_arr = val_builder.finish();

        let mut codes = unpack_selected_u32_codes(
            parsed.indices_bytes,
            seg_count,
            parsed.indices_width,
            local_rows,
            sel_len,
        )?;
        for &c in &codes {
            vortex_ensure!(
                (c as usize) < parsed.dict_count,
                "DictFsst code {c} >= {}",
                parsed.dict_count
            );
        }
        if col.nullable {
            apply_validity_to_zero_code(&mut codes, validity);
        }
        let codes_arr =
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array();
        Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
    }

    fn append_string_segment(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        seg_valid: &[bool],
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
                for &is_v in seg_valid {
                    if is_v && seg.stats.has_no_null {
                        builder.append_value(const_bytes);
                    } else {
                        builder.append_null();
                    }
                }
                Ok(())
            }
            DuckDbCompression::Uncompressed => Self::append_uncompressed_strings(
                seg, blocks, seg_count, local_rows, seg_valid, check_utf8, builder,
            ),
            DuckDbCompression::Fsst => Self::append_legacy_fsst_strings(
                seg, blocks, seg_count, local_rows, seg_valid, check_utf8, builder,
            ),
            other => vortex_bail!("Unsupported VARCHAR/BLOB compression {other:?}"),
        }
    }

    fn append_uncompressed_strings(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        seg_count: usize,
        local_rows: &RowSet,
        seg_valid: &[bool],
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        let seg_bytes = blocks.segment_slice(seg)?;
        vortex_ensure!(seg_bytes.len() >= 8, "Truncated Uncompressed string header");
        let _dict_size = read_u32_le_infallible(seg_bytes, 0) as usize;
        let dict_end = read_u32_le_infallible(seg_bytes, 4) as usize;
        let offsets_end = 8usize
            .checked_add(seg_count * 4)
            .ok_or_else(|| vortex_err!("Uncompressed string offset table overflow"))?;
        vortex_ensure!(
            offsets_end <= dict_end && dict_end <= seg_bytes.len(),
            "Uncompressed string layout out of bounds (offsets_end={offsets_end}, dict_end={dict_end}, len={})",
            seg_bytes.len()
        );
        let offsets_bytes = &seg_bytes[8..offsets_end];
        let mut overflow_scratch = Vec::new();
        let mut v_cursor = 0usize;

        for r in local_rows.to_runs_vec() {
            #[expect(clippy::cast_possible_truncation)]
            for idx in (r.start as usize)..(r.end as usize) {
                let is_v = seg_valid[v_cursor];
                v_cursor += 1;
                if !is_v {
                    builder.append_null();
                    continue;
                }
                let raw_cur = i32::from_ne_bytes(
                    read_u32_le_infallible(offsets_bytes, idx * 4).to_ne_bytes(),
                );
                vortex_ensure!(raw_cur != i32::MIN, "Corrupt INT32_MIN string offset");
                let cur = raw_cur.unsigned_abs() as usize;
                let prev = if idx > 0 {
                    let raw_prev = i32::from_ne_bytes(
                        read_u32_le_infallible(offsets_bytes, (idx - 1) * 4).to_ne_bytes(),
                    );
                    vortex_ensure!(raw_prev != i32::MIN, "Corrupt INT32_MIN prev string offset");
                    raw_prev.unsigned_abs() as usize
                } else {
                    0
                };
                vortex_ensure!(
                    cur >= prev && dict_end >= offsets_end + cur,
                    "Corrupt Uncompressed string offset at row {idx}"
                );
                let len = cur - prev;
                let entry_bytes = if len == 0 {
                    &[][..]
                } else {
                    &seg_bytes[dict_end - cur..dict_end - cur + len]
                };

                if raw_cur < 0 && len > 0 {
                    vortex_ensure!(
                        entry_bytes.len() == 12,
                        "Corrupt overflow string marker length {} (expected 12)",
                        entry_bytes.len()
                    );
                    let ov_block =
                        i64::from_ne_bytes(read_u64_le_infallible(entry_bytes, 0).to_ne_bytes());
                    let ov_off =
                        i32::from_ne_bytes(read_u32_le_infallible(entry_bytes, 8).to_ne_bytes());
                    read_overflow_string(blocks, ov_block, ov_off, &mut overflow_scratch)?;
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
        parsed: &ParsedDictFsst<'_>,
        local_rows: &RowSet,
        seg_valid: &[bool],
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        // Build cumulative forward byte offsets over `parsed.string_lengths[..dict_count]`.
        let mut dict_offsets = Vec::with_capacity(parsed.dict_count + 1);
        let mut acc = 0usize;
        dict_offsets.push(0);
        for &slen in &parsed.string_lengths[..parsed.dict_count] {
            acc = acc
                .checked_add(slen as usize)
                .ok_or_else(|| vortex_err!("DictFsst cumulative length overflow"))?;
            dict_offsets.push(acc);
        }
        vortex_ensure!(
            acc <= parsed.dict_bytes.len(),
            "DictFsst cumulative lengths exceed dict_size"
        );

        let mut scratch = Vec::new();
        for (row, &is_v) in local_rows
            .to_runs_vec()
            .into_iter()
            .flatten()
            .zip(seg_valid)
        {
            let k = usize::try_from(row + 1).map_err(|_| vortex_err!("FSST row overflow"))?;
            if !is_v {
                builder.append_null();
                continue;
            }
            vortex_ensure!(k < parsed.dict_count, "DictFsst index {k} out of range");
            let s_off = dict_offsets[k];
            let e_off = dict_offsets[k + 1];
            let raw = &parsed.dict_bytes[s_off..e_off];
            let decoded: &[u8] = if let Some(ref sym) = parsed.fsst {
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
        Ok(())
    }

    fn append_legacy_fsst_strings(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        seg_count: usize,
        local_rows: &RowSet,
        seg_valid: &[bool],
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
                let is_v = seg_valid[v_cursor];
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
