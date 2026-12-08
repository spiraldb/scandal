//! Pure-Rust FSST symbol table importer/decompressor and DuckDB string/blob decoders
//! (`Constant`, `Uncompressed` + overflow block chains, `Dictionary`, `DictFsst`, `Fsst`).

use vortex_array::arrays::{DictArray, PrimitiveArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Buffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::kernel::RowSet;

use super::BlockPayloadMap;
use super::bitpack::{DuckDbFastPFor, read_u32_le_infallible, read_u64_le_infallible};
use super::primitive::{PrimitiveDecoder, overlapping_segments};
use super::validity::DecodedValidity;
use crate::catalog::{DuckDbColumnDef, DuckDbSegmentDesc};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbType};

const FSST_VERSION: u64 = 20_190_218;
const FSST_ESC: u8 = 255;
const FSST_CORRUPT: u64 = 32_774_747_032_022_883;

/// Result of importing a serialized DuckDB FSST symbol table (`duckdb_fsst_import`).
#[derive(Clone, Debug)]
pub enum FsstImport {
    Loaded {
        table: Box<FsstSymbolTable>,
        consumed: usize,
    },
    VersionMismatch,
}

/// Pure-Rust FSST symbol table (`libfsst.cpp:441` & `fsst.h:170`, zero `unsafe`).
#[derive(Clone, Debug)]
pub struct FsstSymbolTable {
    zero_terminated: bool,
    lens: [u8; 255],
    symbols: [[u8; 8]; 255],
}

impl FsstSymbolTable {
    /// Imports a serialized FSST symbol table from `buf`.
    pub fn import(buf: &[u8]) -> VortexResult<FsstImport> {
        vortex_ensure!(
            buf.len() >= 17,
            "FSST symbol table buffer too short ({} < 17)",
            buf.len()
        );
        let version = read_u64_le_infallible(buf, 0);
        if (version >> 32) != FSST_VERSION {
            return Ok(FsstImport::VersionMismatch);
        }
        let zero_terminated = (buf[8] & 1) != 0;
        let mut len_histo = [0u8; 8];
        len_histo.copy_from_slice(&buf[9..17]);

        let mut lens = [8u8; 255];
        let mut symbols = [FSST_CORRUPT.to_le_bytes(); 255];
        lens[0] = 1;
        symbols[0] = [0u8; 8];

        let mut code = usize::from(zero_terminated);
        if zero_terminated {
            vortex_ensure!(
                len_histo[0] > 0,
                "Corrupt zeroTerminated FSST lenHisto[0]=0"
            );
            len_histo[0] -= 1;
        }

        let mut pos = 17usize;
        for l in 1..=8usize {
            let hist_idx = l & 7;
            let count = usize::from(len_histo[hist_idx]);
            #[expect(clippy::cast_possible_truncation)]
            let sym_len = (hist_idx + 1) as u8;
            for _ in 0..count {
                vortex_ensure!(code < 255, "FSST symbol table exceeds 255 symbols");
                lens[code] = sym_len;
                let mut sym = [0u8; 8];
                let sl = usize::from(sym_len);
                vortex_ensure!(
                    pos + sl <= buf.len(),
                    "FSST symbol bytes out of bounds ({pos} + {sl} > {})",
                    buf.len()
                );
                sym[..sl].copy_from_slice(&buf[pos..pos + sl]);
                pos += sl;
                symbols[code] = sym;
                code += 1;
            }
        }

        Ok(FsstImport::Loaded {
            table: Box::new(Self {
                zero_terminated,
                lens,
                symbols,
            }),
            consumed: pos,
        })
    }

    /// Decompresses `compressed` into `out` (clearing `out` first).
    pub fn decompress(&self, compressed: &[u8], out: &mut Vec<u8>) -> VortexResult<()> {
        out.clear();
        out.reserve(compressed.len() * 3);
        let mut pos_in = 0usize;
        while pos_in < compressed.len() {
            let code = compressed[pos_in];
            pos_in += 1;
            if code < FSST_ESC {
                let idx = usize::from(code);
                let sl = usize::from(self.lens[idx]);
                out.extend_from_slice(&self.symbols[idx][..sl]);
            } else {
                vortex_ensure!(
                    pos_in < compressed.len(),
                    "Truncated FSST escape sequence at end of compressed string"
                );
                out.push(compressed[pos_in]);
                pos_in += 1;
            }
        }
        let _ = self.zero_terminated;
        Ok(())
    }
}

#[inline]
const fn align8(val: usize) -> usize {
    (val + 7) & !7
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

        // Single-segment zero-materialization `DictArray` fast path for `Dictionary` and `DictFsst`!
        if overlaps.len() == 1 {
            let (seg, ref local) = overlaps[0];
            if seg.compression == DuckDbCompression::Dictionary {
                return Self::decode_dictionary_as_dict_array(
                    col, seg, blocks, local, validity, sel_len,
                );
            }
            if seg.compression == DuckDbCompression::DictFsst
                && let Some(dict_arr) = Self::try_decode_dict_fsst_as_dict_array(
                    col, seg, blocks, local, validity, sel_len,
                )?
            {
                return Ok(dict_arr);
            }
        }

        let check_utf8 = col.vortex_dtype.is_utf8();
        let child_valid = validity_to_bool_vec(validity, sel_len);
        let mut builder = new_vbv_builder(col.vortex_dtype.clone(), sel_len);
        let mut out_row_idx = 0usize;

        for (seg, local) in overlaps {
            let seg_sel = usize::try_from(local.len()).unwrap_or(0);
            let seg_valid = &child_valid[out_row_idx..out_row_idx + seg_sel];
            Self::append_string_segment(seg, blocks, &local, seg_valid, check_utf8, &mut builder)?;
            out_row_idx += seg_sel;
        }
        Ok(builder.finish())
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

    fn try_decode_dict_fsst_as_dict_array(
        col: &DuckDbColumnDef,
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        local_rows: &RowSet,
        validity: &DecodedValidity,
        sel_len: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        let seg_bytes = blocks.segment_slice(seg)?;
        let seg_count = usize::try_from(seg.tuple_count)
            .map_err(|_| vortex_err!("DictFsst tuple_count overflow"))?;
        let parsed = ParsedDictFsst::parse(seg_bytes, seg_count)?;
        if parsed.mode == 2 {
            // `FSST_ONLY` has 1 unique string per row (no dictionary sharing) -> flat VarBinView!
            return Ok(None);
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
        Ok(Some(
            DictArray::try_new(codes_arr, values_arr)?.into_array(),
        ))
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
            DuckDbCompression::Dictionary => Self::append_dictionary_strings(
                seg, blocks, seg_count, local_rows, seg_valid, check_utf8, builder,
            ),
            DuckDbCompression::DictFsst => Self::append_dict_fsst_strings(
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

    fn append_dictionary_strings(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        seg_count: usize,
        local_rows: &RowSet,
        seg_valid: &[bool],
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        let seg_bytes = blocks.segment_slice(seg)?;
        vortex_ensure!(seg_bytes.len() >= 20, "Truncated Dictionary header");
        let dict_size = read_u32_le_infallible(seg_bytes, 0) as usize;
        let dict_end = read_u32_le_infallible(seg_bytes, 4) as usize;
        let index_buf_off = read_u32_le_infallible(seg_bytes, 8) as usize;
        let index_buf_cnt = read_u32_le_infallible(seg_bytes, 12) as usize;
        #[expect(clippy::cast_possible_truncation)]
        let bp_width = read_u32_le_infallible(seg_bytes, 16) as u8;
        let index_buf_end = index_buf_off
            .checked_add(index_buf_cnt * 4)
            .ok_or_else(|| vortex_err!("Dictionary index_buf_end overflow"))?;
        vortex_ensure!(
            index_buf_cnt >= 1
                && bp_width <= 32
                && index_buf_off >= 20
                && dict_size <= dict_end
                && dict_end <= seg_bytes.len()
                && dict_end - dict_size >= index_buf_end,
            "Dictionary layout out of bounds"
        );
        let dict_bytes = &seg_bytes[dict_end - dict_size..dict_end];
        let index_slice = &seg_bytes[index_buf_off..index_buf_end];
        let codes = unpack_selected_u32_codes(
            &seg_bytes[20..index_buf_off],
            seg_count,
            bp_width,
            local_rows,
            seg_valid.len(),
        )?;

        for (code_u32, &is_v) in codes.into_iter().zip(seg_valid.iter()) {
            if !is_v {
                builder.append_null();
                continue;
            }
            let k = code_u32 as usize;
            vortex_ensure!(k < index_buf_cnt, "Dictionary index {k} out of range");
            if k == 0 {
                builder.append_value(b"");
                continue;
            }
            let cur_off = read_u32_le_infallible(index_slice, k * 4) as usize;
            let prev_off = read_u32_le_infallible(index_slice, (k - 1) * 4) as usize;
            vortex_ensure!(
                cur_off >= prev_off && cur_off <= dict_size,
                "Corrupt Dictionary offset"
            );
            let len = cur_off - prev_off;
            let s = if cur_off == 0 {
                &[][..]
            } else {
                &dict_bytes[dict_size - cur_off..dict_size - cur_off + len]
            };
            if check_utf8 && std::str::from_utf8(s).is_err() {
                vortex_bail!("Invalid UTF-8 in Dictionary string");
            }
            builder.append_value(s);
        }
        Ok(())
    }

    fn append_dict_fsst_strings(
        seg: &DuckDbSegmentDesc,
        blocks: &BlockPayloadMap,
        seg_count: usize,
        local_rows: &RowSet,
        seg_valid: &[bool],
        check_utf8: bool,
        builder: &mut VarBinViewBuilder,
    ) -> VortexResult<()> {
        let seg_bytes = blocks.segment_slice(seg)?;
        let parsed = ParsedDictFsst::parse(seg_bytes, seg_count)?;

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

        let codes: Vec<u32> = if parsed.mode == 2 {
            // `FSST_ONLY`: row `r` maps directly to `r + 1`!
            let mut out = Vec::with_capacity(seg_valid.len());
            for r in local_rows.to_runs_vec() {
                for idx in r {
                    #[expect(clippy::cast_possible_truncation)]
                    out.push((idx as u32).saturating_add(1));
                }
            }
            out
        } else {
            unpack_selected_u32_codes(
                parsed.indices_bytes,
                seg_count,
                parsed.indices_width,
                local_rows,
                seg_valid.len(),
            )?
        };

        let mut scratch = Vec::new();
        for (code_u32, &is_v) in codes.into_iter().zip(seg_valid.iter()) {
            let k = code_u32 as usize;
            if !is_v || k == 0 {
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

struct ParsedDictFsst<'a> {
    mode: u8,
    dict_count: usize,
    indices_width: u8,
    dict_bytes: &'a [u8],
    indices_bytes: &'a [u8],
    string_lengths: Vec<u32>,
    fsst: Option<Box<FsstSymbolTable>>,
}

impl<'a> ParsedDictFsst<'a> {
    fn parse(seg_bytes: &'a [u8], seg_count: usize) -> VortexResult<Self> {
        vortex_ensure!(seg_bytes.len() >= 16, "Truncated DictFsst segment header");
        let dict_size = read_u32_le_infallible(seg_bytes, 0) as usize;
        let dict_count = read_u32_le_infallible(seg_bytes, 4) as usize;
        let mode = seg_bytes[8];
        let str_len_w = seg_bytes[9];
        let indices_w = seg_bytes[10];
        let sym_size = read_u32_le_infallible(seg_bytes, 12) as usize;
        vortex_ensure!(
            mode <= 2 && str_len_w <= 32 && indices_w <= 32 && dict_count >= 1,
            "Invalid DictFsst header fields (mode={mode}, dict_count={dict_count})"
        );

        let str_len_space = DuckDbFastPFor::required_size(dict_count, str_len_w)?;
        let indices_space = if mode == 2 {
            0
        } else {
            DuckDbFastPFor::required_size(seg_count, indices_w)?
        };
        let dict_dest = align8(16);
        let sym_dest = align8(dict_dest + dict_size);
        let str_len_dest = align8(sym_dest + sym_size);
        let indices_dest = align8(str_len_dest + str_len_space);
        vortex_ensure!(
            indices_dest + indices_space <= seg_bytes.len(),
            "DictFsst segment layout exceeds available bytes"
        );

        let fsst = if mode == 1 || mode == 2 {
            match FsstSymbolTable::import(&seg_bytes[sym_dest..sym_dest + sym_size])? {
                FsstImport::Loaded { table, .. } => Some(table),
                FsstImport::VersionMismatch => {
                    vortex_bail!("DictFsst segment in FSST mode has invalid symbol table")
                }
            }
        } else {
            None
        };

        let mut string_lengths = vec![0u32; DuckDbFastPFor::round_up_group(dict_count)];
        DuckDbFastPFor::unpack_u32(
            &seg_bytes[str_len_dest..str_len_dest + str_len_space],
            dict_count,
            str_len_w,
            &mut string_lengths,
        )?;

        Ok(Self {
            mode,
            dict_count,
            indices_width: indices_w,
            dict_bytes: &seg_bytes[dict_dest..dict_dest + dict_size],
            indices_bytes: &seg_bytes[indices_dest..indices_dest + indices_space],
            string_lengths,
            fsst,
        })
    }
}

fn unpack_selected_u32_codes(
    src: &[u8],
    seg_count: usize,
    width: u8,
    local_rows: &RowSet,
    sel_len: usize,
) -> VortexResult<Vec<u32>> {
    if sel_len == 0 {
        return Ok(Vec::new());
    }
    if width == 0 {
        return Ok(vec![0u32; sel_len]);
    }
    let bytes_per_group = 4 * usize::from(width);
    let mut group_vals = [0u32; 32];
    let mut cached_group = usize::MAX;
    let mut out = Vec::with_capacity(sel_len);

    for r in local_rows.to_runs_vec() {
        #[expect(clippy::cast_possible_truncation)]
        let mut cur = r.start as usize;
        #[expect(clippy::cast_possible_truncation)]
        let end = (r.end as usize).min(seg_count);
        while cur < end {
            let g = cur / 32;
            if g != cached_group {
                let g_off = g * bytes_per_group;
                vortex_ensure!(
                    g_off + bytes_per_group <= src.len(),
                    "Truncated selection bitpack group"
                );
                DuckDbFastPFor::unpack_u32(
                    &src[g_off..g_off + bytes_per_group],
                    32,
                    width,
                    &mut group_vals,
                )?;
                cached_group = g;
            }
            let in_g = cur % 32;
            let take = (32 - in_g).min(end - cur);
            out.extend_from_slice(&group_vals[in_g..in_g + take]);
            cur += take;
        }
    }
    Ok(out)
}

fn read_overflow_string(
    blocks: &BlockPayloadMap,
    first_block: i64,
    first_offset: i32,
    out: &mut Vec<u8>,
) -> VortexResult<()> {
    vortex_ensure!(
        first_block >= 0 && first_offset >= 0,
        "Invalid overflow string pointer ({first_block}, {first_offset})"
    );
    let first_payload = blocks.block_payload(first_block)?;
    vortex_ensure!(first_payload.len() > 8, "Overflow block payload too small");
    let string_space = first_payload.len() - 8;
    #[expect(clippy::cast_sign_loss)]
    let pos = first_offset as usize;
    vortex_ensure!(
        pos + 4 <= string_space,
        "Overflow string header outside block"
    );
    let total_len = read_u32_le_infallible(first_payload, pos) as usize;
    out.clear();
    out.reserve(total_len);

    let mut remaining = total_len;
    let mut cur_payload = first_payload;
    let mut cur_pos = pos + 4;
    let mut hops = 0usize;

    while remaining > 0 {
        let cur_space = cur_payload.len().saturating_sub(8);
        let avail = cur_space.saturating_sub(cur_pos);
        let take = remaining.min(avail);
        vortex_ensure!(take > 0, "Zero progress reading overflow string block");
        out.extend_from_slice(&cur_payload[cur_pos..cur_pos + take]);
        remaining -= take;
        if remaining > 0 {
            hops += 1;
            vortex_ensure!(hops <= 65_536, "Overflow string block chain cycle");
            let next_block =
                i64::from_ne_bytes(read_u64_le_infallible(cur_payload, cur_space).to_ne_bytes());
            cur_payload = blocks.block_payload(next_block)?;
            cur_pos = 0;
        }
    }
    Ok(())
}

#[inline]
fn new_vbv_builder(dtype: DType, capacity: usize) -> VarBinViewBuilder {
    VarBinViewBuilder::with_capacity_in(dtype, capacity, BufferAllocatorRef::statically_allocated())
}

fn validity_to_bool_vec(validity: &DecodedValidity, len: usize) -> Vec<bool> {
    match validity {
        DecodedValidity::NonNullable | DecodedValidity::AllValid => vec![true; len],
        DecodedValidity::AllInvalid => vec![false; len],
        DecodedValidity::Bitmap(bits) => (0..len).map(|i| bits.value(i)).collect(),
    }
}

fn apply_validity_to_zero_code(codes: &mut [u32], validity: &DecodedValidity) {
    match validity {
        DecodedValidity::NonNullable | DecodedValidity::AllValid => {}
        DecodedValidity::AllInvalid => codes.fill(0),
        DecodedValidity::Bitmap(bits) => {
            for (i, slot) in codes.iter_mut().enumerate() {
                if !bits.value(i) {
                    *slot = 0;
                }
            }
        }
    }
}
