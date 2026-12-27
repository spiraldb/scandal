//! `RowGroup` pointer, `RowVersionManager` delete vector, and `PersistentColumnData` parsing.

use std::ops::Range;

use scandal::kernel::RowSet;
use vortex_error::vortex_err;

use super::{DuckDbColumnSegments, DuckDbRowGroupMeta, DuckDbSegmentDesc};
use crate::deser::{
    BinaryDeserializer, DataBlockPointer, MESSAGE_TERMINATOR_FIELD_ID, MetaBlockPointer,
    MetaReadError, MetaReader, MetaResult, MetadataBlockStore,
};
use crate::header::STANDARD_VECTOR_SIZE;
use crate::types::{DuckDbCompression, DuckDbStats, DuckDbType};

pub(super) fn parse_row_group_pointer(
    de: &mut BinaryDeserializer<'_, '_>,
) -> MetaResult<DuckDbRowGroupMeta> {
    let mut row_start = 0u64;
    let mut tuple_count = 0u64;
    let mut column_pointers = Vec::new();
    let mut delete_pointers = Vec::new();

    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            100 => row_start = de.read_u64()?,
            101 => tuple_count = de.read_u64()?,
            102 => {
                let n = de.read_list_len()?;
                column_pointers.reserve(n);
                for _ in 0..n {
                    column_pointers.push(de.read_meta_block_pointer()?);
                }
            }
            103 => {
                let n = de.read_list_len()?;
                delete_pointers.reserve(n);
                for _ in 0..n {
                    delete_pointers.push(de.read_meta_block_pointer()?);
                }
            }
            104 | 106 => {
                let _flag = de.read_bool()?;
            }
            105 | 107 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    let _ = de.read_u64()?;
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected RowGroupPointer field {other}"
                )));
            }
        }
    }
    de.end_object()?;

    Ok(DuckDbRowGroupMeta {
        row_start,
        tuple_count,
        column_pointers,
        delete_pointers,
        deleted_rows: None,
    })
}

impl DuckDbRowGroupMeta {
    /// Where the committed deletes start, if the `RowGroup` has any.
    #[must_use]
    pub fn delete_root(&self) -> Option<MetaBlockPointer> {
        self.delete_pointers
            .first()
            .copied()
            .filter(MetaBlockPointer::is_valid)
    }

    /// Committed deletes, as rows of this `RowGroup`.
    pub fn read_deletes(&self, store: &MetadataBlockStore) -> MetaResult<RowSet> {
        self.delete_root().map_or_else(
            || Ok(RowSet::empty()),
            |root| parse_row_version_deletes(store, root, self.tuple_count),
        )
    }
}

fn parse_row_version_deletes(
    store: &MetadataBlockStore,
    delete_ptr: MetaBlockPointer,
    tuple_count: u64,
) -> MetaResult<RowSet> {
    let mut mr = MetaReader::new(store, delete_ptr);
    let chunk_count = usize::try_from(mr.read_u64_raw_le()?)
        .map_err(|e| MetaReadError::Corrupt(vortex_err!("delete chunk_count overflow: {e}")))?;

    let mut runs: Vec<Range<u64>> = Vec::new();
    for _ in 0..chunk_count {
        let vector_idx = mr.read_u64_raw_le()?;
        let info_type = mr.read_u8_raw()?;
        // The `start` that follows is a row of the table before DuckDB 1.5 and a row of the group since.
        let base = vector_idx.saturating_mul(STANDARD_VECTOR_SIZE as u64);
        match info_type {
            0 => {
                // CONSTANT_INFO: entire 2048-row vector is deleted!
                let _start = mr.read_u64_raw_le()?;
                let end = base
                    .saturating_add(STANDARD_VECTOR_SIZE as u64)
                    .min(tuple_count);
                if base < end {
                    runs.push(base..end);
                }
            }
            1 => {
                // VECTOR_INFO: ValidityMask::Read(reader, STANDARD_VECTOR_SIZE), where valid bit (1) == deleted!
                let _start = mr.read_u64_raw_le()?;
                let mask_flag = mr.read_u8_raw()?;
                let mut deleted_bits = [false; STANDARD_VECTOR_SIZE];
                match mask_flag {
                    0 => {
                        // BITMASK: 2048 / 8 = 256 bytes, bit = 1 means deleted (`RowIsValid` in deleted_mask)
                        let mut raw = [0u8; STANDARD_VECTOR_SIZE / 8];
                        mr.read_exact(&mut raw)?;
                        for (byte_i, &b) in raw.iter().enumerate() {
                            if b == 0 {
                                continue;
                            }
                            for bit in 0..8 {
                                if (b & (1 << bit)) != 0 {
                                    deleted_bits[byte_i * 8 + bit] = true;
                                }
                            }
                        }
                    }
                    1 | 2 => {
                        // VALID_VALUES (1) -> listed indices are deleted (`true`).
                        // INVALID_VALUES (2) -> all deleted EXCEPT listed indices (`false`).
                        let is_valid = mask_flag == 1;
                        deleted_bits.fill(!is_valid);
                        let sel_cnt = usize::try_from(mr.read_u32_raw_le()?).map_err(|e| {
                            MetaReadError::Corrupt(vortex_err!("delete mask count: {e}"))
                        })?;
                        if sel_cnt > STANDARD_VECTOR_SIZE {
                            return Err(MetaReadError::Corrupt(vortex_err!(
                                "Corrupt delete mask count {sel_cnt}"
                            )));
                        }
                        for _ in 0..sel_cnt {
                            let idx = usize::from(mr.read_u16_raw_le()?);
                            if idx >= STANDARD_VECTOR_SIZE {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Corrupt delete mask index {idx}"
                                )));
                            }
                            deleted_bits[idx] = is_valid;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unknown ValiditySerialization flag {other} in delete mask"
                        )));
                    }
                }
                let mut i = 0usize;
                while i < STANDARD_VECTOR_SIZE {
                    if deleted_bits[i] {
                        let s = i;
                        while i < STANDARD_VECTOR_SIZE && deleted_bits[i] {
                            i += 1;
                        }
                        let lo = base.saturating_add(s as u64).min(tuple_count);
                        let hi = base.saturating_add(i as u64).min(tuple_count);
                        if lo < hi {
                            runs.push(lo..hi);
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            2 => {
                // EMPTY_INFO: nothing deleted
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unknown ChunkInfoType {other} in RowVersionManager"
                )));
            }
        }
    }

    runs.sort_by_key(|r| r.start);
    Ok(RowSet::from_ranges(runs))
}

pub(super) fn parse_persistent_column_data(
    de: &mut BinaryDeserializer<'_, '_>,
    col_type: &DuckDbType,
) -> MetaResult<DuckDbColumnSegments> {
    if de.try_consume_field(99)? && de.read_bool()? {
        return Err(MetaReadError::Corrupt(vortex_err!(
            "VARIANT/GEOMETRY ExtraPersistentColumnData is not supported"
        )));
    }
    let mut data = Vec::new();
    if de.try_consume_field(100)? {
        let seg_cnt = de.read_list_len()?;
        data.reserve(seg_cnt);
        let mut cur_row = 0u64;
        for _ in 0..seg_cnt {
            let mut seg = parse_data_pointer(de, col_type)?;
            seg.row_start = cur_row;
            cur_row = cur_row.saturating_add(seg.tuple_count);
            data.push(seg);
        }
    }

    let mut validity = Vec::new();
    if *col_type != DuckDbType::Validity && de.try_consume_field(101)? {
        let val_col = parse_persistent_column_data(de, &DuckDbType::Validity)?;
        validity = val_col.data;
    }

    de.end_object()?;
    Ok(DuckDbColumnSegments { data, validity })
}

fn parse_data_pointer(
    de: &mut BinaryDeserializer<'_, '_>,
    col_type: &DuckDbType,
) -> MetaResult<DuckDbSegmentDesc> {
    let mut tuple_count = 0u64;
    let mut block = DataBlockPointer::default();
    let mut comp_code = 0u8;
    let mut stats: Option<DuckDbStats> = None;
    let mut overflow_blocks = Vec::new();
    let mut byte_size = None;

    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            100 => {
                let _legacy_row_start = de.read_u64()?;
            }
            101 => tuple_count = de.read_u64()?,
            102 => block = de.read_data_block_pointer()?,
            103 => comp_code = de.read_u8()?,
            104 => stats = Some(DuckDbStats::deserialize(de, col_type)?),
            105 => {
                if de.read_bool()? {
                    // SerializedStringSegmentState (`1: overflow_blocks: vector<block_id_t>`) or ZSTD state
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            1 => {
                                let n = de.read_list_len()?;
                                for _ in 0..n {
                                    overflow_blocks.push(de.read_i64()?);
                                }
                            }
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unsupported ColumnSegmentState field {other} (compression={comp_code})"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            106 => {
                if de.read_bool()? {
                    byte_size = Some(de.read_u32()?);
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected DataPointer field {other}"
                )));
            }
        }
    }
    de.end_object()?;

    let compression = DuckDbCompression::from_u8(comp_code)?;
    let stats = stats.ok_or_else(|| {
        MetaReadError::Corrupt(vortex_err!("DataPointer missing field 104 (statistics)"))
    })?;

    Ok(DuckDbSegmentDesc {
        row_start: 0,
        tuple_count,
        block,
        compression,
        stats,
        overflow_blocks,
        byte_size,
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    /// Before 1.5, `start` is a row of the table (`RowVersionManager::SetStart` in the DuckDB source).
    /// Later versions write a row of the group, or 0.
    #[test]
    fn deletes_are_rows_of_the_group_whoever_wrote_them() -> MetaResult<()> {
        const GROUP: u64 = 122_880;
        let deleted = |group_start: u64| {
            let mut raw = u64::MAX.to_le_bytes().to_vec(); // No further block.
            raw.extend(2_u64.to_le_bytes());
            raw.extend(1_u64.to_le_bytes());
            raw.push(0); // A whole vector.
            raw.extend((group_start + 2048).to_le_bytes());
            raw.extend(3_u64.to_le_bytes());
            raw.push(1); // Listed rows of a vector.
            raw.extend((group_start + 3 * 2048).to_le_bytes());
            raw.push(1);
            raw.extend(2_u32.to_le_bytes());
            raw.extend([7_u16, 9].map(u16::to_le_bytes).concat());
            raw.resize(4088 * 64, 0);
            let store = MetadataBlockStore::new(4088);
            store.insert(5, Bytes::from(raw));
            parse_row_version_deletes(&store, MetaBlockPointer::new(5, 0), GROUP)
                .map(|rows| rows.to_runs_vec())
        };
        let want = vec![2048..4096, 6151..6152, 6153..6154];
        assert_eq!(deleted(0)?, want);
        assert_eq!(deleted(GROUP)?, want);
        assert_eq!(deleted(2 * 2048)?, want, "a short group before this one");
        Ok(())
    }
}
