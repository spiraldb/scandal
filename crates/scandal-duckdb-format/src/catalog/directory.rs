//! Resumable `RowGroup` directory cursor and `TableStatistics` / sample skipping.

use vortex_error::vortex_err;

use super::storage::parse_row_group_pointer;
use super::{DuckDbCatalog, DuckDbColumnDef, DuckDbRowGroupMeta};
use crate::deser::{
    BinaryDeserializer, Bookmark, MESSAGE_TERMINATOR_FIELD_ID, MetaBlockPointer, MetaReadError,
    MetaReader, MetaResult, MetadataBlockStore,
};
use crate::types::{DuckDbStats, DuckDbType};

/// Reads statistics and `RowGroup` pointers of the catalog's tables, resuming after a missing block.
#[derive(Clone, Copy, Default)]
pub struct DirectoryCursor {
    /// Leaves [`DuckDbRowGroupMeta::deleted_rows`](super::DuckDbRowGroupMeta) unread.
    pub defer_deletes: bool,
    table: usize,
    position: DirectoryPosition,
}

#[derive(Clone, Copy, Default)]
enum DirectoryPosition {
    #[default]
    Start,
    Columns(Bookmark, usize),
    Sample(Bookmark),
    Groups(GroupsPosition),
}

#[derive(Clone, Copy)]
struct GroupsPosition {
    first: Bookmark,
    next: Bookmark,
    count: usize,
    read: usize,
}

impl DirectoryCursor {
    pub fn populate(
        &mut self,
        catalog: &mut DuckDbCatalog,
        store: &MetadataBlockStore,
    ) -> MetaResult<()> {
        while let Some(table) = catalog.tables.get_mut(self.table) {
            if table.table_pointer.is_valid() {
                let (columns, stats) = (&table.columns, &mut table.table_stats);
                self.read_table(
                    table.table_pointer,
                    columns,
                    store,
                    stats,
                    &mut table.row_groups,
                )?;
            }
            self.table += 1;
            self.position = DirectoryPosition::Start;
        }
        Ok(())
    }

    /// Goes on with the directory of one table that starts at `start`, and appends the row groups that
    /// are complete to `groups`. After a miss, another copy of the cursor can go on in a store that
    /// holds only the blocks from [`Self::block`] on.
    pub fn read_groups(
        &mut self,
        start: MetaBlockPointer,
        columns: &[DuckDbColumnDef],
        store: &MetadataBlockStore,
        groups: &mut Vec<DuckDbRowGroupMeta>,
    ) -> MetaResult<()> {
        self.read_table(start, columns, store, &mut Vec::new(), groups)
    }

    /// After a miss in the row groups, resuming no longer needs the statistics vector.
    pub fn reading_groups(&self) -> bool {
        matches!(self.position, DirectoryPosition::Groups(_))
    }

    /// The block to go on in. None before the first one has been read.
    #[must_use]
    pub fn block(&self) -> Option<i64> {
        Some(self.mark()?.pointer.block_id())
    }

    fn mark(&self) -> Option<Bookmark> {
        match self.position {
            DirectoryPosition::Start => None,
            DirectoryPosition::Columns(mark, _) | DirectoryPosition::Sample(mark) => Some(mark),
            DirectoryPosition::Groups(groups) => Some(groups.next),
        }
    }

    /// How many blocks after the present one the row groups that are left probably fill, judging by
    /// the size of those that were read. None before the first one.
    #[must_use]
    pub fn blocks_left(&self, store: &MetadataBlockStore) -> Option<usize> {
        let DirectoryPosition::Groups(GroupsPosition {
            first,
            next,
            count,
            read,
        }) = self.position
        else {
            return None;
        };
        let used = next
            .position(store)
            .checked_sub(first.position(store))?
            .checked_div(read)?;
        let end = next.position_in_block(store) + used.checked_mul(count.checked_sub(read)?)?;
        Some(end.saturating_sub(1) / store.block_payload())
    }

    /// Like `read_groups`, retaining table statistics. Pass the same statistics
    /// vector when resuming a partially read column list.
    pub fn read_table(
        &mut self,
        start: MetaBlockPointer,
        columns: &[DuckDbColumnDef],
        store: &MetadataBlockStore,
        stats: &mut Vec<Option<DuckDbStats>>,
        groups: &mut Vec<DuckDbRowGroupMeta>,
    ) -> MetaResult<()> {
        let mut mr = match self.mark() {
            None => MetaReader::new(store, start),
            Some(mark) => MetaReader::resume(store, mark)?,
        };
        let mut position = if let DirectoryPosition::Groups(position) = self.position {
            position
        } else {
            let mut de = BinaryDeserializer::new(&mut mr);
            if matches!(self.position, DirectoryPosition::Sample(_))
                || read_column_statistics(&mut de, columns, stats, &mut self.position)?
            {
                skip_blocking_sample(&mut de, &mut self.position)?;
            }
            de.end_object()?;
            let count = usize::try_from(mr.read_u64_raw_le()?).map_err(|e| {
                MetaReadError::Corrupt(vortex_err!("row_group_count overflow: {e}"))
            })?;
            let first = mr.bookmark()?;
            GroupsPosition {
                first,
                next: first,
                count,
                read: 0,
            }
        };
        while position.read < position.count {
            position.next = mr.bookmark()?;
            self.position = DirectoryPosition::Groups(position);
            let mut de = BinaryDeserializer::new(&mut mr);
            let mut group = parse_row_group_pointer(&mut de)?;
            if !self.defer_deletes {
                group.deleted_rows =
                    Some(group.read_deletes(store)?).filter(|rows| !rows.is_empty());
            }
            groups.push(group);
            position.read += 1;
        }
        Ok(())
    }
}

fn read_column_statistics(
    de: &mut BinaryDeserializer<'_, '_>,
    cols: &[DuckDbColumnDef],
    table_stats: &mut Vec<Option<DuckDbStats>>,
    position: &mut DirectoryPosition,
) -> MetaResult<bool> {
    let first = if let DirectoryPosition::Columns(_, next) = *position {
        next
    } else {
        de.expect_field(100, "column_stats")?;
        let cnt = de.read_list_len()?;
        if cnt != cols.len() {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "TableStatistics column count {cnt} != physical column count {}",
                cols.len()
            )));
        }
        0
    };
    // A miss on the following field can retry the last complete column.
    table_stats.truncate(first);
    for (idx, col) in cols.iter().enumerate().skip(first) {
        *position = DirectoryPosition::Columns(de.bookmark()?, idx);
        if !de.read_bool()? {
            table_stats.push(None);
            continue;
        }
        de.expect_field(100, "statistics")?;
        let stats = DuckDbStats::deserialize(de, &col.duckdb_type)?;
        if de.try_consume_field(101)? && de.read_bool()? {
            // DistinctStatistics: 100 sample_count, 101 total_count, 102 optional HyperLogLog
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    100 | 101 => {
                        let _ = de.read_u64()?;
                    }
                    102 => {
                        if de.read_bool()? {
                            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                                match de.next_field()? {
                                    100 => {
                                        let _ = de.read_u8()?;
                                    }
                                    101 => de.skip_bytes_blob()?,
                                    other => {
                                        return Err(MetaReadError::Corrupt(vortex_err!(
                                            "Unexpected HyperLogLog field {other}"
                                        )));
                                    }
                                }
                            }
                            de.end_object()?;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected DistinctStatistics field {other}"
                        )));
                    }
                }
            }
            de.end_object()?;
        }
        de.end_object()?;
        table_stats.push(Some(stats));
    }

    Ok(de.try_consume_field(101)? && de.read_bool()?)
}

fn skip_blocking_sample(
    de: &mut BinaryDeserializer<'_, '_>,
    position: &mut DirectoryPosition,
) -> MetaResult<()> {
    loop {
        *position = DirectoryPosition::Sample(de.bookmark()?);
        if de.peek_field()? == MESSAGE_TERMINATOR_FIELD_ID {
            break;
        }
        match de.next_field()? {
            100 => {
                // BaseReservoirSampling
                if de.read_bool()? {
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            100 | 102 | 103 | 104 => {
                                let _ = de.read_u64()?;
                            }
                            101 => {
                                let _ = de.read_f64()?;
                            }
                            105 => {
                                let n = de.read_list_len()?;
                                for _ in 0..n {
                                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                                        match de.next_field()? {
                                            0 => {
                                                let _ = de.read_f64()?;
                                            }
                                            1 => {
                                                let _ = de.read_u64()?;
                                            }
                                            other => {
                                                return Err(MetaReadError::Corrupt(vortex_err!(
                                                    "Unexpected reservoir_weights pair field {other}"
                                                )));
                                            }
                                        }
                                    }
                                    de.end_object()?;
                                }
                            }
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected BaseReservoirSampling field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            101 => {
                let _sample_type = de.read_u8()?;
            }
            102 => {
                let _destroyed = de.read_bool()?;
            }
            200 => {
                // Could be `sample_count` (varint) on RESERVOIR_SAMPLE (sample_type=2).
                // Note: DuckDB only uses RESERVOIR_SAMPLE (`sample_count: idx_t`) in TableStatistics!
                let _sample_count = de.read_u64()?;
            }
            201 => {
                if de.read_bool()? {
                    skip_serialized_data_chunk(de)?;
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected BlockingSample field {other}"
                )));
            }
        }
    }
    de.end_object()
}

fn skip_serialized_data_chunk(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    de.expect_field(100, "DataChunk.rows")?;
    let rows = usize::try_from(de.read_u32()?)
        .map_err(|e| MetaReadError::Corrupt(vortex_err!("DataChunk rows overflow: {e}")))?;
    de.expect_field(101, "DataChunk.types")?;
    let col_cnt = de.read_list_len()?;
    let mut types = Vec::with_capacity(col_cnt);
    for _ in 0..col_cnt {
        types.push(DuckDbType::deserialize(de)?);
    }
    de.expect_field(102, "DataChunk.columns")?;
    let vec_cnt = de.read_list_len()?;
    if vec_cnt != col_cnt {
        return Err(MetaReadError::Corrupt(vortex_err!(
            "DataChunk column vector count mismatch"
        )));
    }
    for ty in &types {
        skip_serialized_vector(de, ty, rows)?;
    }
    de.end_object()
}

fn skip_serialized_vector(
    de: &mut BinaryDeserializer<'_, '_>,
    ty: &DuckDbType,
    count: usize,
) -> MetaResult<()> {
    let vtype = if de.try_consume_field(90)? {
        de.read_u8()?
    } else {
        0 // FLAT_VECTOR
    };
    if vtype == 1 {
        // CONSTANT_VECTOR: recursively serialized as 1-element vector inside same object!
        return skip_serialized_vector(de, ty, 1);
    }
    de.expect_field(100, "has_validity_mask")?;
    let has_val = de.read_bool()?;
    if has_val {
        de.expect_field(101, "validity")?;
        de.skip_bytes_blob()?;
    }
    if ty.fixed_byte_width().is_some() {
        de.expect_field(102, "data")?;
        de.skip_bytes_blob()?;
    } else {
        // VARCHAR / BLOB: either V2 (107, 108, 109) or V1.5 list of strings (102)
        if de.try_consume_field(107)? {
            let _byte_len = de.read_u64()?;
            de.expect_field(108, "length_data")?;
            de.skip_bytes_blob()?;
            de.expect_field(109, "byte_data")?;
            de.skip_bytes_blob()?;
        } else {
            de.expect_field(102, "data")?;
            let n = de.read_list_len()?;
            if n != count {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Serialized string vector count mismatch"
                )));
            }
            for _ in 0..n {
                de.skip_bytes_blob()?;
            }
        }
    }
    de.end_object()
}
