//! Resumable `RowGroup` directory cursor and `TableStatistics` / sample skipping.

use vortex_error::vortex_err;

use super::storage::parse_row_group_pointer;
use super::{DuckDbCatalog, DuckDbTableMeta};
use crate::deser::{
    BinaryDeserializer, Bookmark, MESSAGE_TERMINATOR_FIELD_ID, MetaReadError, MetaReader,
    MetaResult, MetadataBlockStore,
};
use crate::types::{DuckDbStats, DuckDbType};

/// Reads statistics and `RowGroup` pointers of the catalog's tables, resuming after a missing block.
#[derive(Default)]
pub struct DirectoryCursor {
    /// Leaves [`DuckDbRowGroupMeta::deleted_rows`](super::DuckDbRowGroupMeta) unread.
    pub defer_deletes: bool,
    table: usize,
    position: DirectoryPosition,
}

#[derive(Default)]
enum DirectoryPosition {
    #[default]
    Start,
    Columns(Bookmark, usize),
    Sample(Bookmark),
    Groups(Bookmark, usize),
}

impl DirectoryCursor {
    pub fn populate(
        &mut self,
        catalog: &mut DuckDbCatalog,
        store: &MetadataBlockStore,
    ) -> MetaResult<()> {
        while let Some(table) = catalog.tables.get_mut(self.table) {
            if table.table_pointer.is_valid() {
                self.read_table(table, store)?;
            }
            self.table += 1;
            self.position = DirectoryPosition::Start;
        }
        Ok(())
    }

    fn read_table(
        &mut self,
        table: &mut DuckDbTableMeta,
        store: &MetadataBlockStore,
    ) -> MetaResult<()> {
        let mut mr = match self.position {
            DirectoryPosition::Start => MetaReader::new(store, table.table_pointer),
            DirectoryPosition::Columns(mark, _)
            | DirectoryPosition::Sample(mark)
            | DirectoryPosition::Groups(mark, _) => MetaReader::resume(store, mark)?,
        };
        let count = if let DirectoryPosition::Groups(_, count) = self.position {
            count
        } else {
            let mut de = BinaryDeserializer::new(&mut mr);
            if matches!(self.position, DirectoryPosition::Sample(_))
                || read_column_statistics(&mut de, table, &mut self.position)?
            {
                skip_blocking_sample(&mut de, &mut self.position)?;
            }
            de.end_object()?;
            usize::try_from(mr.read_u64_raw_le()?)
                .map_err(|e| MetaReadError::Corrupt(vortex_err!("row_group_count overflow: {e}")))?
        };
        while table.row_groups.len() < count {
            self.position = DirectoryPosition::Groups(mr.bookmark()?, count);
            let mut de = BinaryDeserializer::new(&mut mr);
            let mut group = parse_row_group_pointer(&mut de)?;
            if !self.defer_deletes {
                group.deleted_rows = Some(group.read_deletes(store)?).filter(|rows| !rows.is_empty());
            }
            table.row_groups.push(group);
        }
        Ok(())
    }
}

fn read_column_statistics(
    de: &mut BinaryDeserializer<'_, '_>,
    table: &mut DuckDbTableMeta,
    position: &mut DirectoryPosition,
) -> MetaResult<bool> {
    let cols = &table.columns;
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
    table.table_stats.truncate(first);
    for (idx, col) in cols.iter().enumerate().skip(first) {
        *position = DirectoryPosition::Columns(de.bookmark()?, idx);
        if !de.read_bool()? {
            table.table_stats.push(None);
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
        table.table_stats.push(Some(stats));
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
