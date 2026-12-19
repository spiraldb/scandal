//! DuckDB catalog, `TableCatalogEntry`, `RowGroup`, `PersistentColumnData`, and `RowVersionManager` delete metadata parser.

use std::ops::Range;
use std::sync::Arc;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, StructFields};
use vortex_error::{VortexResult, vortex_err};

use scandal::kernel::RowSet;

use super::deser::{
    BinaryDeserializer, Bookmark, DataBlockPointer, MESSAGE_TERMINATOR_FIELD_ID, MetaBlockPointer,
    MetaReadError, MetaReader, MetaResult, MetadataBlockStore,
};
use super::header::DuckDbFileHeader;
use super::types::{DuckDbCompression, DuckDbStats, DuckDbType, skip_duckdb_value};

const STANDARD_VECTOR_SIZE: usize = 2048;

/// Column definition inside a DuckDB `TableCatalogEntry`.
#[derive(Clone, Debug)]
pub struct DuckDbColumnDef {
    pub name: String,
    pub duckdb_type: DuckDbType,
    pub nullable: bool,
    pub vortex_dtype: DType,
}

/// Descriptor for a single physical `DataPointer` (`ColumnSegment`) inside a `RowGroup`.
#[derive(Clone, Debug)]
pub struct DuckDbSegmentDesc {
    pub row_start: u64,
    pub tuple_count: u64,
    pub block: DataBlockPointer,
    pub compression: DuckDbCompression,
    pub stats: DuckDbStats,
    pub overflow_blocks: Vec<i64>,
    pub byte_size: Option<u32>,
}

/// Persistent column data (`data` segments + child `validity` segments) for one column in one `RowGroup`.
#[derive(Clone, Debug)]
pub struct DuckDbColumnSegments {
    pub data: Vec<DuckDbSegmentDesc>,
    pub validity: Vec<DuckDbSegmentDesc>,
}

/// Extension helper extracting `Vec<DuckDbStats>` from a slice of [`DuckDbSegmentDesc`].
pub trait DuckDbStatsVecExt {
    /// Clones segment `DuckDbStats` into a contiguous `Vec` for RowGroup stat merging.
    fn extract_stats_vec(&self) -> Vec<DuckDbStats>;
}

impl DuckDbStatsVecExt for [DuckDbSegmentDesc] {
    fn extract_stats_vec(&self) -> Vec<DuckDbStats> {
        self.iter().map(|s| s.stats.clone()).collect()
    }
}

/// Parsed `RowGroup` pointer + optional pre-loaded column segment metadata and delete bitmap.
#[derive(Clone, Debug)]
pub struct DuckDbRowGroupMeta {
    pub row_start: u64,
    pub tuple_count: u64,
    pub column_pointers: Vec<MetaBlockPointer>,
    pub delete_pointers: Vec<MetaBlockPointer>,
    pub deleted_rows: Option<RowSet>,
}

type ColumnSegmentCache = Arc<RwLock<FxHashMap<(usize, usize), Arc<DuckDbColumnSegments>>>>;

/// Complete catalog & storage metadata for a single DuckDB table.
#[derive(Clone, Debug)]
pub struct DuckDbTableMeta {
    pub schema_name: String,
    pub table_name: String,
    pub total_rows: u64,
    pub next_row_id: u64,
    pub table_pointer: MetaBlockPointer,
    pub columns: Vec<DuckDbColumnDef>,
    pub struct_dtype: DType,
    pub row_groups: Vec<DuckDbRowGroupMeta>,
    pub(crate) table_stats: Vec<Option<DuckDbStats>>,
    segment_cache: ColumnSegmentCache,
}

impl DuckDbTableMeta {
    /// Constructs a [`DuckDbTableMeta`] directly from parsed fields (with an empty segment cache).
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
        schema_name: String,
        table_name: String,
        total_rows: u64,
        next_row_id: u64,
        table_pointer: MetaBlockPointer,
        columns: Vec<DuckDbColumnDef>,
        struct_dtype: DType,
        row_groups: Vec<DuckDbRowGroupMeta>,
    ) -> Self {
        Self {
            schema_name,
            table_name,
            total_rows,
            next_row_id,
            table_pointer,
            columns,
            struct_dtype,
            row_groups,
            table_stats: Vec::new(),
            segment_cache: Arc::new(RwLock::new(FxHashMap::default())),
        }
    }

    /// Clones the file header carried in `store` (`Err` if absent).
    pub fn header_copy(&self, store: &MetadataBlockStore) -> VortexResult<DuckDbFileHeader> {
        store
            .header()
            .cloned()
            .ok_or_else(|| vortex_err!("MetadataBlockStore missing DuckDbFileHeader"))
    }

    /// Returns `true` if `(row_group_idx, col_idx)` is already parsed and cached in memory.
    #[inline]
    #[must_use]
    pub fn has_cached_column_segments(&self, row_group_idx: usize, col_idx: usize) -> bool {
        self.segment_cache
            .read()
            .contains_key(&(row_group_idx, col_idx))
    }

    pub(crate) fn cached_column_segments(
        &self,
        row_group_idx: usize,
        col_idx: usize,
    ) -> Option<Arc<DuckDbColumnSegments>> {
        self.segment_cache
            .read()
            .get(&(row_group_idx, col_idx))
            .cloned()
    }

    #[cfg(test)]
    pub(crate) fn insert_cached_column_segments(
        &self,
        row_group_idx: usize,
        col_idx: usize,
        segments: Arc<DuckDbColumnSegments>,
    ) {
        self.segment_cache
            .write()
            .insert((row_group_idx, col_idx), segments);
    }

    /// Parses (or returns cached) `PersistentColumnData` for `(row_group_idx, col_idx)` from `store` ($O(1)$ per projected column!).
    pub fn load_column_segments(
        &self,
        store: &MetadataBlockStore,
        row_group_idx: usize,
        col_idx: usize,
    ) -> MetaResult<Arc<DuckDbColumnSegments>> {
        if let Some(cached) = self.cached_column_segments(row_group_idx, col_idx) {
            return Ok(cached);
        }
        let rg = self.row_groups.get(row_group_idx).ok_or_else(|| {
            MetaReadError::Corrupt(vortex_err!("RowGroup index {row_group_idx} out of bounds"))
        })?;
        let col_def = self.columns.get(col_idx).ok_or_else(|| {
            MetaReadError::Corrupt(vortex_err!("Column index {col_idx} out of bounds"))
        })?;
        let ptr = *rg.column_pointers.get(col_idx).ok_or_else(|| {
            MetaReadError::Corrupt(vortex_err!(
                "Column pointer {col_idx} missing in RowGroup {row_group_idx}"
            ))
        })?;
        let mut mr = MetaReader::new(store, ptr);
        let mut de = BinaryDeserializer::new(&mut mr);
        let parsed = Arc::new(parse_persistent_column_data(&mut de, &col_def.duckdb_type)?);
        let mut guard = self.segment_cache.write();
        let entry = guard
            .entry((row_group_idx, col_idx))
            .or_insert_with(|| Arc::clone(&parsed));
        Ok(Arc::clone(entry))
    }
}

/// Parsed catalog of all persistent tables in a `.duckdb` database file.
#[derive(Clone, Debug)]
pub struct DuckDbCatalog {
    pub header: DuckDbFileHeader,
    pub tables: Vec<DuckDbTableMeta>,
}

impl DuckDbCatalog {
    /// Looks up a table by unqualified name (preferring `"main"` schema) or `"schema.table"`.
    #[must_use]
    pub fn table(&self, name: &str) -> Option<&DuckDbTableMeta> {
        self.tables.get(self.table_index(name)?)
    }

    pub(crate) fn select_table(&mut self, name: &str) -> VortexResult<()> {
        let index = self.table_index(name).ok_or_else(|| {
            vortex_err!(
                "DuckDB table {name:?} not found in catalog (available: {:?})",
                self.tables
                    .iter()
                    .map(|t| format!("{}.{}", t.schema_name, t.table_name))
                    .collect::<Vec<_>>()
            )
        })?;
        self.tables.swap(0, index);
        self.tables.truncate(1);
        Ok(())
    }

    fn table_index(&self, name: &str) -> Option<usize> {
        if let Some((sch, tbl)) = name.split_once('.') {
            return self.tables.iter().position(|t| {
                t.schema_name.eq_ignore_ascii_case(sch) && t.table_name.eq_ignore_ascii_case(tbl)
            });
        }
        self.tables
            .iter()
            .position(|t| {
                t.schema_name.eq_ignore_ascii_case("main")
                    && t.table_name.eq_ignore_ascii_case(name)
            })
            .or_else(|| {
                self.tables
                    .iter()
                    .position(|t| t.table_name.eq_ignore_ascii_case(name))
            })
    }

    /// Reads the `free_list` stream (if valid) and discovers all metadata block IDs registered in
    /// `MetadataManager::Write` (`src/storage/single_file_block_manager.cpp:884`).
    pub fn read_registered_metadata_blocks(
        header: &DuckDbFileHeader,
        store: &MetadataBlockStore,
    ) -> MetaResult<Vec<i64>> {
        let free_ptr = MetaBlockPointer::new(header.active_db.free_list, 0);
        if !free_ptr.is_valid() {
            return Ok(Vec::new());
        }
        let mut mr = MetaReader::new(store, free_ptr);
        let free_count = mr.read_u64_raw_le()?;
        let free_bytes = usize::try_from(free_count)
            .ok()
            .and_then(|c| c.checked_mul(8))
            .ok_or_else(|| MetaReadError::Corrupt(vortex_err!("free_list_count overflow")))?;
        mr.skip_bytes(free_bytes)?;

        let multi_use_count = mr.read_u64_raw_le()?;
        let multi_bytes = usize::try_from(multi_use_count)
            .ok()
            .and_then(|c| c.checked_mul(12))
            .ok_or_else(|| MetaReadError::Corrupt(vortex_err!("multi_use_count overflow")))?;
        mr.skip_bytes(multi_bytes)?;

        let meta_block_count = usize::try_from(mr.read_u64_raw_le()?)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("meta_block_count overflow: {e}")))?;
        // A partial registry can advertise more entries than the first block holds.
        let mut ids = Vec::new();
        for _ in 0..meta_block_count {
            let block_id = mr.read_i64_raw_le()?;
            let _free_bitmask = mr.read_u64_raw_le()?;
            if block_id >= 0 {
                ids.push(block_id);
            }
        }
        Ok(ids)
    }

    /// Parses the entire checkpointed catalog + `RowGroup` directory + delete bitmaps from `store`.
    pub fn parse(header: DuckDbFileHeader, store: &MetadataBlockStore) -> MetaResult<Self> {
        let mut catalog = Self::entries(header, store)?;
        DirectoryCursor::default().populate(&mut catalog, store)?;
        Ok(catalog)
    }

    pub(crate) fn entries(
        header: DuckDbFileHeader,
        store: &MetadataBlockStore,
    ) -> MetaResult<Self> {
        if !header.active_db.has_meta_block() {
            return Ok(Self {
                header,
                tables: Vec::new(),
            });
        }

        let root_ptr = MetaBlockPointer::new(header.active_db.meta_block, 0);
        let mut mr = MetaReader::new(store, root_ptr);
        let mut de = BinaryDeserializer::new(&mut mr);

        let mut raw_tables = Vec::new();
        de.expect_field(100, "catalog_entries")?;
        let entry_count = de.read_list_len()?;
        for _ in 0..entry_count {
            if let Some(tbl) = parse_catalog_entry(&mut de)? {
                raw_tables.push(tbl);
            }
        }
        de.end_object()?;

        Ok(Self {
            header,
            tables: raw_tables,
        })
    }
}

fn parse_catalog_entry(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<Option<DuckDbTableMeta>> {
    de.expect_field(99, "catalog_type")?;
    let catalog_type = de.read_u8()?;
    match catalog_type {
        1 => {
            // TABLE_ENTRY
            let tbl = parse_table_catalog_entry(de)?;
            Ok(Some(tbl))
        }
        2 => {
            // SCHEMA_ENTRY
            de.expect_field(100, "schema")?;
            if !de.read_bool()? {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Null schema CreateInfo"
                )));
            }
            let _ = parse_create_info_header(de)?;
            if de.try_consume_field(200)? {
                let n = de.read_list_len()?;
                if n > 0 {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unsupported schema options expression"
                    )));
                }
            }
            de.end_object()?; // CreateSchemaInfo
            de.end_object()?; // CatalogEntry
            Ok(None)
        }
        6 => {
            // SEQUENCE_ENTRY
            de.expect_field(100, "sequence")?;
            if de.read_bool()? {
                let _ = parse_create_info_header(de)?;
                while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                    match de.next_field()? {
                        200 => de.skip_bytes_blob()?,
                        201 => {
                            let _ = de.read_u64()?;
                        }
                        202..=205 => {
                            let _ = de.read_i64()?;
                        }
                        206 => {
                            let _ = de.read_bool()?;
                        }
                        207 => {
                            if de.read_bool()? {
                                let _ = de.read_i64()?;
                            }
                        }
                        other => {
                            return Err(MetaReadError::Corrupt(vortex_err!(
                                "Unexpected sequence field {other}"
                            )));
                        }
                    }
                }
                de.end_object()?;
            }
            de.end_object()?;
            Ok(None)
        }
        8 => {
            // TYPE_ENTRY
            de.expect_field(100, "type")?;
            if de.read_bool()? {
                let _ = parse_create_info_header(de)?;
                while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                    match de.next_field()? {
                        200 => de.skip_bytes_blob()?,
                        201 => {
                            let _ = DuckDbType::deserialize(de)?;
                        }
                        other => {
                            return Err(MetaReadError::Corrupt(vortex_err!(
                                "Unexpected custom type field {other}"
                            )));
                        }
                    }
                }
                de.end_object()?;
            }
            de.end_object()?;
            Ok(None)
        }
        other => Err(MetaReadError::Corrupt(vortex_err!(
            "Unsupported DuckDB CatalogType {other} in checkpoint"
        ))),
    }
}

struct CreateInfoHeader {
    schema: String,
    qualified_path: Vec<String>,
}

fn parse_create_info_header(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<CreateInfoHeader> {
    de.expect_field(100, "CreateInfo.type")?;
    let _type = de.read_u8()?;
    let mut schema = String::from("main");
    let mut qualified_path = Vec::new();

    while de.peek_field()? < 200 && de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            101 => {
                let _catalog = de.read_string()?;
            }
            102 => {
                let s = de.read_string()?;
                if !s.is_empty() {
                    schema = s;
                }
            }
            103 | 104 => {
                let _flag = de.read_bool()?;
            }
            105 => {
                let _on_conflict = de.read_u8()?;
            }
            106 => {
                de.skip_bytes_blob()?;
            }
            107 => {
                skip_duckdb_value(de)?;
            }
            108 => {
                skip_string_map(de)?;
            }
            109 => {
                skip_dependency_list(de)?;
            }
            110 => {
                de.skip_bytes_blob()?;
            }
            111 => {
                // QualifiedName: 100 path: vector<string>
                if de.try_consume_field(100)? {
                    let n = de.read_list_len()?;
                    for _ in 0..n {
                        qualified_path.push(de.read_string()?);
                    }
                }
                de.end_object()?;
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected CreateInfo field {other}"
                )));
            }
        }
    }
    Ok(CreateInfoHeader {
        schema,
        qualified_path,
    })
}

fn parse_table_catalog_entry(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<DuckDbTableMeta> {
    de.expect_field(100, "table")?;
    if !de.read_bool()? {
        return Err(MetaReadError::Corrupt(vortex_err!(
            "Null CreateTableInfo in DuckDB TABLE_ENTRY"
        )));
    }
    let ci = parse_create_info_header(de)?;
    let mut table_name = String::new();
    let mut raw_cols: Vec<(String, DuckDbType)> = Vec::new();
    let mut not_null_logical_indices: Vec<usize> = Vec::new();

    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            200 => table_name = de.read_string()?,
            201 => {
                // ColumnList: 100 columns: vector<ColumnDefinition>
                if de.try_consume_field(100)? {
                    let col_cnt = de.read_list_len()?;
                    raw_cols.reserve(col_cnt);
                    for _ in 0..col_cnt {
                        let mut cname = String::new();
                        let mut ctype: Option<DuckDbType> = None;
                        let mut category = 0u8;
                        while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                            match de.next_field()? {
                                100 => cname = de.read_string()?,
                                101 => ctype = Some(DuckDbType::deserialize(de)?),
                                102 => {
                                    if de.read_bool()? {
                                        return Err(MetaReadError::Corrupt(vortex_err!(
                                            "DEFAULT / GENERATED column expressions are not supported in table {table_name}"
                                        )));
                                    }
                                }
                                103 => category = de.read_u8()?,
                                104 => {
                                    let _comp = de.read_u8()?;
                                }
                                105 => skip_duckdb_value(de)?,
                                106 => skip_string_map(de)?,
                                other => {
                                    return Err(MetaReadError::Corrupt(vortex_err!(
                                        "Unexpected ColumnDefinition field {other}"
                                    )));
                                }
                            }
                        }
                        de.end_object()?;
                        if category == 0 {
                            let dt = ctype.ok_or_else(|| {
                                MetaReadError::Corrupt(vortex_err!(
                                    "Missing LogicalType on column {cname}"
                                ))
                            })?;
                            raw_cols.push((cname, dt));
                        }
                    }
                }
                de.end_object()?;
            }
            202 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    if let Some(nn_idx) = parse_constraint_for_not_null(de)? {
                        not_null_logical_indices.push(nn_idx);
                    }
                }
            }
            203 => {
                if de.read_bool()? {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected SelectStatement on persistent CreateTableInfo"
                    )));
                }
            }
            204..=206 => {
                let n = de.read_list_len()?;
                if n > 0 {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unsupported partition/sort/table expression options on {table_name}"
                    )));
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected CreateTableInfo field {other}"
                )));
            }
        }
    }
    de.end_object()?; // end CreateTableInfo

    let schema_name = if ci.qualified_path.len() >= 2 {
        ci.qualified_path[ci.qualified_path.len() - 2].clone()
    } else {
        ci.schema
    };
    if table_name.is_empty()
        && let Some(last) = ci.qualified_path.last()
    {
        table_name.clone_from(last);
    }

    // ReadTableData fields on CatalogEntry (`checkpoint_manager.cpp:769-780`):
    de.expect_field(101, "table_pointer")?;
    let table_pointer = de.read_meta_block_pointer()?;
    de.expect_field(102, "total_rows")?;
    let total_rows = de.read_u64()?;
    let mut next_row_id = total_rows;

    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            103 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    let _ = de.read_data_block_pointer()?;
                }
            }
            104 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    skip_index_storage_info(de)?;
                }
            }
            105 => {
                next_row_id = de.read_u64()?;
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected table entry field {other}"
                )));
            }
        }
    }
    de.end_object()?; // end TABLE_ENTRY

    let mut columns = Vec::with_capacity(raw_cols.len());
    let mut field_names = Vec::with_capacity(raw_cols.len());
    let mut field_dtypes = Vec::with_capacity(raw_cols.len());

    for (idx, (name, dty)) in raw_cols.into_iter().enumerate() {
        let nullable = !not_null_logical_indices.contains(&idx);
        let nullability = if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let vx_dt = dty.to_vortex_dtype(nullability)?;
        field_names.push(FieldName::from(name.as_str()));
        field_dtypes.push(vx_dt.clone());
        columns.push(DuckDbColumnDef {
            name,
            duckdb_type: dty,
            nullable,
            vortex_dtype: vx_dt,
        });
    }

    let struct_dtype = DType::Struct(
        StructFields::new(FieldNames::from(field_names), field_dtypes),
        Nullability::NonNullable,
    );

    Ok(DuckDbTableMeta {
        schema_name,
        table_name,
        total_rows,
        next_row_id,
        table_pointer,
        columns,
        struct_dtype,
        row_groups: Vec::new(),
        table_stats: Vec::new(),
        segment_cache: Arc::new(RwLock::new(FxHashMap::default())),
    })
}

/// Keep completed catalog entries and row groups across a missing block.
/// A table's sample may span many blocks before the first row group.
#[derive(Default)]
pub(crate) struct DirectoryCursor {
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
    pub(crate) fn populate(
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
            table
                .row_groups
                .push(parse_row_group_pointer(&mut de, store)?);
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

fn parse_row_group_pointer(
    de: &mut BinaryDeserializer<'_, '_>,
    store: &MetadataBlockStore,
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

    let deleted_rows = if let Some(&root_del) = delete_pointers.first()
        && root_del.is_valid()
    {
        let del = parse_row_version_deletes(store, root_del, tuple_count)?;
        (!del.is_empty()).then_some(del)
    } else {
        None
    };

    Ok(DuckDbRowGroupMeta {
        row_start,
        tuple_count,
        column_pointers,
        delete_pointers,
        deleted_rows,
    })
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
        match info_type {
            0 => {
                // CONSTANT_INFO: entire 2048-row vector is deleted!
                let start = mr.read_u64_raw_le()?;
                let base = if start > 0 {
                    start
                } else {
                    vector_idx.saturating_mul(STANDARD_VECTOR_SIZE as u64)
                };
                let end = base
                    .saturating_add(STANDARD_VECTOR_SIZE as u64)
                    .min(tuple_count);
                if base < end {
                    runs.push(base..end);
                }
            }
            1 => {
                // VECTOR_INFO: ValidityMask::Read(reader, STANDARD_VECTOR_SIZE), where valid bit (1) == deleted!
                let start = mr.read_u64_raw_le()?;
                let base = if start > 0 {
                    start
                } else {
                    vector_idx.saturating_mul(STANDARD_VECTOR_SIZE as u64)
                };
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

fn parse_persistent_column_data(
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

fn parse_constraint_for_not_null(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<Option<usize>> {
    if !de.read_bool()? {
        return Ok(None);
    }
    de.expect_field(100, "Constraint.type")?;
    let ctype = de.read_u8()?;
    let mut not_null_idx = None;
    match ctype {
        1 => {
            // NOT_NULL (`ConstraintType::NOT_NULL = 1`)
            de.expect_field(200, "NotNullConstraint.index")?;
            let idx = usize::try_from(de.read_u64()?)
                .map_err(|e| MetaReadError::Corrupt(vortex_err!("NOT NULL index overflow: {e}")))?;
            not_null_idx = Some(idx);
        }
        3 => {
            // UNIQUE / PRIMARY KEY (`ConstraintType::UNIQUE = 3`)
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    200 => {
                        let _is_pk = de.read_bool()?;
                    }
                    201 => {
                        let _idx = de.read_u64()?;
                    }
                    202 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            de.skip_bytes_blob()?;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected UniqueConstraint field {other}"
                        )));
                    }
                }
            }
        }
        4 => {
            // FOREIGN_KEY (`ConstraintType::FOREIGN_KEY = 4`)
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    200 | 201 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            de.skip_bytes_blob()?;
                        }
                    }
                    202 => {
                        let _fk_type = de.read_u8()?;
                    }
                    203 | 204 => de.skip_bytes_blob()?,
                    205 | 206 => {
                        let n = de.read_list_len()?;
                        for _ in 0..n {
                            let _ = de.read_u64()?;
                        }
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected ForeignKeyConstraint field {other}"
                        )));
                    }
                }
            }
        }
        other => {
            return Err(MetaReadError::Corrupt(vortex_err!(
                "Unsupported table ConstraintType {other}"
            )));
        }
    }
    de.end_object()?;
    Ok(not_null_idx)
}

fn skip_string_map(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    let n = de.read_list_len()?;
    for _ in 0..n {
        while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
            match de.next_field()? {
                0 | 1 => de.skip_bytes_blob()?,
                other => {
                    return Err(MetaReadError::Corrupt(vortex_err!(
                        "Unexpected string map field {other}"
                    )));
                }
            }
        }
        de.end_object()?;
    }
    Ok(())
}

fn skip_dependency_list(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    if de.try_consume_field(100)? {
        let n = de.read_list_len()?;
        for _ in 0..n {
            // LogicalDependency: 100 entry (CatalogEntryInfo), 101 catalog, 102 flags
            while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                match de.next_field()? {
                    100 => {
                        while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                            match de.next_field()? {
                                100 => {
                                    let _ = de.read_u8()?;
                                }
                                101 | 102 | 104 => de.skip_bytes_blob()?,
                                103 => {
                                    let m = de.read_list_len()?;
                                    for _ in 0..m {
                                        de.skip_bytes_blob()?;
                                    }
                                }
                                other => {
                                    return Err(MetaReadError::Corrupt(vortex_err!(
                                        "Unexpected CatalogEntryInfo field {other}"
                                    )));
                                }
                            }
                        }
                        de.end_object()?;
                    }
                    101 => de.skip_bytes_blob()?,
                    102 => {
                        if de.try_consume_field(100)? {
                            let _ = de.read_u8()?;
                        }
                        de.end_object()?;
                    }
                    other => {
                        return Err(MetaReadError::Corrupt(vortex_err!(
                            "Unexpected LogicalDependency field {other}"
                        )));
                    }
                }
            }
            de.end_object()?;
        }
    }
    de.end_object()
}

fn skip_index_storage_info(de: &mut BinaryDeserializer<'_, '_>) -> MetaResult<()> {
    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
        match de.next_field()? {
            100 => de.skip_bytes_blob()?,
            101 => {
                let _root = de.read_u64()?;
            }
            102 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            100 => {
                                let _ = de.read_u64()?;
                            }
                            101 | 103..=105 => {
                                let m = de.read_list_len()?;
                                for _ in 0..m {
                                    let _ = de.read_u64()?;
                                }
                            }
                            102 => {
                                let m = de.read_list_len()?;
                                for _ in 0..m {
                                    let _ = de.read_data_block_pointer()?;
                                }
                            }
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected FixedSizeAllocatorInfo field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            103 => {
                let n = de.read_list_len()?;
                for _ in 0..n {
                    while de.peek_field()? != MESSAGE_TERMINATOR_FIELD_ID {
                        match de.next_field()? {
                            0 => de.skip_bytes_blob()?,
                            1 => skip_duckdb_value(de)?,
                            other => {
                                return Err(MetaReadError::Corrupt(vortex_err!(
                                    "Unexpected IndexStorageInfo option field {other}"
                                )));
                            }
                        }
                    }
                    de.end_object()?;
                }
            }
            other => {
                return Err(MetaReadError::Corrupt(vortex_err!(
                    "Unexpected IndexStorageInfo field {other}"
                )));
            }
        }
    }
    de.end_object()
}
