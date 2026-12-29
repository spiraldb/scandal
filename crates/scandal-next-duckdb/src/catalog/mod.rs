//! DuckDB catalog, `TableCatalogEntry`, `RowGroup`, `PersistentColumnData`, and `RowVersionManager` delete metadata parser.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_err};

use super::deser::{
    BinaryDeserializer, DataBlockPointer, MetaBlockPointer, MetaReadError, MetaReader, MetaResult,
    MetadataBlockStore,
};
use super::header::DuckDbFileHeader;
use super::types::{DuckDbCompression, DuckDbStats, DuckDbType};

/// Column definition inside a DuckDB `TableCatalogEntry`.
#[derive(Clone, Debug)]
pub struct DuckDbColumnDef {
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

/// Row group directory with separate pointers for columns and deletes.
#[derive(Clone, Debug)]
pub struct DuckDbRowGroupMeta {
    pub tuple_count: u64,
    pub column_pointers: Vec<MetaBlockPointer>,
    pub delete_pointers: Vec<MetaBlockPointer>,
}

/// Complete catalog & storage metadata for a single DuckDB table.
#[derive(Clone, Debug)]
pub struct DuckDbTableMeta {
    pub schema_name: String,
    pub table_name: String,
    pub table_pointer: MetaBlockPointer,
    pub columns: Vec<DuckDbColumnDef>,
    pub struct_dtype: DType,
    pub row_groups: Vec<DuckDbRowGroupMeta>,
}

impl DuckDbTableMeta {
    pub fn parse_column_segments(
        &self,
        store: &MetadataBlockStore,
        row_group_idx: usize,
        col_idx: usize,
    ) -> MetaResult<Arc<DuckDbColumnSegments>> {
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
        Ok(Arc::new(parse_persistent_column_data(
            &mut de,
            &col_def.duckdb_type,
        )?))
    }
}

/// What the free list says about the blocks in use.
#[derive(Clone, Debug, Default)]
pub struct BlockRegistry {
    pub metadata: Vec<i64>,
    /// Data blocks with more than one segment.
    pub shared: Vec<i64>,
}

/// Parsed catalog of all persistent tables in a `.duckdb` database file.
#[derive(Clone, Debug)]
pub struct DuckDbCatalog {
    pub tables: Vec<DuckDbTableMeta>,
}

impl DuckDbCatalog {
    /// Drops every table but `name`.
    pub fn select_table(&mut self, name: &str) -> VortexResult<()> {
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

    /// Reads which blocks hold metadata and which are used more than once.
    pub fn read_block_registry(
        header: &DuckDbFileHeader,
        store: &MetadataBlockStore,
    ) -> MetaResult<BlockRegistry> {
        let mut registry = BlockRegistry::default();
        let free_ptr = MetaBlockPointer::new(header.active_db.free_list, 0);
        if !free_ptr.is_valid() {
            return Ok(registry);
        }
        let mut mr = MetaReader::new(store, free_ptr);
        let free_count = mr.read_u64_raw_le()?;
        let free_bytes = usize::try_from(free_count)
            .ok()
            .and_then(|c| c.checked_mul(8))
            .ok_or_else(|| MetaReadError::Corrupt(vortex_err!("free_list_count overflow")))?;
        mr.skip_bytes(free_bytes)?;

        let multi_use_count = mr.read_u64_raw_le()?;
        for _ in 0..multi_use_count {
            registry.shared.push(mr.read_i64_raw_le()?);
            let _uses = mr.read_u32_raw_le()?;
        }

        let meta_block_count = usize::try_from(mr.read_u64_raw_le()?)
            .map_err(|e| MetaReadError::Corrupt(vortex_err!("meta_block_count overflow: {e}")))?;
        // A partial registry can advertise more entries than the first block holds.
        for _ in 0..meta_block_count {
            let block_id = mr.read_i64_raw_le()?;
            let _free_bitmask = mr.read_u64_raw_le()?;
            if block_id >= 0 {
                registry.metadata.push(block_id);
            }
        }
        Ok(registry)
    }

    /// The entries of all tables, without their `RowGroup` directories.
    pub fn entries(header: DuckDbFileHeader, store: &MetadataBlockStore) -> MetaResult<Self> {
        if !header.active_db.has_meta_block() {
            return Ok(Self { tables: Vec::new() });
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

        Ok(Self { tables: raw_tables })
    }
}

mod directory;
mod entry;
mod storage;

pub use self::directory::DirectoryCursor;
use self::entry::parse_catalog_entry;
use self::storage::parse_persistent_column_data;
