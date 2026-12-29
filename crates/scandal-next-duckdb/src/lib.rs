//! Flat columns of DuckDB files described for `scandal-next`.
//!
//! The catalog and the row group directory become a tree of row groups and fields. The segments of a
//! field are known once its own metadata has been read. The engine schedules and caches the reads.

mod blocks;
mod catalog;
mod codec;
mod column;
mod deser;
mod file;
mod format;
mod header;
pub use format::DuckDb;
mod overflow;
mod stats;
mod table;
mod types;
mod validity;
mod wal;
mod zstd;

use catalog::{
    DuckDbCatalog, DuckDbColumnDef, DuckDbColumnSegments, DuckDbRowGroupMeta, DuckDbSegmentDesc,
    DuckDbTableMeta,
};
use codec::{BlockPayloadMap, DuckDbColumnDecoder};
use deser::{MetaBlockPointer, MetadataBlockStore};
pub use header::DuckDbChecksum;
use header::DuckDbFileHeader;
pub use table::open;
use types::{DuckDbCompression, DuckDbStats, DuckDbType};
pub use wal::{ensure_checkpointed, wal_paths};
