//! Flat columns of DuckDB files described for `scandal-next`.
//!
//! The catalog and the row group directory become a tree of row groups and fields. The segments of a
//! field are known once its own metadata has been read. Nothing here reads, schedules or caches.

mod blocks;
mod column;
mod file;
mod format;
pub use format::DuckDb;
mod overflow;
mod stats;
mod table;
mod validity;
mod zstd;

pub use scandal_duckdb_format::{ensure_checkpointed, wal_paths};
pub use table::open;
