//! A Delta Lake snapshot as a directory of lazy Parquet files.
mod checkpoint;
mod deleted;
mod format;
pub mod log;
mod plan;
mod schema;

pub use format::Delta;
