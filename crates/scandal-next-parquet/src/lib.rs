//! Parquet columns described for `scandal-next`.
//!
//! The footer becomes a tree of row groups, fields and chunks. A chunk with an offset index can be
//! refined into pages. Nothing here reads, schedules or caches.

mod chunk;
mod dictionary;
mod file;
mod footer;
mod format;
pub mod levels;
mod nested;
mod pages;
mod stats;

pub use file::File;
pub use footer::{open_format, open, open_apart, open_projected, open_with};
