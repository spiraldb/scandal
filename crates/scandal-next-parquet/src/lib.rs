#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::panic,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Parquet columns described for `scandal-next`.
//!
//! The footer becomes a tree of row groups, fields and chunks. A chunk with an offset index can be
//! refined into pages. Nothing here reads, schedules or caches.

mod bloom;
mod chunk;
mod dictionary;
mod file;
mod footer;
pub mod levels;
mod metadata;
mod nested;
mod pages;
mod shredded_pack;
mod stats;

use bloom::ParquetBloom;
use metadata::ParquetSchemaMap;
use stats::ParquetStatsExtractor;

pub use chunk::data_page_encodings;
pub use file::File;
pub use footer::{open, open_projected, open_tail, open_tail_with, open_with};
pub use pages::vortex_page::initialize_session;
pub use pages::{SparseChunkReader, decompress::FastPageDecompressor};
pub use shredded_pack::nested_pages;

use scandal_next::format::FileFormat;
use scandal_next::plan::{Cell, Plan, Span};
use std::sync::Arc;
use vortex_session::VortexSession;

#[derive(Debug, Clone, Copy)]
pub struct Parquet;

impl FileFormat for Parquet {
    fn name(&self) -> &str {
        "parquet"
    }
    fn extensions(&self) -> &[&str] {
        &["parquet"]
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        open_tail(tail, session)
    }
    fn dense(&self) -> bool {
        true
    }
}
