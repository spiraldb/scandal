#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::panic,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Parquet columns described for `scandal`.
//!
//! The footer becomes a tree of row groups, fields and chunks. A chunk with an offset index can be
//! refined into pages. Nothing here reads, schedules or caches.
//!
//! Format quirks:
//! - `ColumnPlan::dict` requires `page_encoding_stats` (or `encodings` on non-booleans) proving
//!   100% dictionary data pages (`chunk::is_all_dictionary_encoded`).
//! - `parquet-rs` 60.2 drops explicit `false` exactness flags on numeric stats, so row groups are
//!   decoded directly from Thrift bytes (`footer/groups.rs`).
//! - Old Arrow C++ (`parquet-cpp* <= 3.x.x`, PARQUET-1655) `BYTE_ARRAY`/`FIXED_LEN_BYTE_ARRAY`
//!   decimal bounds are ignored while keeping null counts (`metadata.rs`, `stats.rs`).
//! - Without `distinct_count`, string dictionary cardinality declines ambiguous sizes
//!   (`dictionary::Dictionary::estimated_distinct`).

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
#[doc(hidden)]
pub mod bench {
    pub use crate::pages::ParquetDictDecoder;
    pub use crate::pages::vortex_page::{ParquetPage, ParquetPageData};
    use vortex_array::{ArrayRef, dtype::DType};
    use vortex_buffer::BufferAllocatorRef;
    use vortex_error::VortexResult;
    use vortex_mask::Mask;

    /// The dictionary codes of the selected rows of a data page.
    pub fn codes(
        page: ParquetPageData,
        rows: &Mask,
        dtype: &DType,
        allocator: &BufferAllocatorRef,
    ) -> VortexResult<ArrayRef> {
        let mut codes = crate::dictionary::CodeRun::new(rows.true_count(), allocator);
        codes.append(&page.into_values(0..rows.len())?, Some(rows))?;
        codes.finish(dtype)
    }
}
pub use pages::{HybridRleDecoder, SparseChunkReader, decompress::FastPageDecompressor};
pub use shredded_pack::nested_pages;

use scandal::format::FileFormat;
use scandal::plan::{Cell, Plan, Span};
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
