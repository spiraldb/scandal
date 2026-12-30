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
    use crate::dictionary::CodeRun;
    use vortex_array::{ArrayRef, ExecutionCtx, dtype::DType};
    use vortex_error::VortexResult;
    use vortex_mask::Mask;

    pub fn projected_codes(
        pages: Vec<(ParquetPageData, Mask)>,
        dtype: &DType,
        ctx: &ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut run = CodeRun::new(
            pages.iter().map(|(_, m)| m.true_count()).sum(),
            true,
            ctx.allocator(),
        );
        for (page, mask) in pages {
            run.append(page.into_values(0..mask.len())?, mask)?;
        }
        run.finish(dtype)
    }

    pub use crate::pages::ParquetDictDecoder;
    pub use crate::pages::vortex_page::{ParquetPage, ParquetPageData};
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
