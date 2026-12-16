// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Vortex file and layout lowering into `scandal::Plan`.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::if_then_some_else_none,
    clippy::inline_always,
    clippy::manual_assert,
    clippy::manual_is_variant_and,
    clippy::many_single_char_names,
    clippy::or_fun_call,
    clippy::panic,
    clippy::redundant_clone,
    clippy::ref_option,
    clippy::same_name_method,
    clippy::unwrap_in_result,
    clippy::unwrap_used,
    clippy::use_debug,
    let_underscore_drop,
    unused_qualifications
)]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::int_plus_one,
        clippy::tests_outside_test_module
    )
)]

mod builder;
pub mod data_source;
mod dict;
pub mod field_source;
pub mod format;
pub mod leaf;
pub mod list_pack;
mod lowerer;
#[cfg(feature = "merge")]
pub mod merge;
#[cfg(any(feature = "probe", feature = "merge"))]
pub mod ordered;
#[cfg(feature = "merge")]
pub mod passthrough_writer;
pub mod query_plan;
pub mod registry;
#[cfg(feature = "probe")]
pub mod sorted_probe;
mod splits;
pub mod stats;
#[cfg(test)]
mod tests;
pub mod variant;

/// Cached static [`vortex_layout::LayoutId`]s so hot layout checks never acquire the global string interner lock.
pub(crate) mod layout_ids {
    use vortex_layout::LayoutId;
    use vortex_session::registry::CachedId;

    pub(crate) fn flat() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.flat");
        *ID
    }
    pub(crate) fn struct_() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.struct");
        *ID
    }
    pub(crate) fn chunked() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.chunked");
        *ID
    }
    pub(crate) fn dict() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.dict");
        *ID
    }
    pub(crate) fn zoned() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.zoned");
        *ID
    }
    pub(crate) fn stats() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.stats");
        *ID
    }
    pub(crate) fn indexed() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.indexed");
        *ID
    }
    pub(crate) fn list() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.list");
        *ID
    }
    pub(crate) fn listview() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.listview");
        *ID
    }
}

pub(crate) use builder::UnreachableSegmentSource;
#[cfg(test)]
pub(crate) use builder::VortexPlanBuilder;
pub use builder::open_footer_sans_io;
#[cfg(any(feature = "probe", feature = "merge"))]
pub use builder::run::VortexRun;
pub use data_source::{ScandalDataSource, VortexFileEntry};
pub use dict::DictLowerer;
pub use field_source::VortexFieldSource;
pub use format::{VortexFileNode, VortexFormat};
pub use leaf::{FlatLowerer, VortexFlatLeaf};
pub use list_pack::{ListLowerer, ListViewLowerer};
pub use lowerer::{ChunkedLowerer, IndexedLowerer, StructLowerer};
#[cfg(feature = "merge")]
pub use merge::{VortexCompositeMergeExt, VortexMergeExt};
#[cfg(any(feature = "probe", feature = "merge"))]
pub use ordered::{PendingVortexZoneRead, VortexKeySpans, VortexZoneMetaSpec};
#[cfg(feature = "merge")]
pub use passthrough_writer::{
    PassthroughWriteResult, PassthroughWriteStats, VortexPassthroughWriter,
};
pub use query_plan::{
    VortexLazyTableFile, WindowSelection, builtin_lowerer_registry, window_selection,
};
pub use registry::{
    DEFAULT_PINNED_DECODED_BUDGET_BYTES, DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES,
    DecodedSegmentCache, DecodedZoneStatsCache, DictCacheKey, VortexLayoutLowerer, VortexLowerCx,
    VortexLowererRegistry, VortexSharedState,
};
#[cfg(feature = "probe")]
pub use sorted_probe::{VortexCompositeSortedProbeExt, VortexSortedProbeExt};
pub use splits::{natural_chunk_boundaries, natural_chunk_boundaries_with_masks};
pub use stats::{
    LegacyStatsLowerer, VortexFileZoneSource, VortexZonePruner, VortexZoneSource, ZonedLowerer,
};
#[cfg(test)]
pub(crate) use tests::ObjectStoreIoPump;
pub use variant::VortexVariantProjector;

/// Default target rows per morsel when partitioning multi-block Vortex `StructLayout`s (`16,384` rows = 2 zones).
pub use scandal::kernel::morsel::DEFAULT_CHUNK_ROWS as DEFAULT_VORTEX_MORSEL_ROWS;

/// Default maximum rows per natural split window (`100,000` rows, matching `vortex-layout`'s
/// `IDEAL_SPLIT_SIZE` so `131,072`-row chunks sub-split cleanly into `2 x 65,536` rows).
pub use scandal::kernel::morsel::DEFAULT_MAX_MORSEL_ROWS;

/// Minimum span ending at a partial-column ("soft") chunk boundary (`8,192` rows = 1 Vortex zone,
/// matching `vortex-layout`'s `DEFAULT_MIN_SPLIT_ROWS`); narrower soft slivers merge into neighbors.
pub use scandal::kernel::morsel::DEFAULT_MIN_MORSEL_ROWS;

/// Default initial tail read size on high-TTFB cloud object storage (`1 MiB`), matching upstream
/// `vortex-file` so sub-1-MiB files resolve in 1 RTT (`0` data GETs) and wide 1,000-column
/// footers never pay a second `NeedMoreData` RTT.
pub const OBJECT_STORE_INITIAL_READ_SIZE: u32 = 1 << 20;
