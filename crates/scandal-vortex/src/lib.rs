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
pub mod field_table;
pub mod leaf;
pub mod list_pack;
mod lowerer;
#[cfg(feature = "merge")]
pub mod merge;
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
    pub(crate) fn zoned_v2() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.zoned.v2");
        *ID
    }
    pub(crate) fn file_stats() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.file_stats");
        *ID
    }
    pub(crate) fn variant() -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.variant");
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
pub use builder::{VortexPlanBuilder, open_footer_sans_io};
pub use data_source::{ScanV3ArrayStream, SharedIoPoller, VortexV3DataSource, VortexV3FileEntry};
pub use dict::DictLowerer;
pub use field_table::VortexFieldTable;
pub use leaf::{FlatLowerer, VortexFlatLeaf};
pub use list_pack::{ListLowerer, ListViewLowerer};
pub use lowerer::{ChunkedLowerer, IndexedLowerer, StructLowerer};
#[cfg(feature = "merge")]
pub use merge::{VortexCompositeMergeExt, VortexMergeExt, VortexMergeRun};
#[cfg(feature = "merge")]
pub use passthrough_writer::{
    PassthroughRunSource, PassthroughWriteResult, PassthroughWriteStats, VortexPassthroughWriter,
};
pub use query_plan::{
    DEFAULT_QUERY_PLAN_CACHE_CAPACITY, SelectionDeletes, VortexLazyTableFile, VortexQueryPlan,
    VortexQueryPlanCache, builtin_lowerer_registry, selection_to_deletes,
};
pub use registry::{
    DEFAULT_PINNED_DECODED_BUDGET_BYTES, DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES,
    DecodedSegmentCache, DecodedZoneStatsCache, DictCacheKey, VortexLayoutLowerer, VortexLowerCx,
    VortexLowererRegistry, VortexSharedState,
};
pub use scandal::{ScanQuery, ScanQuery as VortexScanQuery};
#[cfg(feature = "probe")]
pub use sorted_probe::{
    VortexCompositeSortedProbeExt, VortexSemiJoinZones, VortexSortedProbeExt, VortexZoneMetaFetch,
    VortexZoneMetaSpec,
};
pub use splits::{natural_chunk_boundaries, natural_chunk_boundaries_with_masks};
pub use stats::{
    FileStatsLowerer, LegacyStatsLowerer, VortexFileStatsSource, VortexFileZoneSource,
    VortexZonePruner, VortexZoneSource, ZonedLowerer, ZonedV2Lowerer,
};
#[cfg(test)]
pub(crate) use tests::ObjectStoreIoPump;
pub use variant::{
    PromotedVariantField, VariantGetTarget, VariantLowerer, VortexVariantNestedNode,
    VortexVariantProjector, collect_promoted_variant_targets,
    collect_promoted_variant_targets_unbound, resolve_complete_shredded_leaf,
    rewrite_bound_expr_with_promoted_variants, rewrite_expr_with_promoted_variants, try_promote_shredded_variants,
};

/// Default target rows per morsel when partitioning multi-block Vortex `StructLayout`s (`16,384` rows = 2 zones).
pub const DEFAULT_VORTEX_MORSEL_ROWS: u64 = 16_384;

/// Default maximum rows per natural split window (`100,000` rows, matching `vortex-layout`'s
/// `IDEAL_SPLIT_SIZE` so `131,072`-row chunks sub-split cleanly into `2 x 65,536` rows).
pub const DEFAULT_MAX_MORSEL_ROWS: u64 = 100_000;

/// Minimum span ending at a partial-column ("soft") chunk boundary (`8,192` rows = 1 Vortex zone,
/// matching `vortex-layout`'s `DEFAULT_MIN_SPLIT_ROWS`); narrower soft slivers merge into neighbors.
pub const DEFAULT_MIN_MORSEL_ROWS: u64 = 8_192;

/// Default initial tail read size on high-TTFB cloud object storage (`1 MiB`), matching upstream
/// `vortex-file` so sub-1-MiB files resolve in 1 RTT (`0` data GETs) and wide 1,000-column
/// footers never pay a second `NeedMoreData` RTT.
pub const OBJECT_STORE_INITIAL_READ_SIZE: u32 = 1 << 20;
