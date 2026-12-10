//! Section 2B DataFusion 56 physical optimizer rules for `scandal-datafusion`:
//!
//! 1. [`ZonemapSortEliminationRule`] & [`ReverseScanRule`] (`sort_elim`): inspect `SortExec` (and
//!    `SortPreservingMergeExec`, including `fetch = Some(k)`) above [`ScandalExec`](crate::ScandalExec)
//!    and completely eliminate `SortExec` whenever file/zone `[min, max]` bounds are strictly
//!    non-overlapping and globally monotonic (`OrderMode::RowOrdered` or `OrderMode::Reverse`).
//! 2. [`TopKLateMaterializeProbeRule`] (`topk_probe`): rewrite wide-table `SortExec(fetch = Some(k))`
//!    over [`ScandalExec`](crate::ScandalExec) into a narrow Phase 1 key + `(file_id, row_idx)` scan
//!    followed by Phase 2 [`ScandalProbeHydrateExec`] (`Probe::Random` / `ProbeWave::RowIds`),
//!    skipping physical I/O and decoding on non-winning wide payload rows.
//! 3. [`RuntimeBloomFilterPushdown`] (`runtime_bloom`): forward discrete-set (`IN`-list) dynamic
//!    predicates and `HashJoinExec` build-side key sets into [`ScandalExec`](crate::ScandalExec)'s
//!    `EvidenceSource::eval_index` pipeline (Parquet Split-Block Bloom Filters & [`VortexZoneBloomIndex`],
//!    guarded by ScanDAL's two-factor Bloom I/O ROI gate) to prune dead RowGroups/zones mid-flight
//!    on non-monotonic join keys (UUIDs, hashes) where min-max prunes 0 zones.

pub mod runtime_bloom;
pub mod sort_elim;
pub mod topk_probe;
pub mod wave_topk;

use std::sync::Arc;

use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;

pub use runtime_bloom::{
    DEFAULT_RUNTIME_BLOOM_MAX_KEYS, RuntimeBloomAttachment, RuntimeBloomFilterPushdown,
    RuntimeBloomTelemetry, VortexZoneBloomIndex,
};
pub use sort_elim::{ReverseScanRule, ZonemapSortEliminationRule};
pub use topk_probe::{
    DEFAULT_TOPK_PROBE_MAX_FETCH, DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS, ScandalProbeHydrateExec,
    ScandalProbeHydrateTelemetry, TopKLateMaterializeProbeRule,
};
pub use wave_topk::{ScandalWaveTopKExec, WAVE_TOPK_MAX_FETCH, WaveTopKRule};

/// Returns the new DataFusion physical optimizer rules in canonical execution order:
/// 1. [`ZonemapSortEliminationRule`] (includes reverse-scan `OrderMode::Reverse` elimination first
///    so zero-sort ordered scans win over two-phase Top-K probe hydration whenever data is sorted!)
/// 2. [`ReverseScanRule`] (no-op if `ZonemapSortEliminationRule` already eliminated the sort; exposed
///    for standalone composition)
/// 3. [`TopKLateMaterializeProbeRule`] (rewrites remaining unsorted wide-table `TopK` scans into
///    two-phase `Probe::Random` hydration)
/// 4. [`RuntimeBloomFilterPushdown`] (wires runtime discrete-set & `HashJoinExec` build-side keys
///    into `EvidenceSource::eval_index`)
#[must_use]
pub fn scandal_new_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![
        Arc::new(WaveTopKRule::new()),
        Arc::new(ZonemapSortEliminationRule::new()),
        Arc::new(ReverseScanRule::new()),
        Arc::new(TopKLateMaterializeProbeRule::new()),
        Arc::new(RuntimeBloomFilterPushdown::new()),
    ]
}

/// Registers [`ZonemapSortEliminationRule`], [`ReverseScanRule`], [`TopKLateMaterializeProbeRule`],
/// and [`RuntimeBloomFilterPushdown`] onto a DataFusion [`SessionStateBuilder`].
///
/// - [`ZonemapSortEliminationRule`], [`ReverseScanRule`], and [`TopKLateMaterializeProbeRule`] run
///   immediately before `TopKZoneOrderRule` / `PushdownSort` / post-optimization `FilterPushdown`
///   so `ProjectionPushdown` and initial `FilterPushdown` have already narrowed scan projections,
///   while `FilterPushdown(post_optimization)` subsequently pushes `SortExec`'s Top-K
///   `DynamicFilterPhysicalExpr` into Phase 1 of [`TopKLateMaterializeProbeRule`].
/// - [`RuntimeBloomFilterPushdown`] runs after post-optimization `FilterPushdown` so both
///   `HashJoinExec`-attached `DynamicFilterPhysicalExpr`s and pushed `IN`-list predicates are
///   already visible on [`ScandalExec`](crate::ScandalExec).
#[must_use]
pub fn register_scandal_new_rules(mut builder: SessionStateBuilder) -> SessionStateBuilder {
    let mut base = builder.physical_optimizers().take().unwrap_or_default();

    let pre_sort_pos = base
        .rules
        .iter()
        .position(|r| r.name() == "scandal_topk_zone_order" || r.name() == "PushdownSort")
        .or_else(|| {
            base.rules
                .iter()
                .rposition(|r| r.name().eq_ignore_ascii_case("filter_pushdown"))
        })
        .unwrap_or(base.rules.len());

    let pre_sort_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = vec![
        Arc::new(WaveTopKRule::new()),
        Arc::new(ZonemapSortEliminationRule::new()),
        Arc::new(ReverseScanRule::new()),
        Arc::new(TopKLateMaterializeProbeRule::new()),
    ];
    base.rules
        .splice(pre_sort_pos..pre_sort_pos, pre_sort_rules);

    let post_filter_pos = base
        .rules
        .iter()
        .rposition(|r| r.name().eq_ignore_ascii_case("filter_pushdown"))
        .map_or(base.rules.len(), |idx| idx + 1);
    base.rules
        .insert(post_filter_pos, Arc::new(RuntimeBloomFilterPushdown::new()));

    builder.with_physical_optimizer_rules(base.rules)
}
