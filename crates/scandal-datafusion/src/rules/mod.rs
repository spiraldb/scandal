//! Section 2B DataFusion 56 physical optimizer rules for `scandal-datafusion`:
//!
//! 1. [`ZonemapSortEliminationRule`] & [`ReverseScanRule`] (`sort_elim`): inspect `SortExec` (and
//!    `SortPreservingMergeExec`, including `fetch = Some(k)`) above [`ScandalExec`](crate::ScandalExec)
//!    and completely eliminate `SortExec` whenever file/zone `[min, max]` bounds are strictly
//!    non-overlapping and globally monotonic (`ScanOrder::RowOrdered` or `ScanOrder::Reverse`).
//! 2. [`TopKLateMaterializeProbeRule`] (`topk_probe`): rewrite wide-table `SortExec(fetch = Some(k))`
//!    over [`ScandalExec`](crate::ScandalExec) into a narrow Phase 1 key + row number scan
//!    followed by Phase 2 [`ScandalProbeHydrateExec`] (`RandomProbe` / `RandomProbeWave::RowIds`),
//!    skipping physical I/O and decoding on non-winning wide payload rows.
//! 3. [`RuntimeBloomFilterPushdown`] marks scans with existing native DataFusion filters
//!    for membership probes against Parquet bloom filters and [`VortexZoneBloomIndex`].

mod fetch;
pub mod runtime_bloom;
pub mod sort_elim;
mod sorted_input;
pub mod topk_probe;
mod zone_order;

use std::sync::Arc;

use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

pub use runtime_bloom::{
    RuntimeBloomAttachment, RuntimeBloomFilterPushdown, RuntimeBloomTelemetry, VortexZoneBloomIndex,
};
pub use sort_elim::{ReverseScanRule, ZonemapSortEliminationRule};
pub use topk_probe::{
    DEFAULT_TOPK_PROBE_MAX_FETCH, DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS, ScandalProbeHydrateExec,
    ScandalProbeHydrateTelemetry, TopKLateMaterializeProbeRule,
};

/// Returns the new DataFusion physical optimizer rules in canonical execution order:
/// 1. [`ZonemapSortEliminationRule`] (includes reverse-scan `ScanOrder::Reverse` elimination first
///    so zero-sort ordered scans win over two-phase Top-K probe hydration whenever data is sorted!)
/// 2. [`ReverseScanRule`] (no-op if `ZonemapSortEliminationRule` already eliminated the sort; exposed
///    for standalone composition)
/// 3. [`TopKLateMaterializeProbeRule`] (rewrites remaining unsorted wide-table `TopK` scans into
///    two-phase `RandomProbe` hydration)
/// 4. [`RuntimeBloomFilterPushdown`] marks scans with native filters for membership probes.
///
/// This list omits the fetch guards that must run before DataFusion pushes filters.
/// Use [`register_scandal_new_rules`] to install the rules and guards in their proper phases.
#[must_use]
pub fn scandal_new_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![
        Arc::new(ZonemapSortEliminationRule::new()),
        Arc::new(ReverseScanRule::new()),
        Arc::new(TopKLateMaterializeProbeRule::new()),
        Arc::new(RuntimeBloomFilterPushdown::new()),
    ]
}

/// Registers [`ZonemapSortEliminationRule`], [`ReverseScanRule`], [`TopKLateMaterializeProbeRule`],
/// and [`RuntimeBloomFilterPushdown`] onto a DataFusion [`SessionStateBuilder`].
///
/// The installer protects fused limits before both native filter pushdown phases.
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
pub fn register_scandal_new_rules(builder: SessionStateBuilder) -> SessionStateBuilder {
    register(builder, scandal_new_rules())
}

// Without a merge the partitioning is observable. A local cap k can
// contribute k rows per partition unless the merge needs at most k in total.
pub(crate) fn has_global_sort_prefix(
    sort: &SortExec,
    merge: Option<&SortPreservingMergeExec>,
) -> bool {
    sort.properties().partitioning.partition_count() == 1
        || merge.is_some_and(|merge| {
            sort.fetch()
                .is_none_or(|local| merge.fetch().is_some_and(|global| global <= local))
        })
}

type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

pub(crate) fn register(
    mut builder: SessionStateBuilder,
    additions: Vec<Rule>,
) -> SessionStateBuilder {
    // Mirror SessionStateBuilder::build, which appends individually queued
    // optimizer rules after the base pipeline. Both can push filters.
    let mut rules = builder
        .physical_optimizers()
        .take()
        .unwrap_or_default()
        .rules;
    rules.extend(
        builder
            .physical_optimizer_rules()
            .take()
            .into_iter()
            .flatten(),
    );
    install(&mut rules, additions);
    builder.with_physical_optimizer_rules(rules)
}

// Both installers share one phase order, including when called in reverse or repeatedly.
const BEFORE_SORT: &[&str] = &[
    "scandal_unnest_pushdown",
    "scandal_sorted_probe_join",
    "scandal_zonemap_sort_elimination",
    "scandal_reverse_scan",
    "scandal_topk_late_materialize_probe",
    "scandal_topk_zone_order",
];
const AFTER_FILTER: &[&str] = &[
    "scandal_runtime_bloom_filter_pushdown",
    "scandal_nested_field_projection",
    "scandal_aggregate_pushdown",
];

pub(crate) fn install(rules: &mut Vec<Rule>, additions: Vec<Rule>) {
    let mut before_sort = vec![None; BEFORE_SORT.len()];
    let mut after_filter = vec![None; AFTER_FILTER.len()];
    for rule in std::mem::take(rules).into_iter().chain(additions) {
        let name = rule.name();
        if let Some(i) = BEFORE_SORT.iter().position(|&n| n == name) {
            before_sort[i].get_or_insert(rule);
        } else if let Some(i) = AFTER_FILTER.iter().position(|&n| n == name) {
            after_filter[i].get_or_insert(rule);
        } else if name != fetch::RestoreFetch.name() {
            if matches!(name, "FilterPushdown" | "FilterPushdown(Post)") {
                rules.push(Arc::new(fetch::RestoreFetch));
            }
            rules.push(rule);
        }
    }

    // Protect the prefix before our sort rules inspect wrappers as well.
    // Custom pipelines can fuse another fetch between here and the post pass.
    let before = rules
        .iter()
        .position(|rule| matches!(rule.name(), "PushdownSort" | "FilterPushdown(Post)"))
        .unwrap_or(rules.len());
    let guarded = before != 0 && rules[before - 1].name() == fetch::RestoreFetch.name();
    if !guarded {
        rules.insert(before, Arc::new(fetch::RestoreFetch));
    }
    let position = before + usize::from(!guarded);
    rules.splice(position..position, before_sort.into_iter().flatten());
    let after = rules
        .iter()
        .rposition(|rule| rule.name() == "FilterPushdown(Post)")
        .map_or(rules.len(), |idx| idx + 1);
    rules.splice(after..after, after_filter.into_iter().flatten());
}
