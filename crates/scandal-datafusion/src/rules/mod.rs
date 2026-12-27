//! DataFusion 56 physical optimizer rules for `scandal-datafusion`:
//!
//! - [`ScandalUnnestRule`] (`unnest`): fuses `UnnestExec` pipelines onto
//!   [`ScandalExec`](crate::ScandalExec) (`ScanEmit::Unnest` / `Emit::Unnest`).
//! - `SortedProbeJoinRule` (`probe`, `#[cfg(feature = "probe")]`): rewrites sorted semi/anti-joins
//!   onto `ScandalSortedProbeExec`.
//! - [`TopKLateMaterializeProbeRule`] (`topk_probe`): rewrites wide-table `SortExec(fetch = Some(k))`
//!   over [`ScandalExec`](crate::ScandalExec) into a narrow key + row-number scan followed by
//!   [`ScandalProbeHydrateExec`].
//! - [`TopKZoneOrderRule`] (`topk_zone_order`): requests promising-region visit priority beneath
//!   `SortExec(fetch = Some(k))`.
//! - [`RuntimeBloomFilterPushdown`] (`runtime_bloom`): marks scans with native filters for
//!   membership probes against Parquet Bloom filters and [`MembershipIndex`].
//! - [`NestedFieldProjectionRule`] (`nested_projection`): narrows nested `Struct` `FieldMask`s
//!   beneath `ProjectionExec` / `AggregateExec`.
//! - [`AggregatePushdownRule`] (`aggregate`): rewrites ungrouped aggregates onto
//!   [`ScandalExec`](crate::ScandalExec) (`ScanEmit::Aggregate`) and `DISTINCT` / `GROUP BY` onto
//!   `ScanEmit::GroupBy`.

pub mod aggregate;
mod fetch;
pub mod nested_projection;
#[cfg(feature = "probe")]
pub mod probe;
mod projection;
pub mod runtime_bloom;
mod sorted_input;
pub use projection::ScalarInputs;
pub mod topk_probe;
pub mod topk_zone_order;
pub mod unnest;

use std::any::Any;
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

#[cfg(feature = "parquet")]
pub use crate::{VortexZoneBloomIndex, ZoneBloomIndex};
pub use aggregate::AggregatePushdownRule;
pub use nested_projection::NestedFieldProjectionRule;
#[cfg(feature = "probe")]
pub use probe::SortedProbeJoinRule;
pub use runtime_bloom::{
    MembershipIndex, RuntimeBloomAttachment, RuntimeBloomFilterPushdown, RuntimeBloomTelemetry,
};
pub use topk_probe::{
    DEFAULT_TOPK_PROBE_MAX_FETCH, DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS, ScandalProbeHydrateExec,
    ScandalProbeHydrateTelemetry, TopKLateMaterializeProbeRule,
};
pub use topk_zone_order::TopKZoneOrderRule;
pub use unnest::ScandalUnnestRule;

/// Hardened, safe-by-default physical optimizer rule bundle for [`ScandalExec`](crate::ScandalExec).
///
/// Installs ScanDAL's format-agnostic rules in two coordinated phases around DataFusion's built-in
/// `PushdownSort` and `FilterPushdown(post_optimization)` passes:
/// 1. **Pre-`PushdownSort` / Pre-`FilterPushdown(Post)`**:
///    - [`ScandalUnnestRule`]: fuses `UnnestExec` pipelines into [`ScandalExec`](crate::ScandalExec)
///      (`ScanEmit::Unnest`) so `FilterPushdown(Post)` propagates upstream join dynamic filters onto
///      parent columns.
///    - `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`): rewrites sorted semi/anti-joins before
///      `PushdownSort` pushes `SortExec` into `HashJoinExec` children.
///    - [`TopKZoneOrderRule`]: requests best-first visits before `FilterPushdown(Post)` wires
///      `SortExec`'s TopK `DynamicFilterPhysicalExpr` onto [`ScandalExec`](crate::ScandalExec).
/// 2. **Post-`FilterPushdown(Post)`**:
///    - [`NestedFieldProjectionRule`]: narrows `Struct` `FieldMask`s after runtime dynamic filters
///      are attached to [`ScandalExec`](crate::ScandalExec).
///    - [`AggregatePushdownRule`]: rewrites ungrouped aggregates onto [`ScandalExec`](crate::ScandalExec)
///      (`ScanEmit::Aggregate`) and compressed `DISTINCT` / `GROUP BY` onto `ScanEmit::GroupBy`
///      after all static and dynamic filters have settled.
#[derive(Debug, Clone)]
pub struct ScandalOptimizerRules {
    enable_unnest_pushdown: bool,
    enable_nested_field_projection: bool,
    enable_topk_zone_order: bool,
    #[cfg(feature = "probe")]
    enable_sorted_probe_join: bool,
    enable_aggregate_pushdown: bool,
}

impl Default for ScandalOptimizerRules {
    fn default() -> Self {
        Self::new()
    }
}

impl ScandalOptimizerRules {
    /// Returns the hardened safe-by-default [`ScandalOptimizerRules`] bundle with all rules enabled.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            enable_unnest_pushdown: true,
            enable_nested_field_projection: true,
            enable_topk_zone_order: true,
            #[cfg(feature = "probe")]
            enable_sorted_probe_join: true,
            enable_aggregate_pushdown: true,
        }
    }

    /// Toggles [`ScandalUnnestRule`] (default: `true`).
    #[must_use]
    pub const fn with_unnest_pushdown(mut self, enabled: bool) -> Self {
        self.enable_unnest_pushdown = enabled;
        self
    }

    /// Toggles [`NestedFieldProjectionRule`] (default: `true`).
    #[must_use]
    pub const fn with_nested_field_projection(mut self, enabled: bool) -> Self {
        self.enable_nested_field_projection = enabled;
        self
    }

    /// Toggles [`TopKZoneOrderRule`] (default: `true`).
    #[must_use]
    pub const fn with_topk_zone_order(mut self, enabled: bool) -> Self {
        self.enable_topk_zone_order = enabled;
        self
    }

    /// Toggles `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`, default: `true`).
    #[cfg(feature = "probe")]
    #[must_use]
    pub const fn with_sorted_probe_join(mut self, enabled: bool) -> Self {
        self.enable_sorted_probe_join = enabled;
        self
    }

    /// Toggles [`AggregatePushdownRule`] (default: `true`).
    #[must_use]
    pub const fn with_aggregate_pushdown(mut self, enabled: bool) -> Self {
        self.enable_aggregate_pushdown = enabled;
        self
    }

    /// Returns the enabled rewrites in execution order. The list omits fetch guards.
    /// Use [`Self::install_into`] or [`Self::register`] to protect fused limits before
    /// both native filter pushdown phases.
    #[must_use]
    pub fn rules(&self) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        let mut out: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = Vec::with_capacity(5);
        if self.enable_unnest_pushdown {
            out.push(Arc::new(ScandalUnnestRule::new()));
        }
        #[cfg(feature = "probe")]
        if self.enable_sorted_probe_join {
            out.push(Arc::new(SortedProbeJoinRule::new()));
        }
        if self.enable_topk_zone_order {
            out.push(Arc::new(TopKZoneOrderRule::new()));
        }
        if self.enable_nested_field_projection {
            out.push(Arc::new(NestedFieldProjectionRule::new()));
        }
        if self.enable_aggregate_pushdown {
            out.push(Arc::new(AggregatePushdownRule::new()));
        }
        out.push(Arc::new(ScalarInputs(|plan| {
            plan.is::<crate::ScandalExec>()
        })));
        out
    }

    /// Installs the enabled rules onto `rules` at the exact pre/post `FilterPushdown` positions.
    pub fn install_into(&self, rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>) {
        install(rules, self.rules());
    }

    /// Registers all enabled rules onto a DataFusion [`SessionStateBuilder`].
    #[must_use]
    pub fn register(&self, builder: SessionStateBuilder) -> SessionStateBuilder {
        register(builder, self.rules())
    }
}

/// Returns the default Scandal rewrites without the phase-specific fetch guards.
/// Use [`register_scandal_rules`] or [`ScandalOptimizerRules::install_into`] to place
/// those guards before DataFusion pushes filters across fused limits.
#[must_use]
pub fn scandal_optimizer_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    ScandalOptimizerRules::default().rules()
}

/// Extension trait on DataFusion's [`SessionStateBuilder`] installing the safe-by-default
/// `scandal-datafusion` physical optimizer rules in canonical phase order.
pub trait SessionStateBuilderExt {
    /// Installs [`ScandalOptimizerRules::default()`] onto `self`.
    #[must_use]
    fn with_scandal_optimizer_rules(self) -> SessionStateBuilder;
}

impl SessionStateBuilderExt for SessionStateBuilder {
    fn with_scandal_optimizer_rules(self) -> SessionStateBuilder {
        ScandalOptimizerRules::default().register(self)
    }
}

/// Registers all hardened safe-by-default `scandal-datafusion` [`PhysicalOptimizerRule`]s onto a
/// DataFusion [`SessionStateBuilder`].
#[must_use]
pub fn register_scandal_rules(builder: SessionStateBuilder) -> SessionStateBuilder {
    ScandalOptimizerRules::default().register(builder)
}

/// Returns the new DataFusion physical optimizer rules in canonical execution order:
/// 1. [`TopKLateMaterializeProbeRule`] (rewrites unsorted wide-table `TopK` scans into
///    two-phase `RandomProbe` hydration)
/// 2. [`RuntimeBloomFilterPushdown`] marks scans with native filters for membership probes.
///
/// This list omits the fetch guards that must run before DataFusion pushes filters.
/// Use [`register_scandal_new_rules`] to install the rules and guards in their proper phases.
#[must_use]
pub fn scandal_new_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![
        Arc::new(TopKLateMaterializeProbeRule::new()),
        Arc::new(RuntimeBloomFilterPushdown::new()),
    ]
}

/// Registers [`TopKLateMaterializeProbeRule`] and [`RuntimeBloomFilterPushdown`] onto a DataFusion
/// [`SessionStateBuilder`].
#[must_use]
pub fn register_scandal_new_rules(builder: SessionStateBuilder) -> SessionStateBuilder {
    register(builder, scandal_new_rules())
}

pub(crate) fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

pub(crate) fn is_buffer(plan: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(plan.name(), "CooperativeExec" | "BufferExec")
}

pub(crate) fn peel_coop(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    while is_buffer(&cur) && cur.children().len() == 1 {
        let next = Arc::clone(cur.children()[0]);
        cur = next;
    }
    cur
}

pub(crate) const fn supports_minmax_or_count_col(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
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
    "scandal_topk_late_materialize_probe",
    "scandal_topk_zone_order",
];
const AFTER_FILTER: &[&str] = &[
    "scandal_runtime_bloom_filter_pushdown",
    "scandal_nested_field_projection",
    "scandal_aggregate_pushdown",
    "scandal_scalar_inputs",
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
