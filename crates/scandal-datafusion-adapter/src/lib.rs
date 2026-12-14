//! DataFusion execution over Scandal plans and configured file readers.
//! Applications supply reader construction and SQL registration policy.
//!
//! - For a single execution use [`ScandalTableProvider::try_from_plan`].
//!   A native DataFusion [`TableFunctionImpl`](datafusion::catalog::TableFunctionImpl)
//!   can bind arbitrary arguments and return a fresh root for each call.
//! - For reusable metadata use [`ScandalTableProvider::try_from_reusable_plan`]
//!   with the storage snapshot that supplied its descriptors. A memory-only
//!   provider can pass [`ScandalStorage::empty`].
//! - For files register a [`ScandalTableFunction`] with a configured reader or
//!   [`ScandalTableFunction::with_factory`]. Files in a single listing share a
//!   scan. [`ScandalTableProvider::try_from_partition_files`] accepts a separate
//!   configured reader for every object.
//!
//! Reader options can change the meaning of the same bytes. Share only
//! binding-independent metadata under a physical object identity. Keep derived
//! metadata on the returned node or include the full binding in its cache key.
//! The default converter pushes supported comparisons and membership predicates.
//! Additional expression and projection support can be installed via [`convert`].
//!
//! - [`ScandalTableProvider`]: DataFusion [`TableProvider`](datafusion::catalog::TableProvider)
//!   supporting single-file, multi-file, and lazy 1,000+-small-file tables over local NVMe (`pread`
//!   [`LocalFileDriver`](scandal::host::LocalFileDriver)) or any `object_store::ObjectStore`
//!   ([`ObjectStoreDriver`](scandal_tokio::ObjectStoreDriver)).
//! - [`ScandalExec`]: Multi-partition DataFusion [`ExecutionPlan`](datafusion::physical_plan::ExecutionPlan)
//!   sharing a single `Arc<Scan>` + `Arc<SharedIoPump>` + `SegmentBudget` across all `P` DataFusion
//!   output partitions, absorbing static filters, `LIMIT` (`fetch`), TopK zone ordering, and runtime
//!   `HashJoinExec` / `SortExec` `DynamicFilterPhysicalExpr` pushdown.
//! - [`optimizer`] ([`ScandalOptimizerRules::default()`] / [`SessionStateBuilderExt::with_scandal_optimizer_rules`] /
//!   [`register_scandal_rules`]): [`ScandalUnnestRule`] ([`ScandalUnnestExec`]),
//!   [`AggregatePushdownRule`] ([`ScandalAggExec`] & [`ScandalGroupByExec`]),
//!   [`NestedFieldProjectionRule`], [`TopKZoneOrderRule`], and (`#[cfg(feature = "probe")]`)
//!   `SortedProbeJoinRule` (`ScandalSortedProbeExec`).
//!
//! Install rules with [`register_scandal_rules`] or [`register_scandal_new_rules`]
//! to protect fused limits before DataFusion's filter pushdown passes. Adding
//! individual rules after those passes cannot undo a predicate that already
//! crossed a limit. DataFusion owns join filter publication and its key budget.
//! DataFusion 56 defaults to 150 distinct keys and 128 KiB. Adjust
//! `datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values` and
//! `datafusion.optimizer.hash_join_inlist_pushdown_max_size` to make larger
//! build sets available to Bloom indexes. An opaque hash lookup can filter
//! rows but cannot supply keys for index probes.
//!
//! Register Scandal after configuring custom optimizer passes so the
//! installers can protect every native pushdown phase.
//!
//! Reuse restartable tables across concurrent queries with separate physical plans.
//! Reset a physical plan only after its previous execution has ended.

pub mod agg_exec;
pub mod agg_pushdown;
pub mod convert;
pub mod exec;
pub mod expr;
pub mod group_by_exec;
pub mod nested_proj;
pub mod optimizer;
#[cfg(feature = "probe")]
pub mod probe_exec;
pub mod provider;
pub mod rules;
pub mod runtime;
pub mod table_function;
pub mod unnest;

pub use agg_exec::{ScandalAggExec, ScandalAggExpr, ScandalAggTelemetry};
pub use exec::{ScandalExec, ScandalExecTelemetry};
pub use expr::{
    PushedPredicate, TranslatedFilter, contains_dynamic_filter, extract_dynamic_field_ids,
    remap_physical_expr_to_table, translate_logical_expr, translate_physical_expr,
};
pub use group_by_exec::ScandalGroupByExec;
#[cfg(feature = "probe")]
pub use optimizer::SortedProbeJoinRule;
pub use optimizer::{
    AggregatePushdownRule, NestedFieldProjectionRule, ScandalOptimizerRules,
    SessionStateBuilderExt, TopKZoneOrderRule, register_scandal_rules, scandal_optimizer_rules,
};
#[cfg(feature = "probe")]
pub use probe_exec::{ScandalSortedProbeExec, ScandalSortedProbeTelemetry};
pub use provider::{
    ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider,
    default_scandal_session,
};
pub use rules::{
    MembershipIndex, ReverseScanRule, RuntimeBloomAttachment, RuntimeBloomFilterPushdown,
    RuntimeBloomTelemetry, ScandalProbeHydrateExec, ScandalProbeHydrateTelemetry,
    TopKLateMaterializeProbeRule, ZonemapSortEliminationRule, register_scandal_new_rules,
    scandal_new_rules,
};
pub use runtime::DataFusionMemoryAccountant;
pub use scandal::host::HostScanTelemetry;
pub use scandal::{HostMemoryAccountant, ScanKvCache};
pub use table_function::{FileArguments, ScandalTableFunction};
pub use unnest::{ScandalUnnestExec, ScandalUnnestRule};
