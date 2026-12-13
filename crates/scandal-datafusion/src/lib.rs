//! DataFusion 56 integration for `scandal` over any [`scandal::format::FileFormat`]: Vortex,
//! Parquet, Iceberg and DuckDB through [`formats`], or a caller's own.
//! The opt-in `orc` feature allows registration of the private `SCORC001` fixture.
//! Apache ORC files are unsupported.
//!
//! - [`register_scandal_table_functions`]: `scandal_parquet(path)`, `scandal_vortex(path)` and
//!   (with the `duckdb` feature) `scandal_duckdb(path, table)` SQL table functions
//!   ([`ScandalTableFunction`]) over a file, directory or local glob on any registered object
//!   store, scanned as one concatenated table.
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
//! Reuse the table across concurrent queries with separate physical plans.
//! Reset a physical plan only after its previous execution has ended.

pub mod agg_exec;
pub mod agg_pushdown;
pub mod exec;
pub mod expr;
pub mod formats;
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
#[cfg(feature = "duckdb")]
pub use formats::{DuckDbPartitionEntry, IntoDuckDbObjects};
#[cfg(feature = "iceberg")]
pub use formats::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};
pub use formats::{ScandalFormat, ScandalPartition, TableFormat};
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
    ReverseScanRule, RuntimeBloomAttachment, RuntimeBloomFilterPushdown, RuntimeBloomTelemetry,
    ScandalProbeHydrateExec, ScandalProbeHydrateTelemetry, TopKLateMaterializeProbeRule,
    VortexZoneBloomIndex, ZonemapSortEliminationRule, register_scandal_new_rules,
    scandal_new_rules,
};
pub use runtime::DataFusionMemoryAccountant;
pub use scandal::host::HostScanTelemetry;
pub use scandal::{HostMemoryAccountant, ScanKvCache};
pub use table_function::{ScandalTableFunction, register_scandal_table_functions};
pub use unnest::{ScandalUnnestExec, ScandalUnnestRule};
