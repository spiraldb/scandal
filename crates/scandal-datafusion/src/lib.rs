//! DataFusion 56 integration for `scandal` over any [`scandal::format::FileFormat`]: Vortex,
//! Parquet, Iceberg and DuckDB through optional Cargo features (`parquet`, `vortex`, `duckdb`,
//! `iceberg`), or a caller's own format with `default-features = false`.
//!
//! - [`register_scandal_table_functions`]: registers `scandal_parquet(path)`, `scandal_vortex(path)`
//!   and `scandal_duckdb(path, table)` (each gated on its Cargo feature) over a file, directory or
//!   local glob on any registered object store, scanned as one concatenated table.
//! - [`ScandalTableProvider`]: DataFusion [`TableProvider`](datafusion::catalog::TableProvider)
//!   supporting single-file, multi-file, and lazy 1,000+-small-file tables over local NVMe (`pread`
//!   [`LocalFileDriver`](scandal::host::LocalFileDriver)) or any `object_store::ObjectStore`
//!   ([`ObjectStoreDriver`](scandal_tokio::ObjectStoreDriver)).
//! - [`ScandalExec`]: Unified multi-partition DataFusion leaf
//!   [`ExecutionPlan`](datafusion::physical_plan::ExecutionPlan) parameterized by [`ScanEmit`],
//!   sharing a single `Arc<Scan>` + `Arc<SharedIoPump>` + `SegmentBudget` across all `P` DataFusion
//!   output partitions for projected columns, computed projections, `UNNEST`, `GROUP BY`/`DISTINCT`,
//!   and scalar aggregates.
//! - [`rules`] ([`ScandalOptimizerRules::default()`] / [`SessionStateBuilderExt::with_scandal_optimizer_rules`] /
//!   [`register_scandal_rules`]): [`ScandalUnnestRule`], [`AggregatePushdownRule`],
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

pub mod convert;
mod dimensions;
pub mod exec;
pub mod expr;
pub mod formats;
mod join_counts;
#[cfg(feature = "probe")]
pub mod probe_exec;
pub mod provider;
pub mod rules;
pub mod runtime;
mod share;
#[cfg(feature = "parquet")]
mod sidecar;
pub mod table_function;

pub use dimensions::PushDownFilteredDimensions;
pub use exec::{
    AggregateEmit, GroupByEmit, ProjectEmit, ScanEmit, ScandalAggExpr, ScandalExec,
    ScandalExecTelemetry, UnnestEmit,
};
pub use expr::{
    PushedPredicate, TranslatedFilter, contains_dynamic_filter, extract_dynamic_field_ordinals,
    remap_physical_expr_to_table, translate_logical_expr, translate_physical_expr,
};
#[cfg(feature = "duckdb")]
pub use formats::{DuckDbPartitionEntry, IntoDuckDbObjects};
#[cfg(feature = "iceberg")]
pub use formats::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};
pub use formats::{ScandalFormat, ScandalPartition, TableFormat};
pub use join_counts::PreaggregateJoinCounts;
#[cfg(feature = "probe")]
pub use probe_exec::{ScandalSortedProbeExec, ScandalSortedProbeTelemetry};
pub use provider::{
    ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableProvider,
    default_scandal_session, new_scandal_session,
};
#[cfg(feature = "probe")]
pub use rules::SortedProbeJoinRule;
pub use rules::{
    AggregatePushdownRule, MembershipIndex, NestedFieldProjectionRule, RuntimeBloomAttachment,
    RuntimeBloomFilterPushdown, RuntimeBloomTelemetry, ScandalOptimizerRules,
    ScandalProbeHydrateExec, ScandalProbeHydrateTelemetry, ScandalUnnestRule,
    SessionStateBuilderExt, TopKLateMaterializeProbeRule, TopKZoneOrderRule,
    register_scandal_new_rules, register_scandal_rules, scandal_new_rules, scandal_optimizer_rules,
};
pub use runtime::DataFusionMemoryAccountant;
pub use scandal::host::HostScanTelemetry;
pub use scandal::{HostMemoryAccountant, ScanKvCache};
#[cfg(feature = "iceberg")]
pub use scandal_iceberg::metadata::SnapshotSelector;
pub use share::{
    ReuseGroupedSums, ShareExistenceChecks, ShareFilteredAggregates, ShareGroupedAggregates,
};
#[cfg(feature = "parquet")]
pub use sidecar::{VortexZoneBloomIndex, ZoneBloomIndex};
pub use table_function::{FileArguments, ScandalTableFunction, register_scandal_table_functions};
