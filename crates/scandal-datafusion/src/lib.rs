//! DataFusion 56 integration for `scandal` over Vortex, Parquet, Iceberg, ORC, and DuckDB.
//!
//! - [`register_scandal_table_functions`]: `scandal_parquet(path)`, `scandal_vortex(path)` and
//!   (with the `duckdb` feature) `scandal_duckdb(path, table)` SQL table functions
//!   ([`ScandalTableFunction`]) over a file, directory or local glob on any registered object
//!   store, scanned as one concatenated table.
//! - [`ScandalTableProvider`]: DataFusion [`TableProvider`](datafusion::catalog::TableProvider)
//!   supporting single-file, multi-file, and lazy 1,000+-small-file tables over local NVMe (`pread`
//!   [`LocalFileDriver`](scandal::host::LocalFileDriver)) or any `object_store::ObjectStore`
//!   ([`ObjectStoreDriver`](scandal::host::ObjectStoreDriver)).
//! - [`ScandalExec`]: Multi-partition DataFusion [`ExecutionPlan`](datafusion::physical_plan::ExecutionPlan)
//!   sharing a single `Arc<Scan>` + `Arc<SharedIoPump>` + `SegmentBudget` across all `P` DataFusion
//!   output partitions, absorbing static filters, `LIMIT` (`fetch`), TopK zone ordering, and runtime
//!   `HashJoinExec` / `SortExec` `DynamicFilterPhysicalExpr` pushdown.
//! - [`optimizer`] ([`ScandalOptimizerRules::default()`] / [`SessionStateBuilderExt::with_scandal_optimizer_rules`] /
//!   [`register_scandal_rules`]): [`ScandalUnnestRule`] ([`ScandalUnnestExec`]),
//!   [`AggregatePushdownRule`] ([`ScandalAggExec`] & [`ScandalGroupByExec`]),
//!   [`NestedFieldProjectionRule`], [`TopKZoneOrderRule`], and (`#[cfg(feature = "probe")]`)
//!   `SortedProbeJoinRule` (`ScandalSortedProbeExec`).

pub mod agg_exec;
pub mod agg_pushdown;
pub mod date_trunc_agg;
#[cfg(feature = "duckdb")]
pub mod duckdb;
pub mod exact_index;
pub mod exec;
pub mod expr;
pub mod fused_agg;
mod group_by_exec;
#[cfg(feature = "iceberg")]
pub mod iceberg;
pub mod nested_proj;
pub mod optimizer;
#[cfg(feature = "orc")]
pub mod orc;
#[cfg(feature = "probe")]
pub mod probe_exec;
pub mod provider;
pub mod rules;
pub mod runtime;
pub mod table_function;
pub mod unnest;

pub use agg_exec::{ScandalAggExec, ScandalAggExpr, ScandalAggTelemetry};
#[cfg(feature = "duckdb")]
pub use duckdb::{DuckDbPartitionEntry, IntoDuckDbObjects};
pub use date_trunc_agg::ScandalDateTruncAggExec;
pub use exact_index::{ExactRowIndexProvider, FileManifestBounds, LazyFooterLoader};
pub use exec::{ScandalExec, ScandalExecTelemetry};
pub use expr::{
    PushedPredicate, TranslatedFilter, contains_dynamic_filter, extract_dynamic_field_ids,
    remap_physical_expr_to_table, translate_logical_expr, translate_physical_expr,
};
pub use fused_agg::{
    ScandalFusedAggRule, ScandalFusedDistinctExec, ScandalFusedEventHourExec,
    ScandalFusedTopKGroupMinExec, ScandalFusedTopKSpanExec,
};
pub use group_by_exec::ScandalGroupByExec;
#[cfg(feature = "iceberg")]
pub use iceberg::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};
#[cfg(feature = "probe")]
pub use optimizer::SortedProbeJoinRule;
pub use optimizer::{
    AggregatePushdownRule, NestedFieldProjectionRule, ScandalOptimizerRules,
    SessionStateBuilderExt, TopKZoneOrderRule, register_scandal_rules, scandal_optimizer_rules,
};
#[cfg(feature = "orc")]
pub use orc::encode_orc_stripe_bytes;
#[cfg(feature = "probe")]
pub use probe_exec::{ScandalSortedProbeExec, ScandalSortedProbeTelemetry};
pub use scandal_vortex::DecodedZoneStatsCache;
pub use provider::{
    CachedFileMetadata, ScandalFormat, ScandalObjectEntry, ScandalPartition, ScandalStorage,
    ScandalTableConfig, ScandalTableProvider, VortexZoneStatEntry, default_scandal_session,
    collect_vortex_zone_segment_ids, prefetch_vortex_cached_metadata, prefetch_vortex_segments_batch,
};
pub use rules::{
    ReverseScanRule, RuntimeBloomAttachment, RuntimeBloomFilterPushdown, RuntimeBloomTelemetry,
    ScandalProbeHydrateExec, ScandalProbeHydrateTelemetry, ScandalWaveTopKExec,
    TopKLateMaterializeProbeRule, WaveTopKRule,
    VortexZoneBloomIndex, ZonemapSortEliminationRule, register_scandal_new_rules,
    scandal_new_rules,
};
pub use runtime::DataFusionMemoryAccountant;
pub use scandal::host::{HostScanTelemetry, IoPumpMetrics};
pub use scandal::{HostMemoryAccountant, ScanKvCache, ScanRuntime, ScanRuntimeBuilder};
pub use table_function::{ScandalTableFunction, register_scandal_table_functions};
pub use unnest::{ScandalUnnestExec, ScandalUnnestRule};
