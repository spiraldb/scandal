//! DataFusion 56 integration for `scandal` over any [`scandal::format::FileFormat`]: Vortex,
//! Parquet, Iceberg and DuckDB through [`formats`], or a caller's own.
//! For an application supplying its own formats or plans, depend on
//! [`scandal_datafusion_adapter`] directly. This distribution adds named
//! readers, a Bloom sidecar and upstream expression conversion.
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
//! - [`rules`] ([`ScandalOptimizerRules::default()`] / [`SessionStateBuilderExt::with_scandal_optimizer_rules`] /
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

mod dimensions;
mod expressions;
pub mod formats;
mod join_counts;
pub mod provider;
mod share;
mod sidecar;
pub mod table_function;

pub use dimensions::PushDownFilteredDimensions;
#[cfg(feature = "duckdb")]
pub use formats::{DuckDbPartitionEntry, IntoDuckDbObjects};
#[cfg(feature = "iceberg")]
pub use formats::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};
pub use formats::{ScandalFormat, ScandalPartition, TableFormat};
pub use join_counts::PreaggregateJoinCounts;
pub use provider::{
    ScandalTableConfig, ScandalTableProvider, default_scandal_session, new_scandal_session,
};
pub use scandal_datafusion_adapter::*;
#[cfg(feature = "iceberg")]
pub use scandal_iceberg::metadata::SnapshotSelector;
pub use share::{
    ReuseGroupedSums, ShareExistenceChecks, ShareFilteredAggregates, ShareGroupedAggregates,
};
pub use sidecar::{VortexZoneBloomIndex, ZoneBloomIndex};
pub use table_function::{ScandalTableFunction, register_scandal_table_functions};

pub mod rules {
    pub use crate::{VortexZoneBloomIndex, ZoneBloomIndex};
    pub use scandal_datafusion_adapter::rules::*;
    pub mod runtime_bloom {
        pub use crate::{VortexZoneBloomIndex, ZoneBloomIndex};
        pub use scandal_datafusion_adapter::rules::runtime_bloom::*;
    }
}
