//! DataFusion 56 integration for `scandal` over Vortex and Parquet.
//!
//! - [`ScandalTableProvider`]: DataFusion [`TableProvider`](datafusion::catalog::TableProvider)
//!   supporting single-file and multi-file Vortex and Parquet tables over local NVMe (`pread`
//!   [`LocalFileDriver`](scandal::host::LocalFileDriver)) or any `object_store::ObjectStore`
//!   ([`ObjectStoreDriver`](scandal::host::ObjectStoreDriver)).
//! - [`ScandalExec`]: Multi-partition DataFusion [`ExecutionPlan`](datafusion::physical_plan::ExecutionPlan)
//!   sharing a single `Arc<Scan>` + `Arc<SharedIoPump>` + `SegmentBudget` across all `P` DataFusion
//!   output partitions, absorbing static filters, `LIMIT` (`fetch`), and runtime `HashJoinExec` /
//!   `SortExec` `DynamicFilterPhysicalExpr` pushdown.
//! - [`expr`]: Logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//!   translation into `scandal::compile::PredicateExpr` and `scandal::host::DynamicFilter`.

pub mod exec;
pub mod expr;
#[cfg(feature = "iceberg")]
pub mod iceberg;
#[cfg(feature = "orc")]
pub mod orc;
pub mod provider;

pub use exec::{ScandalExec, ScandalExecTelemetry};
pub use expr::{
    TranslatedFilter, build_dynamic_filter_hook, contains_dynamic_filter,
    extract_dynamic_field_ids, remap_physical_expr_to_table, translate_logical_expr,
    translate_physical_expr,
};
#[cfg(feature = "iceberg")]
pub use iceberg::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};
#[cfg(feature = "orc")]
pub use orc::encode_orc_stripe_bytes;
pub use provider::{
    CachedFileMetadata, ScandalFormat, ScandalObjectEntry, ScandalPartition, ScandalStorage,
    ScandalTableConfig, ScandalTableProvider, default_scandal_session,
};
pub use scandal::host::{HostScanTelemetry, IoPumpMetrics, IoPumpMode};
