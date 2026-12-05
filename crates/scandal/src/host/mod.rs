//! Host Query Engine Embedding Kit ($M \times N \to M + N$):
//! - [`DynamicFilter`]: Lock-free generation-stamped HashJoin runtime pushdown (`min`/`max` bounds,
//!   `InSet`, and split-block [`DynamicBloom`]) pruning remaining zones in 0 leaf I/O and tightening
//!   active chunk filters mid-scan with 0 contention and 0 restart.
//! - [`SharedIoPump`] & [`IoPumpMode`]: Multi-partition `IoScheduler` pump (`SharedRuntime` vs
//!   CPU-starvation-immune `DedicatedThread`) with RAII partition leases and [`IoPumpMetrics`] wake-lag diagnostics.
//! - `PartitionStream` (`#[cfg(feature = "arrow")]`): Zero-alloc-per-poll per-partition
//!   `futures::Stream<Item = VortexResult<RecordBatch>>` for DataFusion `ExecutionPlan::execute(partition)`.
//! - `RecordBatchStream` (`#[cfg(feature = "arrow")]`): Single-stream multi-worker async `RecordBatch` stream.
//! - `SyncPullScanner` (`#[cfg(feature = "arrow")]`): Synchronous pull-based `next_batch(&mut self)`
//!   (DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool and bounded memory.
//! - [`HostScanTelemetry`]: Unified CPU / I/O / frontier stall timings, static vs dynamic zone pruning
//!   counts, emitted rows, and early-cancellation flag.

pub mod dynamic_filter;
pub mod io_driver;
#[cfg(feature = "arrow")]
pub mod partition_stream;
pub mod shared_pump;
#[cfg(feature = "arrow")]
pub mod stream;
#[cfg(feature = "arrow")]
pub mod sync_scanner;
pub mod telemetry;
#[cfg(feature = "vortex-io")]
pub mod vortex_io;

pub use dynamic_filter::{
    DynamicBloom, DynamicColumnFilter, DynamicFilter, DynamicFilterSnapshot, DynamicRowPredicate,
    DynamicValue, HostDynamicExprSource,
};
pub use io_driver::{HostIoDriver, LocalFileDriver, MemoryObjectDriver, ObjectStoreDriver};
#[cfg(feature = "arrow")]
pub use partition_stream::{DynamicFilterSyncHook, PartitionStream};
pub use shared_pump::{IoPumpMetrics, IoPumpMode, SharedIoPump};
#[cfg(feature = "arrow")]
pub use stream::RecordBatchStream;
#[cfg(feature = "arrow")]
pub use sync_scanner::SyncPullScanner;
pub use telemetry::HostScanTelemetry;
#[cfg(feature = "vortex-io")]
pub use vortex_io::{SegmentSourceDriver, VortexReadAtDriver};
