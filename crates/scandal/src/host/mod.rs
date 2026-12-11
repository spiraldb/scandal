//! Host Query Engine Embedding Kit ($M \times N \to M + N$):
//! - [`SharedIoPump`]: Multi-partition `IoScheduler` pump on the host's Tokio runtime with RAII
//!   partition leases and [`IoPumpMetrics`] wake-lag diagnostics.
//! - `PartitionStream` (`#[cfg(feature = "arrow")]`): Zero-alloc-per-poll per-partition
//!   `futures::Stream<Item = VortexResult<RecordBatch>>` for DataFusion `ExecutionPlan::execute(partition)`.
//! - `RecordBatchStream` (`#[cfg(feature = "arrow")]`): Single-stream multi-worker async `RecordBatch` stream.
//! - `SyncPullScanner` (`#[cfg(feature = "arrow")]`): Synchronous pull-based `next_batch(&mut self)`
//!   (DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool and bounded memory.
//! - [`kv_cache::KvCacheConfig`]: Tiered KV cache configuration (memory, disk, object store).
//! - [`HostScanTelemetry`]: Unified static vs dynamic zone pruning counts, emitted rows, and
//!   early-cancellation flag.

pub mod io_driver;
pub mod kv_cache;
pub mod lease;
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

pub use io_driver::{
    HostIoBatchStream, HostIoDriver, LocalFileDriver, MemoryObjectDriver, ObjectStoreDriver,
};
pub use lease::{SharedScanLease, StreamLease};
#[cfg(feature = "arrow")]
pub use partition_stream::PartitionStream;
pub use shared_pump::{IoPumpMetrics, SharedIoPump};
#[cfg(feature = "arrow")]
pub use stream::RecordBatchStream;
#[cfg(feature = "arrow")]
pub use sync_scanner::SyncPullScanner;
pub use telemetry::HostScanTelemetry;
#[cfg(feature = "vortex-io")]
pub use vortex_io::{SegmentSourceDriver, VortexReadAtDriver};
