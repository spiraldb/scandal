//! Host Query Engine Embedding Kit ($M \times N \to M + N$):
//! - [`DynamicFilter`]: Lock-free generation-stamped HashJoin runtime pushdown (`min`/`max` bounds,
//!   `InSet`, and split-block [`DynamicBloom`]) pruning remaining zones in 0 leaf I/O and tightening
//!   active chunk filters mid-scan with 0 contention and 0 restart.
//! - [`RecordBatchStream`] (`#[cfg(feature = "parquet")]`): Async `futures::Stream<Item = VortexResult<RecordBatch>>`
//!   (DataFusion `SendableRecordBatchStream` shape) over any heterogeneous `Scan`.
//! - [`SyncPullScanner`] (`#[cfg(feature = "parquet")]`): Synchronous pull-based `next_batch(&mut self)`
//!   (DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool and bounded memory.
//! - [`HostScanTelemetry`]: Unified CPU / I/O / frontier stall timings, static vs dynamic zone pruning
//!   counts, emitted rows, and early-cancellation flag.

pub mod dynamic_filter;
pub mod io_driver;
#[cfg(feature = "parquet")]
pub mod stream;
#[cfg(feature = "parquet")]
pub mod sync_scanner;
pub mod telemetry;
#[cfg(feature = "vortex")]
pub mod vortex_zones;

pub use dynamic_filter::{
    DynamicBloom, DynamicColumnFilter, DynamicFilter, DynamicFilterSnapshot, DynamicValue,
};
pub use io_driver::{HostIoDriver, MemoryObjectDriver, ObjectStoreDriver};
#[cfg(feature = "parquet")]
pub use stream::RecordBatchStream;
#[cfg(feature = "parquet")]
pub use sync_scanner::SyncPullScanner;
pub use telemetry::HostScanTelemetry;
#[cfg(feature = "vortex")]
pub use vortex_zones::VortexDynamicZones;
