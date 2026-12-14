//! Host Request Engine Embedding Kit ($M \times N \to M + N$):
//! - [`SyncArrayScanner`]: Synchronous pull-based `next_array(&mut self)`
//!   (DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool and bounded memory.
//! - [`HostScanTelemetry`]: Unified static vs dynamic zone pruning counts, emitted rows, and
//!   early-cancellation flag.

pub mod io_driver;
mod issued;
pub mod sync_scanner;
pub mod telemetry;
#[cfg(feature = "vortex-io")]
pub mod vortex_io;

pub use io_driver::{HostIoBatchStream, HostIoDriver, LocalFileDriver, MemoryObjectDriver};
pub use issued::{IssuedReads, ReadCompletion};
pub use sync_scanner::SyncArrayScanner;
pub use telemetry::HostScanTelemetry;
#[cfg(feature = "vortex-io")]
pub use vortex_io::{SegmentSourceDriver, VortexReadAtDriver};
