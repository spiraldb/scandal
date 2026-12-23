//! Host Request Engine Embedding Kit ($M \times N \to M + N$):
//! - [`SyncArrayScanner`]: Synchronous pull-based `next_array(&mut self)`
//!   (DuckDB `TableFunction` / ClickHouse `ISource` shape) with explicit worker pool and bounded memory.
//! - [`HostScanTelemetry`]: Unified static vs dynamic zone pruning counts, emitted rows, and
//!   early-cancellation flag.
//!
//! [`SyncArrayScanner::try_new`] checks [`HostIoDriver::mode`]
//! before registering workers. A driver with only asynchronous transports
//! needs a host that independently drives reads, such as the Tokio pump.

use std::time::Instant;

/// A host can bracket synchronous work, including individual filters in a
/// fused task. Only elapsed nanoseconds enter the scan's observations.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HostSampler;

impl HostSampler {
    pub(crate) fn measure<T>(self, run: impl FnOnce() -> T) -> (T, u64) {
        let start = Instant::now();
        let result = run();
        (
            result,
            u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
        )
    }
}

pub mod io_driver;
mod issued;
#[cfg(feature = "probe")]
pub mod sync_prober;
pub mod sync_scanner;
pub mod telemetry;
#[cfg(feature = "vortex-io")]
pub mod vortex_io;

pub use io_driver::{HostIoDriver, IoDriverMode, LocalFileDriver, MemoryObjectDriver};
pub use issued::{IssuedReads, ReadCompletion};
#[cfg(feature = "probe")]
pub use sync_prober::SyncRandomProber;
pub use sync_scanner::SyncArrayScanner;
pub use telemetry::HostScanTelemetry;
#[cfg(feature = "vortex-io")]
pub use vortex_io::VortexReadAtDriver;
