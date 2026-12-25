//! Tokio runtime and `object_store` host bindings for `scandal`.
//!
//! Attach a row-producing scan with [`ScanArrayStream::try_new`] or transfer
//! a reserved consumer with [`ScanArrayStream::from_lease`]. Both use the
//! bound output schema, including scalar partials, and require the pump to
//! service the scan's own scheduler. For worker-local scalar accumulators,
//! use [`SharedIoPump::drive_aggregate`] on that same pump.

#[cfg(feature = "arrow")]
pub mod arrow_export;
pub mod device;
pub mod object_store_driver;
#[cfg(test)]
mod participation;
pub mod runtime;
pub mod shared_pump;
pub mod stream;

pub use object_store_driver::ObjectStoreDriver;
pub use runtime::{RuntimeIoRouter, RuntimePumpGuard, ScanRuntime, ScanRuntimeBuilder};
pub use shared_pump::{IoPumpMetrics, SharedIoPump};
pub use stream::ScanArrayStream;
