//! ScanDAL's C boundary. The two headers specify pointer validity and ownership.
#![allow(non_camel_case_types, reason = "C names match the public headers")]
#![allow(
    clippy::missing_safety_doc,
    reason = "The C headers document the shared safety contract"
)]
mod batch;
mod dynamic;
pub mod ffi;
mod format;
mod free;
#[cfg(feature = "gather")]
mod gather;
mod load;
mod merger;
mod plan;
mod query;
mod read;
mod resources;
mod scan;
mod session;
mod stats;
mod table;
mod types;

// Re-export the C symbols for Rust hosts and ABI tests.
pub use batch::*;
pub use dynamic::*;
pub use ffi::*;
pub use format::*;
pub use free::*;
#[cfg(feature = "gather")]
pub use gather::*;
pub use load::*;
pub use merger::*;
pub use plan::*;
pub use query::*;
pub use read::*;
pub use resources::*;
pub use scan::*;
pub use session::*;
pub use stats::*;
pub use table::*;
