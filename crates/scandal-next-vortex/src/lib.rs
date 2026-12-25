//! Vortex files described for `scandal-next`.
//!
//! The layout tree becomes a plan node by node, when the scan visits it. Nothing here reads,
//! schedules or caches.

mod column;
mod file;
mod flat;
mod stats;

pub use file::open;
