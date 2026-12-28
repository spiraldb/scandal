//! Vortex files described for `scandal-next`.
//!
//! The layout tree becomes a plan node by node, when the scan visits it. Nothing here reads,
//! schedules or caches.

mod column;
mod file;
mod footer;
mod flat;
mod stats;

pub use file::{open, open_tail};

/// Where the writer puts buffers. One that lies elsewhere in memory is copied when it is decoded.
pub const ALIGNMENT: vortex_buffer::Alignment = vortex_buffer::Alignment::new(64);
