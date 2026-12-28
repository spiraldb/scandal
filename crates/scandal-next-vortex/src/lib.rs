//! Vortex files described for `scandal-next`.
//!
//! The layout tree becomes a plan node by node, when the scan visits it. Nothing here reads,
//! schedules or caches.

mod column;
mod file;
mod flat;
mod footer;
mod stats;

pub use file::{open, open_tail};

/// Where the writer puts buffers. One that lies elsewhere in memory is copied when it is decoded.
pub const ALIGNMENT: vortex_buffer::Alignment = vortex_buffer::Alignment::new(64);

use scandal_next::format::Format;

pub const FORMAT: Format = Format::new("vortex", &["vortex"], open_tail)
    .dense()
    .aligned(ALIGNMENT);
