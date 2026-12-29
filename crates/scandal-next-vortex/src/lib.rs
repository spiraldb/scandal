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

use scandal_next::format::FileFormat;
use scandal_next::plan::{Cell, Plan, Span};
use std::sync::Arc;
use vortex_session::VortexSession;

#[derive(Debug, Clone, Copy)]
pub struct Vortex;

impl FileFormat for Vortex {
    fn name(&self) -> &str {
        "vortex"
    }
    fn extensions(&self) -> &[&str] {
        &["vortex"]
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        open_tail(tail, session)
    }
    fn dense(&self) -> bool {
        true
    }
    fn alignment(&self) -> vortex_buffer::Alignment {
        ALIGNMENT
    }
}
