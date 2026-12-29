#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Lance files described for `scandal-next`.
//!
//! The footer, the metadata of each column and the chunk index of each page are cells. Pages become
//! leaves, refined to runs of chunks or rows. Lance's page schedulers and decoders are not used:
//! they are futures over its own I/O. What is used of Lance is its metadata parser and the
//! decompressors of single buffers, which are pure functions.

mod blob;
mod bridge;
pub use bridge::schema_dtype;
mod constant;
mod file;
mod full_zip;
mod mini_block;
mod nested;
mod page;
mod values;

use vortex_error::{VortexError, vortex_err};

pub use file::{open, open_tail};
use scandal_next::format::FileFormat;
use scandal_next::plan::{Cell, Plan, Span};
use std::sync::Arc;
use vortex_session::VortexSession;

#[derive(Debug, Clone, Copy)]
pub struct Lance;

impl FileFormat for Lance {
    fn name(&self) -> &str {
        "lance"
    }
    fn extensions(&self) -> &[&str] {
        &["lance"]
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        open_tail(tail, session)
    }
    fn dense(&self) -> bool {
        true
    }
}

fn external(error: impl std::fmt::Display) -> VortexError {
    vortex_err!("Lance: {error}")
}
