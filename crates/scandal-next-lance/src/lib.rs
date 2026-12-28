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

mod constant;
mod file;
mod full_zip;
mod mini_block;
mod nested;
mod page;
mod values;

use vortex_error::{VortexError, vortex_err};

pub use file::{open, open_tail};
use scandal_next::format::{Format, register};

register! {
    Format {
        dense: true,
        ..Format::new("lance", &["lance"], |tail, session, _| open_tail(tail, session))
    }
}

fn external(error: impl std::fmt::Display) -> VortexError {
    vortex_err!("Lance: {error}")
}
