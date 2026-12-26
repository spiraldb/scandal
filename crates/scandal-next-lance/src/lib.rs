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
mod page;
mod nested;
mod values;

use vortex_error::{VortexError, vortex_err};

pub use file::{open, open_columns};

fn external(error: impl std::fmt::Display) -> VortexError {
    vortex_err!("Lance: {error}")
}
