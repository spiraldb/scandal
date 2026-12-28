#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::panic,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Parquet columns described for `scandal-next`.
//!
//! The footer becomes a tree of row groups, fields and chunks. A chunk with an offset index can be
//! refined into pages. Nothing here reads, schedules or caches.

mod chunk;
mod dictionary;
mod file;
mod footer;
pub mod levels;
mod nested;
mod pages;
mod stats;

pub use file::File;
pub use footer::{open, open_projected, open_tail, open_tail_with, open_with};

use scandal_next::format::{Format, register};

register! {
    Format {
        dense: true,
        ..Format::new("parquet", &["parquet"], |tail, session, _| open_tail(tail, session))
    }
}
