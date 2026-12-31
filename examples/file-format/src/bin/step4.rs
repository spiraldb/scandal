//! See ../step4.rs for the reader.

use tutorial_file_format::{
    Layout,
    Selection::{All, Refunded},
};
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    Layout::Paged.run(&[All, Refunded])
}
