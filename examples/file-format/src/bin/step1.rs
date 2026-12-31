//! See ../step1.rs for the reader.

use tutorial_file_format::{
    Layout,
    Selection::{All, HighIds, Refunded},
};
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    Layout::Plain.run(&[All, HighIds, Refunded])
}
