//! See ../step2.rs for the reader.

use tutorial_file_format::{
    Layout,
    Selection::{HighIds, Refunded},
};
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    Layout::Statistics.run(&[HighIds, Refunded])
}
