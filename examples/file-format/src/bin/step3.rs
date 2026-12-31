//! See ../step3.rs for the reader.

use tutorial_file_format::{
    Layout,
    Selection::{HighIds, Refunded},
};
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    Layout::Dictionary.run(&[Refunded, HighIds])
}
