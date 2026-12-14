pub mod artifacts;
mod common;
pub use common::*;
pub mod coverage;
mod evidence;
#[cfg(test)]
mod evidence_tests;
pub mod generate;
pub mod host;
mod layout;
pub mod operation;
pub mod oracle;
pub mod replay;

impl From<vortex_error::VortexError> for Finding {
    fn from(error: vortex_error::VortexError) -> Self {
        Self::new(Kind::Engine, error.to_string())
    }
}
