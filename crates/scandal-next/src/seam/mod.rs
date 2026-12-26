//! The engine's types and plan identities on the core seam.
mod load;
pub use load::{load, load_many};
pub(crate) mod place;
#[cfg(test)]
mod tests;

pub use crate::lattice::{Bytes, Engine, Facts, Lattice};
pub use crate::selection::Rows;
pub use scandal_next_core::seam as core;
pub use place::{Placed, Sources};

pub use crate::plan::Object;
