//! The engine's types and plan identities on the core seam.
mod load;
pub use load::{load, load_many};
mod place;
#[cfg(test)]
mod tests;

pub use crate::lattice::{Bytes, Engine, Facts, Lattice};
pub use crate::selection::Rows;
pub use scandal_next_core::seam as core;
pub use place::Placed;

/// An object that the spans of a plan number, as the device knows it.
#[derive(Clone, Debug)]
pub struct Object {
    pub name: Vec<u8>,
    pub revision: Vec<u8>,
}
