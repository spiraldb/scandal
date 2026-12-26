//! The engine above the seam of `scandal_next_core`: its kinds, plan nodes named by where they
//! stand, and a first frontier that runs a query on any core of the seam.

use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal_next_core::seam::{Buffer, Kinds, Selection};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::VortexError;

mod known;
mod lay;
mod list;
mod naive;
mod place;
#[cfg(test)]
mod tests;

pub use crate::plan::Object;
pub use naive::{Facts, Naive};
pub use scandal_next_core::seam as core;
pub use place::{Placed, Sources};

/// What the engine gives a core to carry: rows by address, Vortex buffers and Vortex errors.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Engine;

impl Kinds for Engine {
    type Selection = Rows;
    type Error = Arc<VortexError>;
    type Bytes = Bytes;
}

/// Rows by address. Two selections are equal when their rows are, however they were made: the
/// digest is of the runs and is made once.
#[derive(Clone, Debug)]
pub struct Rows {
    set: RowSet,
    digest: u128,
}

impl Rows {
    pub fn new(set: RowSet) -> Self {
        // FNV-1a over the ends of the runs.
        let mut digest = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d_u128;
        set.visit_runs(|run| {
            for end in [run.start, run.end] {
                digest = (digest ^ u128::from(end)).wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
            }
        });
        Self { set, digest }
    }

    pub fn set(&self) -> &RowSet { &self.set }
}

impl PartialEq for Rows {
    // The runs are compared on a hit only.
    fn eq(&self, other: &Self) -> bool { self.digest == other.digest && self.set.to_runs_vec() == other.set.to_runs_vec() }
}
impl Eq for Rows {}
impl Hash for Rows {
    fn hash<H: Hasher>(&self, state: &mut H) { state.write_u128(self.digest) }
}

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self::new(RowSet::from_range(rows)) }
    fn count(&self) -> u64 { self.set.len() }
    fn first(&self, n: u64) -> Self {
        let (mut left, mut runs) = (n, vec![]);
        self.set.visit_runs(|run| {
            let take = left.min(run.end - run.start);
            runs.push(run.start..run.start + take);
            left -= take;
        });
        Self::new(RowSet::from_ranges(runs))
    }
    fn clip(&self, rows: &Range<u64>) -> Self { Self::new(self.set.intersect(&RowSet::from_range(rows.clone()))) }
    fn meets(&self, rows: &Range<u64>) -> bool { self.set.overlaps_range(rows.clone()) }
    fn and(&self, other: &Self) -> Self { Self::new(self.set.intersect(&other.set)) }
}

/// A Vortex buffer. A slice shares the allocation.
#[derive(Clone, Debug)]
pub struct Bytes(pub ByteBuffer);

impl Buffer for Bytes {
    fn len(&self) -> usize { self.0.len() }
    fn slice(&self, range: Range<usize>) -> Self { Self(self.0.slice(range)) }
    fn concat(parts: &[Self]) -> Self {
        let mut out = ByteBufferMut::with_capacity(parts.iter().map(|part| part.0.len()).sum());
        for part in parts { out.extend_from_slice(part.0.as_slice()); }
        Self(out.freeze())
    }
}
