//! A device cursor usually offers one operation, and workers take prefixes when a grouped handoff offers several row pieces.
use super::{Book, Bytes, ConditionId, Engine, Goal, Lattice, Output, Shape, ZoneTable};
use crate::condition::Dictionary;
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal_next_core::cursor::{Cursor, Partition, Slot, Stretch, intersections};
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use vortex_array::ArrayRef;
mod elements;
mod lists;
mod pages;
pub(crate) use elements::Membership;
mod planning;
pub(crate) mod unnest;
use crate::plan::{ColumnPlan, Span};
use crate::scan::Config;
use arc_swap::ArcSwapOption;
pub(crate) use device::{Address, Scope};
pub(crate) use pages::Arrived;
pub(super) use pages::extrema;
use pages::page_at;
use parking_lot::Mutex;
use planning::{covering, selected};
use scandal::kernel::RowSet;
use scandal_next_core::Worker;
use scandal_next_core::seam::Failure;
use std::ops::Range;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

#[cfg(test)]
mod fallible;
#[cfg(test)]
mod listed;
#[cfg(test)]
mod tests;

type Read<'a> = dyn Fn(&device::Address) -> Option<ByteBuffer> + 'a;
type Decoded = Mutex<
    Option<(
        RowSet,
        ArrayRef,
        Option<(ConditionId, RowSet)>,
        Vec<device::Backing>,
    )>,
>;
type User = (Option<ConditionId>, usize);
type Page = Slot<Decoded, User>;
#[derive(Clone, Copy, Default)]
struct Seen {
    generation: u64,
    residual: Option<f64>,
    entries: bool,
}

/// The rows still live, the tests to come, what they saw of advice, and why the rows end early under a limit.
type Facts = (
    RowSet,
    Vec<ConditionId>,
    Vec<Seen>,
    Option<vortex_error::VortexError>,
);
struct Decision {
    rows: Range<u64>,
    claim: OnceLock<Stretch<RowSet, Decoded, User>>,
}
impl Decision {
    fn decided(&self) -> Option<&RowSet> {
        self.claim.get()?.decided()
    }
}
use device::records::Counts;
type Column = (usize, Arc<ColumnPlan>, Arc<[Page]>, Counts);
use device::Strip;
type Seat = (
    Option<(u64, AccumulatorSet)>,
    scandal::kernel::group_by::GroupScratch,
    Vec<(Goal, u64, u64, u64, u64)>,
);

impl Lattice {
    /// Image host. Reads complete in the issuing call, on the same device path.
    pub fn drive_cursors(
        self,
        workers: usize,
        ring: impl Fn(usize) + Send + Sync + 'static,
        read: impl Fn(Span) -> ByteBuffer + Sync + Send + 'static,
        budget: Option<(usize, usize)>,
    ) -> VortexResult<Vec<Box<device::Drive>>> {
        let mut config = Config::new(self.ctx.session().clone());
        config.workers = workers;
        if let Some((memory, reads)) = budget {
            config.memory = memory;
            config.reads = reads;
        }
        config.objects = self.sources.clone();
        config.ring = Some(Arc::new(ring));
        let outside = self.drive(config, false)?;
        let read = Arc::new(read);
        Ok((0..workers)
            .map(|_| {
                let mut driver = outside.driver().unwrap();
                let (outside, read) = (outside.clone(), read.clone());
                Box::new(move |now: &dyn Fn() -> u64| {
                    let progress = outside.step(&mut driver, now);
                    while let Some(flight) = outside.next_read(now()) {
                        let bytes = read(flight.span());
                        flight.land(now(), Ok(bytes))
                    }
                    progress
                }) as Box<device::Drive>
            })
            .collect())
    }
}

#[path = "../device/mod.rs"]
pub(crate) mod device;
