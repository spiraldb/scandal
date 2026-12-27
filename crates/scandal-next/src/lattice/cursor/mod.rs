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

type Read<'a> = dyn Fn(&device::Address) -> Option<VortexResult<ByteBuffer>> + 'a;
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
/// The rows still live, the tests to come, what they saw of advice, and why the rows end early under a limit.
type Facts = (
    RowSet,
    Vec<ConditionId>,
    Vec<u64>,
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
    Vec<(Goal, u64, u64, u64)>,
);

#[path = "../device/mod.rs"]
pub(crate) mod device;
