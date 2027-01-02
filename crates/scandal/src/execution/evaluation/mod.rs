//! A cursor usually offers one operation, and workers take prefixes when a grouped handoff offers several row pieces.
use super::{Bytes, ConditionId, Goal, Output, Program, Question::Work, Shape, ZoneTable};
use crate::condition::Dictionary;
use crate::decode::backing::Projections;
use scandal_core::work::{Cursor, Partition, Slot, Stretch, intersections};
use scandal_vortex_kernels::AccumulatorSet;
use scandal_vortex_kernels::group_by::group_by_field_names;
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use vortex_array::ArrayRef;
mod elements;
use crate::decode::lists;
mod pages;
pub(crate) use elements::Membership;
mod planning;
pub(crate) mod unnest;
use crate::plan::ColumnPlan;
#[cfg(test)]
use crate::plan::Span;

use arc_swap::ArcSwapOption;
pub(crate) type Arrived<'a> = crate::decode::Arrived<'a, scandal_core::work::Resume<scheduler::Op>>;
use crate::kernel::RowSet;
pub(super) use pages::extrema;
use pages::page_at;
use parking_lot::Mutex;
use planning::{covering, selected};
use scandal_core::Worker;
use scandal_core::seam::Failure;
pub(crate) use scheduler::{Address, Scope};
use std::ops::Range;
#[cfg(test)]
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

#[cfg(test)]
mod fallible;
#[cfg(test)]
mod listed;
#[cfg(test)]
mod tests;

type Decoded = Mutex<Option<PageData>>;
struct PageData {
    rows: RowSet,
    array: ArrayRef,
    answers: smallvec::SmallVec<[(ConditionId, RowSet); 1]>,
    held: Vec<scheduler::Backing>,
    dictionary: Option<Arc<Dictionary>>,
    histogram: Option<scandal_vortex_kernels::histogram::Counts>,
    projected: Option<Box<Projections>>,
    ranks: Option<Box<crate::kernel::row_set::RowRanks>>,
}

fn decoded(rows: RowSet, array: ArrayRef, dictionary: Option<Arc<Dictionary>>) -> Decoded {
    Mutex::new(Some(PageData {
        rows,
        array,
        answers: Default::default(),
        held: vec![],
        dictionary,
        histogram: None,
        projected: None,
        ranks: None,
    }))
}

type Ticket = Option<Arc<crate::ledger::Purchase>>;
type User = (Option<Goal>, usize, Ticket);
type Page = Slot<Decoded, User>;
#[derive(Clone, Default)]
struct Seen {
    generation: u64,
    entries: bool,
    // Only a partial accept needs a selection distinct from the live rows.
    maybe: Option<(u64, RowSet)>,
}

impl Seen {
    fn restrict(&mut self, live: &RowSet) {
        if let Some((n, rows)) = &mut self.maybe
            && *n != live.len()
        {
            *rows = rows.intersect(live);
            *n = live.len();
        }
    }

    fn needed<'a>(&'a self, live: &'a RowSet) -> &'a RowSet {
        self.maybe.as_ref().map_or(live, |(_, rows)| rows)
    }
}

/// The rows still live, the tests to come, what they saw of advice, and why the rows end early under a limit.
type Facts = (
    RowSet,
    Vec<ConditionId>,
    Vec<Seen>,
    Option<vortex_error::VortexError>,
    std::sync::Weak<scheduler::Answers>,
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
use scheduler::records::Counts;
type Column = (usize, Arc<ColumnPlan>, Arc<[Page]>, Counts);
use scheduler::Strip;
// (Goal, generation), live rows, rejected, stretch width, evaluated units, elapsed ns.
type Sample = ((Goal, u64), u64, u64, u64, u64, u64);
type Seat = (
    Option<(u64, AccumulatorSet)>,
    scandal_vortex_kernels::group_by::GroupScratch,
    Vec<Sample>,
    usize,
);

pub(crate) mod scheduler;
