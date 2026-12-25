//! One physical interval. The same cut divides the rows and each column.

mod facts;
mod rows;
mod values;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod implications;

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use crate::condition::ConditionId;
use crate::evidence::Deletes;
use crate::explore::Walk;
use crate::scan::Shared;

pub use facts::{Fact, Known, root_rows};
pub use rows::{Rows, Trial};
pub use values::{Column, LeafRef};

/// W is an unfinished column walk during exploration and () in a batch.
pub struct Region<W = ()> {
    rows: Rows,
    columns: Vec<Column<W>>,
}

impl Region<Walk> {
    pub fn new(span: Range<u64>) -> Self { Self { rows: Rows::new(span), columns: vec![] } }

    pub fn walks(&mut self) -> (&mut Rows, &mut Vec<Column<Walk>>) { (&mut self.rows, &mut self.columns) }

    /// Keep the parent for retry until a child succeeds.
    pub fn child(&self, span: Range<u64>) -> Self {
        assert!(self.columns.is_empty() && self.span().start <= span.start && span.end <= self.span().end);
        Self { rows: self.rows.view(span), columns: vec![] }
    }

    pub fn refine(&mut self, end: u64) { self.rows = self.rows.take(end.clamp(self.span().start, self.span().end)) }

    pub fn skip_to(&mut self, at: u64) {
        for c in &mut self.columns {
            while c.leaves.front().is_some_and(|l| l.rows.end <= at) { c.leaves.pop_front(); }
        }
        self.rows.advance(at);
    }

    pub fn split(&mut self, at: u64, mut crossing: impl Iterator<Item = Option<LeafRef>>) -> Self {
        self.partition(at, |c, at| c.divide(at, crossing.next().unwrap()))
    }
}

impl<W> Region<W> {
    pub fn span(&self) -> &Range<u64> { &self.rows.span }
    pub fn rows(&self) -> &Rows { &self.rows }
    pub fn columns(&self) -> &[Column<W>] { &self.columns }
    pub fn deletes(&self) -> impl Iterator<Item = &Deletes> { self.rows.parts.iter().filter_map(|s| s.deletes.as_ref()) }

    /// A cut returns the prefix. Sharing a crossing walk is prepared before
    /// committing the cut. A finished prefix needs no walk.
    fn partition<T>(&mut self, at: u64, mut walk: impl FnMut(&mut Column<W>, u64) -> T) -> Region<T> {
        assert!(self.span().start <= at && at <= self.span().end);
        let rows = self.rows.take(at);
        let columns = self.columns.iter_mut().map(|c| c.split(at, &mut walk)).collect();
        Region { rows, columns }
    }

    pub fn batch(&mut self, at: u64) -> Region {
        let mut part = self.partition(at, |_, _| ());
        // Only the unfinished walk can use later evidence or a shared suffix.
        for s in &mut part.rows.parts {
            s.pending = vec![];
            s.scope();
        }
        part.columns.retain(|c| !c.leaves.is_empty() || c.decoded.is_some());
        part.prune();
        part
    }

    pub fn resolve(&mut self) -> VortexResult<()> { self.rows.resolve() }

    pub fn recheck(&mut self, shared: &Shared, ctx: &mut ExecutionCtx) {
        self.rows.recheck(|r| r.proof(shared, ctx))
    }
}

impl Region {
    pub fn compatible(&self, other: &Self) -> bool {
        self.columns.iter().map(|c| c.field).eq(other.columns.iter().map(|c| c.field))
    }

    pub fn append(&mut self, mut right: Self) {
        assert!(self.span().end <= right.span().start && self.compatible(&right));
        self.rows.parts.append(&mut right.rows.parts);
        self.rows.span.end = right.span().end;
        for (left, mut right) in self.columns.iter_mut().zip(right.columns) {
            assert!(left.decoded.is_none() && right.decoded.is_none());
            // A cut inside a leaf gives both views its original extent and opening.
            if let Some((a, b)) = left.leaves.back().zip(right.leaves.front()) && Arc::ptr_eq(&a.slot, &b.slot) {
                right.leaves.pop_front();
            }
            left.leaves.append(&mut right.leaves);
        }
    }

    pub fn live(&self) -> RowSet { self.rows.selected(None) }
    pub fn open(&self, id: ConditionId) -> RowSet { self.rows.open(id) }
    pub fn visible(&self) -> bool { self.deletes().next().is_none() }

    pub fn rechecks(&self) -> bool { self.rows.parts.iter().any(|s| !s.checks.is_empty()) }

    pub fn unread(&self) -> Rows { self.rows.clone() }

    fn prune(&mut self) {
        let live = self.live();
        for c in &mut self.columns { c.leaves.retain(|leaf| live.overlaps_range(leaf.rows.clone())) }
    }

    fn restrict(&mut self, keep: &RowSet) {
        self.rows.keep(keep);
        self.prune();
    }

    pub fn decide(&mut self, id: Option<ConditionId>, tested: &RowSet, mask: &Mask) -> VortexResult<u64> {
        let open = id.map_or_else(|| self.live(), |id| self.open(id));
        vortex_ensure!(&open == tested || open.difference(tested).is_empty(), "filter missed open rows");
        let passing = tested.try_intersect_by_rank(mask)?;
        let kept = if tested.len() == open.len() { passing } else { open.intersect(&passing) };
        let rejected = open.len() - kept.len();
        if rejected > 0 {
            let live = self.live();
            if open.len() == live.len() { self.restrict(&kept) }
            else { self.restrict(&live.difference(&open.difference(&kept))) }
        }
        if let Some(id) = id {
            for s in &mut self.rows.parts { s.known.prove(&Fact::Holds(id), &kept) }
        }
        Ok(rejected)
    }
}
