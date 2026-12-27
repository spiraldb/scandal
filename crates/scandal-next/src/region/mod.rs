//! One physical interval. The same cut divides the rows and each column.

mod facts;
#[cfg(test)]
mod implications;
mod rows;
#[cfg(test)]
mod tests;
mod values;

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::condition::ConditionId;
use crate::evidence::Deletes;
use crate::explore::Walk;
use crate::scan::Shared;

pub use facts::{Known, root_rows};
pub use rows::Rows;
pub use values::{Column, LeafRef};

/// W is an unfinished column walk during exploration and () in a batch.
pub struct Region<W = ()> {
    pub(crate) rows: Rows,
    pub(crate) columns: Vec<Column<W>>,
}

impl Rows {
    pub fn covered(&self, span: Range<u64>, shared: &Shared) -> bool {
        self.visible(span.clone())
            && shared
                .query
                .conditions
                .iter()
                .all(|c| c.is_advice() || !self.lacks(span.clone(), &c.id()))
    }
}

impl Region<Walk> {
    pub fn new(span: Range<u64>) -> Self {
        Self {
            rows: Rows::new(span),
            columns: vec![],
        }
    }

    pub fn walks(&mut self) -> (&mut Rows, &mut Vec<Column<Walk>>) {
        (&mut self.rows, &mut self.columns)
    }

    /// Keep the parent for retry until a child succeeds.
    pub fn child(&self, span: Range<u64>) -> Self {
        assert!(
            self.columns.is_empty()
                && self.span().start <= span.start
                && span.end <= self.span().end
        );
        Self {
            rows: self.rows.view(span),
            columns: vec![],
        }
    }

    pub fn refine(&mut self, end: u64) {
        self.rows = self
            .rows
            .take(end.clamp(self.span().start, self.span().end))
    }

    pub fn skip_to(&mut self, at: u64) {
        for c in &mut self.columns {
            while c.leaves.front().is_some_and(|l| l.rows.end <= at) {
                c.leaves.pop_front();
            }
        }
        self.rows.advance(at);
    }

    pub fn split(&mut self, at: u64, mut crossing: impl Iterator<Item = Option<LeafRef>>) -> Self {
        self.partition(at, |c, at| c.divide(at, crossing.next().unwrap()))
    }
}

impl<W> Region<W> {
    pub fn span(&self) -> &Range<u64> {
        &self.rows.span
    }
    pub fn rows(&self) -> &Rows {
        &self.rows
    }
    pub fn columns(&self) -> &[Column<W>] {
        &self.columns
    }
    pub fn deletes(&self) -> impl Iterator<Item = &Deletes> {
        self.rows.parts.iter().filter_map(|s| s.deletes.as_ref())
    }

    /// A cut returns the prefix. Sharing a crossing walk is prepared before
    /// committing the cut. A finished prefix needs no walk.
    fn partition<T>(
        &mut self,
        at: u64,
        mut walk: impl FnMut(&mut Column<W>, u64) -> T,
    ) -> Region<T> {
        assert!(self.span().start <= at && at <= self.span().end);
        let rows = self.rows.take(at);
        let columns = self
            .columns
            .iter_mut()
            .map(|c| c.split(at, &mut walk))
            .collect();
        Region { rows, columns }
    }

    pub fn batch(&mut self, at: u64) -> Region {
        let mut part = self.partition(at, |_, _| ());
        for s in &mut part.rows.parts {
            s.scope()
        }
        part.columns
            .retain(|c| !c.leaves.is_empty() || c.decoded.is_some());
        part.prune();
        part
    }
}

impl Region {
    pub fn compatible(&self, other: &Self) -> bool {
        self.columns
            .iter()
            .map(|c| c.field)
            .eq(other.columns.iter().map(|c| c.field))
    }

    pub fn append(&mut self, mut right: Self) {
        assert!(self.span().end <= right.span().start && self.compatible(&right));
        self.rows.parts.append(&mut right.rows.parts);
        self.rows.span.end = right.span().end;
        for (left, mut right) in self.columns.iter_mut().zip(right.columns) {
            assert!(left.decoded.is_none() && right.decoded.is_none());
            // A cut inside a leaf gives both views its original extent and opening.
            if let Some((a, b)) = left.leaves.back().zip(right.leaves.front())
                && a.rows == b.rows
                && Arc::ptr_eq(&a.slot, &b.slot)
            {
                right.leaves.pop_front();
            }
            left.leaves.append(&mut right.leaves);
        }
    }

    pub fn selected(&self, id: Option<ConditionId>) -> RowSet {
        if let Some(s) = self.rows.parts.front()
            && self.rows.parts.len() == 1
            && s.known
                .candidates
                .bounds()
                .is_some_and(|b| b.start >= s.span.start && b.end <= s.span.end)
        {
            return id.map_or_else(|| s.known.candidates.clone(), |id| s.known.open(id));
        }
        self.rows.selected(id)
    }
    pub fn live(&self) -> RowSet {
        self.selected(None)
    }
    pub fn visible(&self) -> bool {
        self.deletes().next().is_none()
    }

    fn prune(&mut self) {
        for c in &mut self.columns {
            c.leaves.retain(|leaf| self.rows.overlaps(&leaf.rows))
        }
    }

    #[cfg(test)]
    fn restrict(&mut self, keep: &RowSet) {
        self.rows.keep(keep);
        self.prune();
    }

    pub fn decide(
        &mut self,
        id: Option<ConditionId>,
        open: &RowSet,
        mask: &Mask,
    ) -> VortexResult<u64> {
        let failed = open.difference(&open.try_intersect_by_rank(mask)?);
        self.rows.parts.retain_mut(|s| {
            s.known.exclude(&failed);
            if s.known.candidates.is_empty() {
                return false;
            }
            if let Some(id) = id {
                s.known.record(id, s.known.candidates.clone());
            }
            true
        });
        if !failed.is_empty() {
            self.prune()
        }
        Ok(failed.len())
    }
}
