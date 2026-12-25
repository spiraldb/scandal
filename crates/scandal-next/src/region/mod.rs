//! Row geometry shared by exploration and evaluation. All sets use physical
//! addresses. Only pieces and cached arrays have local coordinates.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use crate::condition::ConditionId;
use crate::evidence::{Later, Recheck};
use crate::explore::LeafRef;
use crate::known::{Fact, Known};

#[cfg(test)]
mod tests;

pub struct Region {
    span: Range<u64>,
    known: Known,
    later: Later,
    columns: Vec<Column>,
}

struct Column {
    field: usize,
    leaves: VecDeque<LeafRef>,
    decoded: Option<Decoded>,
}

struct Decoded { rows: RowSet, array: ArrayRef }

impl Region {
    fn new(span: Range<u64>) -> Self {
        Self { known: Known::all(span.clone()), span, later: Later::default(), columns: vec![] }
    }

    /// Take the left half. In particular the next candidate does not define an end.
    fn split(&mut self, at: u64) -> VortexResult<Self> {
        assert!(self.span.start <= at && at <= self.span.end);
        let span = self.span.start..at;
        let known = self.known.clip(span.clone());
        let later = self.later.clip(&span);
        let columns = self.columns.iter_mut().map(|c| c.split(at)).collect::<VortexResult<_>>()?;
        self.span.start = at;
        self.known = self.known.clip(self.span.clone());
        self.later.advance(at);
        Ok(Self { span, known, later, columns })
    }

    /// Pack neighbouring groups before decoding. Gaps have no candidates.
    fn append(&mut self, mut right: Self) {
        assert!(self.span.end <= right.span.start);
        assert!(self.columns.iter().map(|c| c.field).eq(right.columns.iter().map(|c| c.field)));
        self.span.end = right.span.end;
        self.known.extend(&right.known);
        self.later.append(&mut right.later);
        for (left, mut right) in self.columns.iter_mut().zip(right.columns) {
            assert!(left.decoded.is_none() && right.decoded.is_none());
            left.leaves.append(&mut right.leaves);
        }
    }

    fn restrict(&mut self, keep: &RowSet) {
        self.known.candidates = self.known.candidates.intersect(keep);
        for c in &mut self.columns {
            c.leaves.retain(|leaf| self.known.candidates.overlaps_range(leaf.rows.clone()));
        }
    }

    fn decide(&mut self, id: Option<ConditionId>, tested: &RowSet, mask: &Mask) -> VortexResult<u64> {
        let live = &self.known.candidates;
        let open = id.map_or_else(|| live.clone(), |id| self.known.open(id));
        vortex_ensure!(open.difference(tested).is_empty(), "filter missed open rows");
        let passing = tested.try_intersect_by_rank(mask)?;
        let rejected = open.difference(&passing);
        if !rejected.is_empty() { self.restrict(&live.difference(&rejected)) }
        if let Some(id) = id {
            self.known.prove(&Fact::Holds(id), &open.intersect(&passing));
        }
        Ok(rejected.len())
    }

    fn resolve(&mut self) -> VortexResult<()> {
        for deletes in std::mem::take(&mut self.later.deletes) {
            self.known.exclude(&deletes.within(&self.span)?);
        }
        Ok(())
    }

    fn unread(&self) -> (RowSet, Vec<Arc<Recheck>>) {
        (self.known.candidates.clone(), self.later.rechecks.clone())
    }

    fn park(&mut self, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        for decoded in self.columns.iter_mut().filter_map(|c| c.decoded.as_mut()) {
            decoded.keep(&self.known.candidates, ctx)?;
        }
        Ok(())
    }
}

impl Column {
    fn split(&mut self, at: u64) -> VortexResult<Self> {
        let mut leaves = VecDeque::new();
        while let Some(leaf) = self.leaves.front().filter(|l| l.rows.start < at) {
            if leaf.rows.end > at {
                leaves.push_back(leaf.clone());
                break;
            }
            leaves.push_back(self.leaves.pop_front().unwrap());
        }
        let decoded = self.decoded.as_mut().map(|d| d.split(at)).transpose()?;
        Ok(Self { field: self.field, leaves, decoded })
    }

    fn pieces<'a>(&'a self, span: &Range<u64>, rows: &'a RowSet) -> impl Iterator<Item = (&'a LeafRef, Range<u64>, Mask)> {
        let span = span.clone();
        self.leaves.iter().filter_map(move |leaf| {
            let part = span.start.max(leaf.rows.start)..span.end.min(leaf.rows.end);
            let mask = rows.slice_to_mask(part.clone()).filter(|mask| !mask.all_false())?;
            Some((leaf, part.start - leaf.rows.start..part.end - leaf.rows.start, mask))
        })
    }
}

impl Decoded {
    fn split(&mut self, at: u64) -> VortexResult<Self> {
        let rows = self.rows.intersect(&RowSet::from_range(0..at));
        let n = rows.len() as usize;
        let array = self.array.slice(0..n)?;
        self.array = self.array.slice(n..self.array.len())?;
        self.rows = self.rows.intersect(&RowSet::from_range(at..u64::MAX));
        Ok(Self { rows, array })
    }

    fn keep(&mut self, rows: &RowSet, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        if rows.len() < self.rows.len() {
            self.array = self.array.filter(self.rows.subset_positional_mask(rows))?.execute::<Canonical>(ctx)?.into_array();
            self.rows = rows.clone();
        }
        Ok(())
    }
}
