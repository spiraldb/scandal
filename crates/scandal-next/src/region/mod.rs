//! A physical interval and all state partitioned with it. Only the touched
//! prefix is materialized. The rest shares the enclosing node's facts.

mod facts;
mod values;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use crate::condition::ConditionId;
use crate::evidence::{Deletes, Later, Recheck, Seen};
use crate::explore::Walk;

pub use facts::{Fact, Finding, Known, root_rows};
pub use values::{Column, LeafRef};

/// W is an unfinished column walk during exploration and () in a batch.
pub struct Region<W = ()> {
    rows: Rows,
    columns: Vec<Column<W>>,
}

pub struct Rows {
    span: Range<u64>,
    known: Known,
    tail: Option<(u64, Arc<Known>)>,
    later: Later,
}

impl Rows {
    pub fn next_row(&self, from: u64) -> Option<u64> {
        let from = from.max(self.span.start);
        let end = self.span.end;
        match &self.tail {
            Some((edge, far)) => facts::next_row(&self.known.candidates, from, *edge)
                .or_else(|| facts::next_row(&far.candidates, from.max(*edge), end)),
            None => facts::next_row(&self.known.candidates, from, end),
        }
    }

    pub fn clip(&self, rows: Range<u64>) -> Known {
        let rows = self.span.start.max(rows.start)..self.span.end.min(rows.end);
        let Some((edge, far)) = &self.tail else { return self.known.clip(rows) };
        if *edge <= rows.start { return far.clip(rows) }
        let mut known = self.known.clip(rows.start..rows.end.min(*edge));
        if rows.end > *edge { known.extend(&far.clip(*edge..rows.end)) }
        known
    }

    fn apply(&mut self, finding: &Finding) {
        if let Some((edge, far)) = &mut self.tail {
            let end = finding.rows.end.min(self.span.end);
            if finding.rows.start <= *edge && end == self.span.end {
                if Arc::get_mut(far).is_none() { *far = Arc::new(far.clip(*edge..end)) }
                Arc::make_mut(far).apply(finding);
            } else if end > *edge {
                self.known.extend(&far.clip(*edge..end));
                *edge = end;
            }
        }
        self.known.apply(finding);
    }

    pub fn learn(&mut self, seen: &mut Seen) -> bool {
        self.later.append(&mut seen.later);
        for finding in &seen.findings { self.apply(finding) }
        !seen.findings.is_empty()
    }

    /// A view, including any crossing obligations. No suffix is copied.
    fn view(&self, span: Range<u64>) -> Self {
        let overlaps = |r: &Range<u64>| r.start < span.end && r.end > span.start;
        let later = Later {
            deletes: self.later.deletes.iter().filter(|d| overlaps(&d.rows)).cloned().collect(),
            rechecks: self.later.rechecks.iter().filter(|r| overlaps(&r.rows)).cloned().collect(),
        };
        let tail = self.tail.as_ref().map(|(edge, far)| ((*edge).clamp(span.start, span.end), Arc::clone(far)));
        Self { span, known: self.known.clone(), tail, later }
    }

    fn advance(&mut self, at: u64) {
        self.span.start = at;
        if let Some((edge, _)) = &mut self.tail && at >= *edge {
            *edge = at;
            self.known = Known::default();
        }
        self.later.deletes.retain(|d| d.rows.end > at);
        self.later.rechecks.retain(|r| r.rows.end > at);
    }
}

impl Region<Walk> {
    pub fn new(span: Range<u64>) -> Self {
        let tail = Some((span.start, Arc::new(Known::all(span.clone()))));
        Self { rows: Rows { span, known: Known::default(), tail, later: Later::default() }, columns: vec![] }
    }

    pub fn walks(&mut self) -> (&mut Rows, &mut Vec<Column<Walk>>) { (&mut self.rows, &mut self.columns) }

    /// Keep the parent for retry until a child succeeds.
    pub fn child(&self, span: Range<u64>) -> Self {
        assert!(self.columns.is_empty() && self.span().start <= span.start && span.end <= self.span().end);
        Self { rows: self.rows.view(span), columns: vec![] }
    }

    pub fn refine(&mut self, end: u64) { self.rows.span.end = end.clamp(self.span().start, self.span().end) }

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
    pub fn deletes(&self) -> &[Deletes] { &self.rows.later.deletes }

    /// A cut returns the prefix. Sharing a crossing walk is prepared before
    /// committing the cut. A finished prefix needs no walk.
    fn partition<T>(&mut self, at: u64, mut walk: impl FnMut(&mut Column<W>, u64) -> T) -> Region<T> {
        assert!(self.span().start <= at && at <= self.span().end);
        let rows = self.rows.view(self.span().start..at);
        let columns = self.columns.iter_mut().map(|c| c.split(at, &mut walk)).collect();
        self.rows.advance(at);
        Region { rows, columns }
    }

    pub fn batch(&mut self, at: u64) -> Region {
        let mut part = self.partition(at, |_, _| ());
        part.rows.known = part.rows.clip(part.span().clone());
        part.rows.tail = None;
        part.columns.retain(|c| !c.leaves.is_empty() || c.decoded.is_some());
        part.prune();
        part
    }

    pub fn resolve(&mut self) -> VortexResult<()> {
        let pending = &mut self.rows.later.deletes;
        for d in pending.extract_if(.., |d| d.slot.is_done()).collect::<Vec<_>>() {
            let excluded = d.within(self.span())?;
            self.rows.apply(&Finding { rows: d.rows, excluded, proven: None });
        }
        Ok(())
    }

    pub fn recheck(&mut self, mut excluded: impl FnMut(&Recheck) -> VortexResult<RowSet>) -> VortexResult<()> {
        for i in 0..self.rows.later.rechecks.len() {
            let r = &self.rows.later.rechecks[i];
            let excluded = excluded(r)?;
            if !excluded.is_empty() { self.rows.apply(&Finding { rows: r.rows.clone(), excluded, proven: None }) }
        }
        Ok(())
    }
}

impl Region {
    pub fn compatible(&self, other: &Self) -> bool {
        self.columns.iter().map(|c| c.field).eq(other.columns.iter().map(|c| c.field))
    }

    pub fn append(&mut self, mut right: Self) {
        assert!(self.span().end <= right.span().start && self.compatible(&right));
        self.rows.known.extend(&right.rows.known.clip(right.span().clone()));
        self.rows.span.end = right.span().end;
        self.rows.later.append(&mut right.rows.later);
        for (left, mut right) in self.columns.iter_mut().zip(right.columns) {
            assert!(left.decoded.is_none() && right.decoded.is_none());
            // A cut inside a leaf gives both views its original extent and opening.
            if let Some((a, b)) = left.leaves.back().zip(right.leaves.front()) && Arc::ptr_eq(&a.slot, &b.slot) {
                right.leaves.pop_front();
            }
            left.leaves.append(&mut right.leaves);
        }
    }

    // The suffix keeps the original backing until someone asks for its rows.
    pub fn live(&self) -> RowSet {
        let rows = &self.rows.known.candidates;
        if rows.bounds().is_some_and(|b| b.start < self.span().start || b.end > self.span().end) { rows.intersect(&RowSet::from_range(self.span().clone())) }
        else { rows.clone() }
    }
    pub fn open(&self, id: ConditionId) -> RowSet { self.rows.known.missing(self.live(), &Fact::Holds(id)) }
    pub fn visible(&self) -> bool { self.deletes().is_empty() }
    pub fn rechecks(&self) -> bool { !self.rows.later.rechecks.is_empty() }

    pub fn unread(&self) -> (RowSet, Vec<Arc<Recheck>>) { (self.live(), self.rows.later.rechecks.clone()) }

    fn prune(&mut self) {
        let live = self.live();
        for c in &mut self.columns { c.leaves.retain(|leaf| live.overlaps_range(leaf.rows.clone())) }
    }

    fn restrict(&mut self, keep: &RowSet) {
        self.rows.known.candidates = self.live().intersect(keep);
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
        if let Some(id) = id { self.rows.known.prove(&Fact::Holds(id), &kept) }
        Ok(rejected)
    }
}
