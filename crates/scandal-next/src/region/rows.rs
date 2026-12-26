//! Disjoint stretches in address order. Only a crossing stretch is shared
//! at a cut. A suffix can still use the original (possibly sparse) backing.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat, StatsProvider};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use super::{Fact, Known};
use crate::condition::{Conclusion, Condition, ConditionId, Generation, Verdict};
use crate::evidence::{Deletes, Recheck};
use crate::ledger::{Kind, Ledger};

#[derive(Clone)]
pub struct Rows {
    pub(super) span: Range<u64>,
    pub(super) parts: VecDeque<Stretch>,
}

#[derive(Clone)]
pub(super) struct Stretch {
    pub(super) span: Range<u64>,
    pub(super) known: Known,
    pub(super) deletes: Option<Deletes>,
    pub(super) checks: Vec<Arc<Recheck>>,
    /// Open rows on which each implication still depends on a count.
    pub(super) pending: Vec<Pending>,
    /// Whole-zone answers. Only the stretch containing the first row contributes the value.
    answers: Vec<(usize, Option<Scalar>)>,
    /// Inclusive integer bounds for direct grouping keys on this stretch.
    bounds: Vec<(usize, Scalar, Scalar)>,
}

#[derive(Clone)]
pub(super) struct Pending {
    rows: RowSet,
    needs: SmallVec<[Fact; 1]>,
    holds: bool,
    key: (ConditionId, Generation),
    kind: Kind,
    exact: bool,
}

impl Stretch {
    /// Cuts keep the shared masks, but only the facts and implications
    /// with rows on this side. No enumeration of the far side.
    fn within(&mut self, span: Range<u64>) -> bool {
        if !self.known.candidates.overlaps_range(span.clone()) { return false }
        #[cfg(test)]
        crate::tests::work::examine(self.known.proven.len(), self.pending.len());
        self.known.proven.retain(|(_, rows)| rows.overlaps_range(span.clone()));
        self.pending.retain(|p| p.rows.overlaps_range(span.clone()));
        if span.start > self.span.start { for (_, value) in &mut self.answers { *value = None } }
        self.span = span;
        true
    }

    pub(super) fn scope(&mut self) {
        if self.known.candidates.bounds().is_some_and(|b| b.start < self.span.start || b.end > self.span.end) {
            let span = RowSet::from_range(self.span.clone());
            self.known.candidates = self.known.candidates.intersect(&span);
            #[cfg(test)]
            crate::tests::work::examine(self.known.proven.len(), self.pending.len());
            for (_, rows) in &mut self.known.proven { *rows = rows.intersect(&span) }
            for p in &mut self.pending { p.rows = p.rows.intersect(&span) }
        }
    }

    fn survives(&mut self) -> bool {
        if self.known.candidates.is_empty() { return false }
        #[cfg(test)]
        crate::tests::work::examine(0, self.pending.len());
        self.pending.retain_mut(|p| {
            p.rows = p.rows.intersect(&self.known.open(p.key.0));
            !p.rows.is_empty()
        });
        true
    }

    pub(super) fn count_arrived(&mut self, fact: &Fact, rows: &RowSet, ledger: &Ledger) -> bool {
        if !self.known.prove(fact, rows) { return false }
        let mut changed = false;
        #[cfg(test)]
        crate::tests::work::examine(0, self.pending.len());
        for p in self.pending.iter().filter(|p| p.needs.contains(fact)) {
            let ready = self.known.supported(p.rows.intersect(&self.known.open(p.key.0)), &p.needs);
            if ready.is_empty() { continue }
            ledger.consulted(p.key, p.kind, p.exact.then_some(0), ready.len());
            if p.holds { self.known.record(Fact::Holds(p.key.0), ready); } else { self.known.exclude(&ready) }
            changed = true;
        }
        changed
    }
}

impl Rows {
    /// Apply a dictionary mask to this visit's coverage. Later counts can
    /// discharge a nullable prefix without evaluating the entries again.
    pub fn values(&mut self, rows: Range<u64>, condition: &Condition, test: &Verdict, ctx: &mut ExecutionCtx, ledger: &Ledger) -> bool {
        let valid = |fact: &Fact| !self.lacks(rows.clone(), fact);
        let Ok(proof) = condition.values_for(rows.clone(), test, ctx, valid) else { return false };
        self.learn(&proof, Kind::Values, true, None, ledger)
    }

    pub(super) fn new(span: Range<u64>) -> Self {
        let mut parts = VecDeque::new();
        if !span.is_empty() {
            parts.push_back(Stretch { span: span.clone(), known: Known::all(span.clone()), deletes: None,
                checks: vec![], pending: vec![], answers: vec![], bounds: vec![] });
        }
        Self { span, parts }
    }

    fn first(&self, row: u64) -> usize { self.parts.partition_point(|s| s.span.end <= row) }

    fn overlapping(&self, span: Range<u64>) -> impl Iterator<Item = &Stretch> {
        self.parts.range(self.first(span.start)..).take_while(move |s| s.span.start < span.end)
    }

    pub fn next_row(&self, from: u64) -> Option<u64> {
        self.overlapping(from..self.span.end).find_map(|s|
            s.known.candidates.first_at_or_after(from.max(s.span.start)).filter(|&r| r < s.span.end))
    }

    pub fn overlaps(&self, rows: &Range<u64>) -> bool {
        self.next_row(rows.start).is_some_and(|r| r < rows.end)
    }

    fn pieces(&self, span: Range<u64>) -> impl Iterator<Item = (&Known, Range<u64>)> {
        self.overlapping(span.clone()).map(move |s|
            (&s.known, span.start.max(s.span.start)..span.end.min(s.span.end)))
    }

    pub fn count(&self, span: Range<u64>) -> u64 {
        self.pieces(span).map(|(k, rows)| k.candidates.intersect(&RowSet::from_range(rows)).len()).sum()
    }

    pub fn lacks(&self, span: Range<u64>, fact: &Fact) -> bool {
        self.pieces(span).any(|(k, rows)| {
            let Some(set) = k.get(fact) else { return k.candidates.overlaps_range(rows) };
            let span = RowSet::from_range(rows);
            k.candidates.intersect(&span).len() > set.intersect(&span).len()
        })
    }

    pub fn split_at(&self, count: u64, rows: Range<u64>) -> u64 {
        let (mut lo, mut hi, mut left) = (rows.start, rows.end, count);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            let before = self.count(lo..mid);
            if before < left { (lo, left) = (mid, left - before) } else { hi = mid }
        }
        hi
    }

    /// Divide the crossing stretch without enumerating the suffix.
    fn boundary(&mut self, at: u64) -> usize {
        let i = self.first(at);
        let Some(right) = self.parts.get_mut(i) else { return i };
        if right.span.start >= at { return i }
        let mut left = right.clone();
        let has_left = left.within(left.span.start..at);
        if !right.within(at..right.span.end) { self.parts.remove(i); }
        if has_left { self.parts.insert(i, left); }
        i + usize::from(has_left)
    }

    pub(super) fn take(&mut self, at: u64) -> Self {
        let end = self.boundary(at);
        let span = std::mem::replace(&mut self.span.start, at)..at;
        Self { span, parts: self.parts.drain(..end).collect() }
    }

    pub(super) fn advance(&mut self, at: u64) {
        self.span.start = at;
        while let Some(first) = self.parts.front_mut() {
            if at <= first.span.start || first.within(at..first.span.end) { break }
            self.parts.pop_front();
        }
    }

    pub(super) fn view(&self, span: Range<u64>) -> Self {
        let parts = self.overlapping(span.clone()).cloned().filter_map(|mut s| {
            s.within(span.start.max(s.span.start)..span.end.min(s.span.end)).then_some(s)
        }).collect();
        Self { span, parts }
    }

    pub(super) fn change(&mut self, span: Range<u64>, mut visit: impl FnMut(&mut Stretch)) {
        if span.is_empty() { return }
        let start = self.boundary(span.start);
        let end = self.boundary(span.end);
        for i in (start..end).rev() {
            let s = &mut self.parts[i];
            s.scope();
            #[cfg(test)]
            TOUCHES.set(TOUCHES.get() + 1);
            visit(s);
            if !s.survives() { self.parts.remove(i); }
        }
    }

    /// One evaluation earns one observation across all of its live rows.
    pub fn learn(&mut self, proof: &Conclusion, kind: Kind, exact: bool, check: Option<&Arc<Recheck>>, ledger: &Ledger) -> bool {
        let key = proof.key;
        let (mut tested, mut decided) = (0, 0);
        let mut changed = false;
        self.change(proof.rows.clone(), |s| {
            if let Some(check) = check {
                s.checks.retain(|old| !check.replaces(old));
                s.checks.push(check.clone());
            }
            for (fact, rows) in &proof.valid { changed |= s.count_arrived(fact, rows, ledger) }
            let open = s.known.open(key.0);
            tested += open.len();
            let (no, yes) = proof.decide(&s.known, &open, |holds, rows, needs| {
                s.pending.push(Pending { rows, needs, holds, key, kind, exact });
            });
            decided += no.len() + yes.len();
            s.known.exclude(&no);
            if !yes.is_empty() { s.known.record(Fact::Holds(key.0), yes); }
        });
        if tested > 0 { ledger.consulted(key, kind, exact.then_some(tested), decided); }
        #[cfg(test)]
        super::implications::observe(self);
        changed || decided > 0
    }

    pub fn delete(&mut self, d: Deletes) -> VortexResult<()> {
        let span = self.span.start.max(d.rows.start)..self.span.end.min(d.rows.end);
        let excluded = d.slot.is_done().then(|| d.within(&span)).transpose()?;
        self.change(span, |s| match &excluded {
            Some(gone) => s.known.exclude(gone),
            None => s.deletes = Some(d.clone()),
        });
        Ok(())
    }

    pub(super) fn resolve(&mut self) -> VortexResult<()> {
        for i in (0..self.parts.len()).rev() {
            let s = &mut self.parts[i];
            if let Some(d) = s.deletes.take_if(|d| d.slot.is_done()) {
                s.scope();
                s.known.exclude(&d.within(&s.span)?);
                if !s.survives() { self.parts.remove(i); }
            }
        }
        Ok(())
    }

    pub fn recheck(&mut self, mut check: impl FnMut(&Recheck) -> Option<Arc<Conclusion>>) {
        self.parts.retain_mut(|s| {
            if s.checks.is_empty() { return true }
            s.scope();
            for proof in s.checks.iter().filter_map(|r| check(r)) {
                s.known.exclude(&proof.decide(&s.known, &s.known.candidates, |_, _, _| {}).0);
                if s.known.candidates.is_empty() { return false }
            }
            s.survives()
        });
    }

    pub fn visible(&self, span: Range<u64>) -> bool { self.overlapping(span).all(|s| s.deletes.is_none()) }

    pub fn bound(&mut self, column: usize, zone: Range<u64>, lo: Scalar, hi: Scalar) {
        self.change(zone, |s| {
            if let Some((_, min, max)) = s.bounds.iter_mut().find(|b| b.0 == column) {
                if lo > *min { *min = lo.clone() }
                if hi < *max { *max = hi.clone() }
            } else {
                s.bounds.push((column, lo.clone(), hi.clone()));
            }
        });
    }

    /// A batch can cross zone and file boundaries. Every contributing
    /// stretch must be covered and neither endpoint need be attained.
    pub fn key_stats(&self, column: usize, array: &ArrayRef) {
        let mut bounds = self.parts.iter().map(|s| s.bounds.iter().find(|b| b.0 == column));
        let Some(Some((_, first_lo, first_hi))) = bounds.next() else { return };
        let (mut lo, mut hi) = (first_lo, first_hi);
        for part in bounds {
            let Some((_, a, b)) = part else { return };
            if a < lo { lo = a }
            if b > hi { hi = b }
        }
        let stats = array.statistics();
        for (stat, value) in [(Stat::Min, lo), (Stat::Max, hi)] {
            if stats.get(stat).is_absent() && let Some(v) = value.value() {
                stats.set(stat, Precision::Inexact(v.clone()));
            }
        }
    }

    pub fn answer(&mut self, slot: usize, zone: Range<u64>, value: Scalar) {
        if self.overlapping(zone.clone()).any(|s| s.answers.iter().any(|(i, _)| *i == slot)) { return }
        let mut first = Some(value);
        let start = zone.start;
        self.change(zone, |s| {
            let partial = if s.span.start == start { first.take() } else { None };
            s.answers.push((slot, partial));
        });
    }

    pub fn has_answers(&self) -> bool {
        self.parts.iter().any(|s| !s.answers.is_empty())
    }

    pub fn partials(&self) -> impl Iterator<Item = (usize, &Scalar)> {
        self.parts.iter().flat_map(|s| s.answers.iter().filter_map(|(i, value)| Some((*i, value.as_ref()?))))
    }

    pub fn residual(&self, slot: usize) -> RowSet {
        self.selection(None, |s| !s.answers.iter().any(|(i, _)| *i == slot))
    }

    pub(super) fn selected(&self, id: Option<ConditionId>) -> RowSet { self.selection(id, |_| true) }

    fn selection(&self, id: Option<ConditionId>, include: impl Fn(&Stretch) -> bool) -> RowSet {
        #[cfg(test)]
        crate::tests::work::SELECTIONS.set(crate::tests::work::SELECTIONS.get() + 1);
        let mut sets = self.parts.iter().map(|s| {
            if !include(s) { return RowSet::empty() }
            let span = RowSet::from_range(s.span.clone());
            let live = s.known.candidates.intersect(&span);
            match id.and_then(|id| s.known.get(&Fact::Holds(id))) {
                Some(set) => live.difference(&set.intersect(&span)),
                None => live,
            }
        });
        if sets.len() <= 1 { return sets.next().unwrap_or_default() }
        let mut runs = Vec::new();
        for set in sets { set.visit_runs(|r| runs.push(r)) }
        RowSet::from_ranges(runs)
    }

    pub(crate) fn keep(&mut self, keep: &RowSet) {
        self.parts.retain_mut(|s| {
            s.scope();
            s.known.keep(s.known.candidates.intersect(&keep.intersect(&RowSet::from_range(s.span.clone()))));
            s.survives()
        });
    }

}

#[cfg(test)]
thread_local! { pub(super) static TOUCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
