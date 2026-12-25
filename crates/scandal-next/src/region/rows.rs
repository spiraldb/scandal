//! Disjoint stretches in address order. Only a crossing stretch is shared
//! at a cut. A suffix can still use the original (possibly sparse) backing.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_error::VortexResult;

use super::{Fact, Known, facts};
use crate::condition::{Conclusion, ConditionId};
use crate::evidence::{Deletes, Recheck};
use crate::ledger::{Kind, Ledger};

#[derive(Clone)]
pub struct Rows {
    pub(super) span: Range<u64>,
    pub(super) parts: VecDeque<Stretch>,
}

#[derive(Clone)]
pub(super) struct Stretch {
    span: Range<u64>,
    pub(super) known: Known,
    pub(super) deletes: Option<Deletes>,
    pub(super) checks: Vec<Arc<Recheck>>,
    /// Open rows on which each implication still depends on a count.
    pub(super) pending: Vec<(Trial, RowSet)>,
}

/// The denominator belongs to the original observation. Above a row
/// group even the number of physical rows may be unknown.
#[derive(Clone)]
pub struct Trial {
    pub proof: Arc<Conclusion>,
    pub kind: Kind,
    pub exact: bool,
}

impl Trial {
    fn decide(&self, known: &mut Known, again: bool, ledger: &Ledger) -> bool {
        let proof = &self.proof;
        let (excluded, proven) = proof.decide(known);
        let (rejected, held) = (excluded.len(), proven.len());
        let tested = known.open(proof.key().0).len();
        if tested > 0 && (!again || rejected + held > 0) {
            ledger.consulted(proof.key(), self.kind, self.exact.then_some(if again { 0 } else { tested }), rejected, held);
        }
        if rejected + held == 0 { return false }
        known.exclude(&excluded);
        known.prove(&Fact::Holds(proof.key().0), &proven);
        true
    }
}

impl Stretch {
    /// Cuts keep the shared masks, but only the facts and implications
    /// with rows on this side. No enumeration of the far side.
    fn within(&mut self, span: Range<u64>) -> bool {
        if !self.known.overlaps(&span) { return false }
        self.known.proven.retain(|(_, rows)| rows.overlaps_range(span.clone()));
        self.pending.retain(|(_, rows)| rows.overlaps_range(span.clone()));
        self.span = span;
        true
    }

    fn clipped(&self) -> Option<Known> {
        let b = self.known.candidates.bounds()?;
        (b.start < self.span.start || b.end > self.span.end).then(|| self.known.clip(self.span.clone()))
    }

    pub(super) fn scope(&mut self) {
        if let Some(local) = self.clipped() { self.known = local }
    }

    fn survives(&mut self) -> bool {
        if self.known.len() == 0 { return false }
        self.pending.retain_mut(|(trial, rows)| {
            *rows = rows.intersect(&self.known.open(trial.proof.key().0));
            !rows.is_empty()
        });
        true
    }

    /// Only validity is a premise. Apply all counts first. Neither
    /// exclusion nor satisfaction can introduce another premise.
    fn learn(&mut self, arrivals: &[(Trial, bool)], ledger: &Ledger) -> bool {
        let mut changed = false;
        let mut counts = false;
        for (trial, _) in arrivals {
            if let Some((fact, rows)) = trial.proof.validity() {
                self.known.prove(fact, rows);
                counts = true;
            }
        }
        if counts {
            for (trial, _) in &self.pending { changed |= trial.decide(&mut self.known, true, ledger) }
        }
        for (trial, again) in arrivals {
            changed |= trial.decide(&mut self.known, *again, ledger);
            let rows = trial.proof.conditional();
            if !rows.is_empty() { self.pending.push((trial.clone(), rows)) }
        }
        changed
    }
}

impl Rows {
    pub(super) fn new(span: Range<u64>) -> Self {
        let mut parts = VecDeque::new();
        if !span.is_empty() {
            parts.push_back(Stretch { span: span.clone(), known: Known::all(span.clone()), deletes: None,
                checks: vec![], pending: vec![] });
        }
        Self { span, parts }
    }

    fn first(&self, row: u64) -> usize { self.parts.partition_point(|s| s.span.end <= row) }

    fn overlapping(&self, span: Range<u64>) -> impl Iterator<Item = &Stretch> {
        self.parts.range(self.first(span.start)..).take_while(move |s| s.span.start < span.end)
    }

    pub fn next_row(&self, from: u64) -> Option<u64> {
        self.overlapping(from..self.span.end).find_map(|s|
            facts::next_row(&s.known.candidates, from.max(s.span.start), s.span.end))
    }

    pub fn clip(&self, span: Range<u64>) -> Known {
        let mut parts = self.overlapping(span.clone()).map(|s| {
            s.known.clip(span.start.max(s.span.start)..span.end.min(s.span.end))
        });
        let mut out = parts.next().unwrap_or_default();
        for part in parts { out.extend(&part) }
        out
    }

    pub fn lacks(&self, span: Range<u64>, fact: &Fact) -> bool {
        self.overlapping(span.clone()).any(|s| {
            let rows = span.start.max(s.span.start)..span.end.min(s.span.end);
            !s.known.clip(rows).lacking(fact).is_empty()
        })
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

    pub fn learn(&mut self, span: Range<u64>, trials: &[(Trial, bool)], checks: &[Arc<Recheck>], ledger: &Ledger) -> bool {
        if trials.is_empty() && checks.is_empty() { return false }
        let mut changed = false;
        self.change(span, |s| {
            changed |= s.learn(trials, ledger);
            s.checks.extend_from_slice(checks);
        });
        #[cfg(test)]
        super::implications::observe(self);
        changed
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
                s.known.exclude(&proof.decide(&s.known).0);
                if s.known.len() == 0 { return false }
            }
            s.survives()
        });
    }

    pub fn open(&self, id: ConditionId) -> RowSet { self.selected(Some(id)) }

    pub(super) fn selected(&self, id: Option<ConditionId>) -> RowSet {
        let mut sets = self.parts.iter().map(|s| {
            let local = s.clipped();
            let known = local.as_ref().unwrap_or(&s.known);
            id.map_or_else(|| known.candidates.clone(), |id| known.open(id))
        });
        if sets.len() <= 1 { return sets.next().unwrap_or_default() }
        RowSet::from_ranges(sets.flat_map(|set| set.to_runs_vec()))
    }

    pub(super) fn keep(&mut self, keep: &RowSet) {
        self.parts.retain_mut(|s| {
            s.scope();
            s.known.keep(s.known.candidates.intersect(keep));
            s.survives()
        });
    }

}

#[cfg(test)]
thread_local! { pub(super) static TOUCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
