//! Disjoint stretches in address order. Only a crossing stretch is shared
//! at a cut. A suffix can still use the original (possibly sparse) backing.

use std::collections::VecDeque;
use std::ops::Range;
use scandal::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat, StatsProvider};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use super::Known;
use crate::condition::{Condition, ConditionId, Conditions, Facts, Runs};
use crate::fields::Path;
use crate::evidence::Deletes;
use crate::resolve::Request;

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
    pub(super) facts: Facts,
    /// Whole-zone answers. Only the stretch containing the first row contributes the value.
    answers: Vec<(usize, Option<Scalar>)>,
    /// Inclusive integer bounds for direct grouping keys on this stretch.
    bounds: Vec<(usize, Scalar, Scalar)>,
}

impl Stretch {
    fn within(&mut self, span: Range<u64>) -> bool {
        if !self.known.candidates.overlaps_range(span.clone()) { return false }
        #[cfg(test)]
        crate::tests::work::examine(self.known.proven.len(), 0);
        self.known.proven.retain(|(_, rows, _)| rows.overlaps_range(span.clone()));
        if span.start > self.span.start { for (_, value) in &mut self.answers { *value = None } }
        self.span = span;
        true
    }

    pub(super) fn scope(&mut self) {
        if self.known.candidates.bounds().is_some_and(|b| b.start < self.span.start || b.end > self.span.end) {
            let span = RowSet::from_range(self.span.clone());
            self.known.keep(self.known.candidates.intersect(&span));
        }
    }

    fn judge(&mut self, c: &Condition, ctx: &mut ExecutionCtx) -> (u64, u64) {
        let open = self.known.open(c.id());
        let Some(span) = open.bounds() else { return (0, 0) };
        let Ok(result) = c.judge(&self.facts, span, false, ctx) else { return (0, 0) };
        let yes = result.accept.intersect(&open);
        let no = result.reject.intersect(&open);
        let decided = no.len() + yes.len();
        self.known.exclude(&no);
        if !yes.is_empty() { self.known.record(c.id(), yes); }
        (open.len(), decided)
    }
}

impl Rows {
    pub(crate) fn new(span: Range<u64>) -> Self {
        let parts = (!span.is_empty()).then(|| Stretch { span: span.clone(), known: Known::all(span.clone()),
            deletes: None, facts: Facts::default(), answers: vec![], bounds: vec![] });
        Self { span, parts: parts.into_iter().collect() }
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
        self.pieces(span).map(|(k, rows)| k.count(rows)).sum()
    }

    pub fn undecided(&self, span: Range<u64>, id: ConditionId) -> u64 {
        self.pieces(span).map(|(k, rows)| k.undecided(rows, &id)).sum()
    }

    pub fn lacks(&self, span: Range<u64>, id: &ConditionId) -> bool {
        self.pieces(span).any(|(k, rows)| k.undecided(rows, id) > 0)
    }

    pub fn split_at(&self, count: u64, rows: Range<u64>) -> u64 {
        let mut left = count;
        for (known, span) in self.pieces(rows.clone()) {
            let n = known.count(span.clone());
            if left <= n { return known.cut(span.start, left) }
            left -= n;
        }
        rows.end
    }

    /// Divide the crossing stretch without enumerating the suffix.
    fn boundary(&mut self, at: u64) -> usize {
        let i = self.first(at);
        let Some(right) = self.parts.get_mut(i) else { return i };
        if right.span.start >= at { return i }
        #[cfg(test)]
        let size = self.parts.len();
        let right = &mut self.parts[i];
        let mut left = right.clone();
        let has_left = left.within(left.span.start..at);
        if !right.within(at..right.span.end) { self.parts.remove(i); }
        #[cfg(test)]
        crate::tests::work::moved((size - self.parts.len() + usize::from(has_left)) * i.min(size - i));
        if has_left { self.parts.insert(i, left); }
        i + usize::from(has_left)
    }

    pub(crate) fn take(&mut self, at: u64) -> Self {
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

    pub(crate) fn view(&self, span: Range<u64>) -> Self {
        let parts = self.overlapping(span.clone()).cloned().filter_map(|mut s| {
            s.within(span.start.max(s.span.start)..span.end.min(s.span.end)).then_some(s)
        }).collect();
        Self { span, parts }
    }

    pub(super) fn change(&mut self, span: Range<u64>, mut visit: impl FnMut(&mut Stretch)) {
        if span.is_empty() { return }
        let start = self.boundary(span.start);
        let end = self.boundary(span.end);
        let mut write = start;
        for i in start..end {
            let s = &mut self.parts[i];
            s.scope();
            #[cfg(test)]
            TOUCHES.set(TOUCHES.get() + 1);
            visit(s);
            if !s.known.candidates.is_empty() {
                if i != write {
                    #[cfg(test)]
                    crate::tests::work::moved(1);
                    self.parts.swap(i, write);
                }
                write += 1;
            }
        }
        #[cfg(test)]
        if write < end { crate::tests::work::moved(write.min(self.parts.len() - end)); }
        self.parts.drain(write..end);
    }

    /// Best known bound among runs with at least one surviving row.
    pub(crate) fn rank(&self, path: &Path, descending: bool, encode: impl Fn(&vortex_array::scalar::Scalar) -> Option<u64>) -> u64 {
        let mut best = u64::MAX;
        for s in &self.parts {
            let mut at = s.span.start;
            while let Some(row) = s.known.candidates.first_at_or_after(at).filter(|&r| r < s.span.end) {
                at = s.span.end;
                if let Some(rank) = s.facts.rank(path,row,&mut at,descending,&encode) {
                    best = best.min(rank);
                }
            }
        }
        best
    }

    pub fn relevant(&self, span: Range<u64>, c: &Condition, path: &Path) -> bool {
        #[cfg(test)]
        crate::lattice::work::count(|t| t.relevance += 1);
        self.overlapping(span.clone()).any(|s| {
            let mut at = span.start.max(s.span.start);
            let stop = span.end.min(s.span.end);
            while at < stop {
                let mut end = stop;
                if s.facts.relevant(c, path, at, &mut end) && s.known.undecided(at..end, &c.id()) != 0 { return true }
                at = end;
            }
            false
        })
    }

    /// Apply a path once, then judge only whole conjuncts that read it.
    pub fn learn(&mut self, span: Range<u64>, runs: &Runs, slot: Option<&Request>, conditions: &Conditions,
                 ctx: &mut ExecutionCtx) -> SmallVec<[(ConditionId, u64, u64); 2]> {
        let mut results: SmallVec<[_; 2]> = conditions.iter().filter(|c| c.dtype(&runs.path).is_some())
            .map(|c| (c.id(), 0, 0)).collect();
        self.change(span, |s| {
            if !s.facts.meet(s.span.clone(), runs, slot) { return }
            for (id, tested, decided) in &mut results {
                let (n, d) = s.judge(conditions.get(*id), ctx);
                *tested += n;
                *decided += d;
            }
        });
        #[cfg(test)]
        super::implications::observe(self);
        results
    }

    pub fn initialize(&mut self, conditions: &Conditions, ctx: &mut ExecutionCtx) {
        self.recheck(conditions, Condition::unconditional, ctx)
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

    pub(crate) fn resolve(&mut self) -> VortexResult<()> {
        let mut error = Ok(());
        #[cfg(test)]
        let mut gap = false;
        self.parts.retain_mut(|s| {
            if let Some(d) = s.deletes.take_if(|d| d.slot.is_done()) {
                s.scope();
                match d.within(&s.span) {
                    Ok(rows) => s.known.exclude(&rows),
                    Err(e) => error = Err(e),
                }
            }
            let keep = !s.known.candidates.is_empty();
            #[cfg(test)]
            {
                if !keep { gap = true }
                else if gap { crate::tests::work::moved(1) }
            }
            keep
        });
        error
    }

    pub fn finish_evidence(&mut self, conditions: &Conditions) {
        if !conditions.iter().any(Condition::is_advice) {
            for s in &mut self.parts { s.facts = Facts::default() }
        }
    }

    pub fn tighten(&mut self, conditions: &Conditions, ctx: &mut ExecutionCtx) {
        self.recheck(conditions, Condition::is_advice, ctx)
    }

    fn recheck(&mut self, conditions: &Conditions, include: fn(&Condition) -> bool, ctx: &mut ExecutionCtx) {
        if conditions.is_empty() { return }
        self.parts.retain_mut(|s| {
            s.scope();
            for c in conditions.iter().filter(|c| include(c)) { s.judge(c, ctx); }
            !s.known.candidates.is_empty()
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

    pub(crate) fn selected(&self, id: Option<ConditionId>) -> RowSet { self.selection(id, |_| true) }

    fn selection(&self, id: Option<ConditionId>, include: impl Fn(&Stretch) -> bool) -> RowSet {
        #[cfg(test)]
        crate::tests::work::SELECTIONS.set(crate::tests::work::SELECTIONS.get() + 1);
        self.select(self.span.clone(),id,include)
    }

    pub(crate) fn selected_in(&self, span:Range<u64>, id:Option<ConditionId>) -> RowSet {
        self.select(span,id,|_| true)
    }

    fn select(&self, span:Range<u64>, id:Option<ConditionId>, include:impl Fn(&Stretch)->bool) -> RowSet {
        let sets = self.overlapping(span.clone()).filter(|s| include(s)).map(|s| {
            let rows = s.span.start.max(span.start)..s.span.end.min(span.end);
            let live = &s.known.candidates;
            let pass = id.and_then(|id| s.known.get(&id));
            if let (Some(id),Some(pass)) = (id,pass)
                && (pass.len() == live.len() || s.known.undecided(rows.clone(),&id) == 0) {
                return RowSet::empty()
            }
            let live = if live.bounds().is_none_or(|b| rows.start <= b.start && rows.end >= b.end) {
                live.clone()
            } else { live.intersect(&RowSet::from_range(rows)) };
            if let Some(pass) = pass { live.difference(pass) } else { live }
        });
        RowSet::union_all(sets)
    }

    /// Only the tested rows are decided. A later batch, and rows outside
    /// this test's selection, retain their own candidates and proofs.
    pub(crate) fn settle(&mut self, span: Range<u64>, id: Option<ConditionId>, tested: &RowSet, pass: &RowSet) {
        let mut failed = None;
        self.change(span, |s| {
            // Where every row was tested or proven before, the ones that
            // passed are the new selection. Do not form and then subtract
            // their complement.
            if let Some(all) = s.known.candidates.bounds()
                && s.known.candidates.len() == all.end-all.start
            {
                let part = |set:&RowSet| if set.bounds().is_none_or(|r| all.start <= r.start && r.end <= all.end) { set.clone() }
                    else { set.intersect(&RowSet::from_range(all.clone())) };
                let tested = part(tested);
                if tested.is_empty() { return }
                let proven = id.and_then(|id| s.known.get(&id)).cloned();
                let and_proven = |set:RowSet| match &proven { Some(p) => set.union(p), None => set };
                if and_proven(tested).len() == all.end-all.start {
                    let pass = and_proven(part(pass));
                    s.known.keep(pass.clone());
                    if let Some(id) = id && !pass.is_empty() { s.known.record(id,pass); }
                    return
                }
            }
            s.known.exclude(failed.get_or_insert_with(|| tested.difference(pass)));
            if let Some(id) = id {
                let proved = s.known.candidates.intersect(tested);
                if !proved.is_empty() { s.known.record(id, proved); }
            }
        });
    }

    pub(crate) fn keep(&mut self, keep: &RowSet) {
        self.parts.retain_mut(|s| {
            s.scope();
            s.known.keep(s.known.candidates.intersect(&keep.intersect(&RowSet::from_range(s.span.clone()))));
            !s.known.candidates.is_empty()
        });
    }

}

#[cfg(test)]
thread_local! { pub(super) static TOUCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
