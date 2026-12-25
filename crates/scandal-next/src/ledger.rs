//! What the scan has learned about its conditions, evidence and leaves.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::condition::{Condition, ConditionId, Generation};
use crate::policy::{FUTILE, MAX_SKIP, PRIOR_REJECTION, TRIAL_SHARE};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind { TreeZones, ColumnZones, Values }

/// Which rows a condition is evaluated on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    /// The candidates, so their columns are filtered first.
    Survivors,
    /// All rows that the columns were read for, in whatever encoding they have.
    Whole,
}

#[derive(Default)]
pub struct Ledger(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    /// Rows of the files that a limited scan opened, and their number.
    opened: (u64, u64),
    filters: FxHashMap<ConditionId, Filter>,
    /// Of all conditions, for one that has not been evaluated on whole columns.
    whole: Cost,
    evidence: FxHashMap<(ConditionId, Kind), Consulted>,
    /// By set of open conditions: sum of the needed shares, and batches.
    waited: FxHashMap<SmallVec<[ConditionId; 4]>, (f64, f64)>,
    /// Bytes and rows of leaves by column.
    leaves: FxHashMap<usize, (u64, u64)>,
}

#[derive(Default)]
struct Filter {
    rows: u64,
    rejected: u64,
    nanos: u64,
    /// By [`Form`].
    forms: [Cost; 2],
    /// Expected excess of evaluating in the form that looked worse, to measure it again.
    tried: f64,
    patience: Patience,
}

impl Filter {
    fn renew(&mut self, generation: Generation) {
        if self.patience.renew(generation) {
            (self.rows, self.rejected, self.nanos) = (0, 0, 0);
        }
    }
}

/// Nanoseconds a row in the last two runs. Whatever disturbs a run makes it longer, and the first
/// one is always cold, so the lower counts, and nothing does before the second.
#[derive(Clone, Copy, Default)]
struct Cost(Option<f64>, Option<f64>);

impl Cost {
    fn add(&mut self, rows: u64, nanos: u64) {
        if nanos > 0 {
            *self = Self(Some(nanos as f64 / rows.max(1) as f64), self.0);
        }
    }
    fn per_row(&self) -> Option<f64> { Some(self.0?.min(self.1?)) }
}

/// When to ask again what has been of no use. After [`FUTILE`] useless answers in a row the gaps
/// between attempts double. A dynamic condition that has tightened starts afresh.
#[derive(Default)]
struct Patience { futile: u32, skip: u32, generation: Generation }

impl Patience {
    /// Whether the condition has changed since.
    fn renew(&mut self, generation: Generation) -> bool {
        let changed = self.generation != generation;
        if changed {
            *self = Self { generation, ..Default::default() };
        }
        changed
    }
    fn try_now(&mut self) -> bool {
        let now = self.skip == 0;
        self.skip = self.skip.saturating_sub(1);
        now
    }
    fn answered(&mut self, useful: bool) {
        if useful {
            self.futile = 0;
            self.skip = 0;
            return;
        }
        self.futile = self.futile.saturating_add(1);
        if self.futile >= FUTILE {
            self.skip = 1_u32.checked_shl(self.futile - FUTILE).unwrap_or(MAX_SKIP).min(MAX_SKIP);
        }
    }
}

#[derive(Default)]
struct Consulted {
    tested: f64,
    /// Rows decided either way. A true proof also saves reading the column.
    decided: f64,
    patience: Patience,
}

impl Ledger {
    /// Whether to ask this source.
    pub fn consult(&self, condition: &Condition, kind: Kind) -> bool {
        let mut inner = self.0.lock();
        let entry = inner.evidence.entry((condition.id(), kind)).or_default();
        if entry.patience.renew(condition.generation()) {
            (entry.tested, entry.decided) = (0.0, 0.0);
        }
        entry.patience.try_now()
    }

    /// `tested` is None if that many addresses need not hold rows, and then all that counts is whether
    /// it was of use. Later discharges credit decisions with zero additional rows tested.
    pub fn consulted(&self, (condition, generation): (ConditionId, Generation), kind: Kind, tested: Option<u64>, decided: u64) {
        let mut inner = self.0.lock();
        let entry = inner.evidence.entry((condition, kind)).or_default();
        if generation != entry.patience.generation { return }
        entry.patience.answered(decided > 0);
        if let Some(tested) = tested {
            entry.tested += tested as f64;
            entry.decided += decided as f64;
        }
    }

    /// Expected fraction of rows this source decides. The prior counts as 1000 rows.
    pub fn expected(&self, condition: ConditionId, kind: Kind) -> f64 {
        let inner = self.0.lock();
        let (tested, decided) = inner.evidence.get(&(condition, kind)).map_or((0.0, 0.0), |e| (e.tested, e.decided));
        (decided + PRIOR_REJECTION * 1000.0) / (tested + 1000.0)
    }

    /// What evaluating the condition is expected to take least for, on `candidates` or on all `rows`.
    /// Both are measured, so the form that looks worse is tried again when that is expected to cost a
    /// small part of the time the condition has taken.
    pub fn form(&self, condition: ConditionId, candidates: u64, rows: u64) -> Form {
        if candidates == rows {
            return Form::Whole;
        }
        let mut inner = self.0.lock();
        let others = inner.whole.per_row();
        let Some(entry) = inner.filters.get_mut(&condition) else { return Form::Survivors };
        let [survivors, whole] = entry.forms.map(|cost| cost.per_row());
        let Some(survivors) = survivors else { return Form::Survivors };
        // A row in place takes no longer than one that is taken out first, if nothing else is known.
        let whole = whole.or(others).unwrap_or(survivors) * rows as f64;
        let survivors = survivors * candidates as f64;
        let excess = (whole - survivors).abs();
        let again = entry.tried + excess <= entry.nanos as f64 * TRIAL_SHARE;
        entry.tried += if again { excess } else { 0.0 };
        if (whole < survivors) != again { Form::Whole } else { Form::Survivors }
    }

    /// `rows` were tested, and `evaluated` is how many it took in this form.
    pub fn filtered(&self, (condition, generation): (ConditionId, Generation), form: Form, evaluated: u64, rows: u64, rejected: u64, nanos: u64) {
        let mut inner = self.0.lock();
        let Inner { filters, whole, .. } = &mut *inner;
        let entry = filters.entry(condition).or_default();
        if generation < entry.patience.generation { return }
        entry.renew(generation);
        if form == Form::Whole {
            whole.add(evaluated, nanos);
        }
        entry.rows += rows;
        entry.rejected += rejected;
        entry.nanos += nanos;
        entry.forms[form as usize].add(evaluated, nanos);
        entry.patience.answered(rejected * 100 >= rows);
    }

    /// Work per rejected row, counting a byte to read of the columns it takes as a nanosecond.
    pub fn rank(&self, condition: &Condition, takes: &[usize]) -> f64 {
        let inner = self.0.lock();
        let bytes: f64 = takes.iter()
            .filter_map(|column| inner.leaves.get(column))
            .map(|&(bytes, rows)| bytes as f64 / rows.max(1) as f64)
            .sum();
        let (rows, rejected, nanos) = inner.filters.get(&condition.id()).map_or((0, 0, 0), |f| (f.rows, f.rejected, f.nanos));
        // The prior is one nanosecond a field and half the rows rejected, over 1000 rows.
        let cpu = (nanos as f64 + 1000.0 * condition.fields().len() as f64) / (rows as f64 + 1000.0);
        let rejection = (rejected as f64 + 500.0) / (rows as f64 + 1000.0);
        (cpu + bytes) / rejection
    }

    pub fn opened(&self, rows: u64) {
        let mut inner = self.0.lock();
        inner.opened = (inner.opened.0.saturating_add(rows), inner.opened.1 + 1);
    }

    /// Mean rows of a file, once one is open.
    pub fn rows_per_file(&self) -> Option<f64> {
        let (rows, files) = self.0.lock().opened;
        (files > 0).then(|| rows as f64 / files as f64)
    }

    /// Expected share of rows that pass all of these. The prior is half for each.
    pub fn passing(&self, conditions: impl Iterator<Item = ConditionId>) -> f64 {
        let inner = self.0.lock();
        conditions.map(|id| {
            let (rows, rejected) = inner.filters.get(&id).map_or((0, 0), |f| (f.rows, f.rejected));
            1.0 - (rejected as f64 + 50.0) / (rows as f64 + 100.0)
        }).product()
    }

    /// Whether to evaluate a condition that nobody requires.
    pub fn pays(&self, condition: &Condition) -> bool {
        let mut inner = self.0.lock();
        let entry = inner.filters.entry(condition.id()).or_default();
        entry.renew(condition.generation());
        entry.patience.try_now()
    }

    /// Bytes that waited for these conditions, and how many of them were needed after all.
    pub fn waited(&self, conditions: &[ConditionId], bytes: usize, needed: usize) {
        let mut inner = self.0.lock();
        let entry = inner.waited.entry(conditions.into()).or_default();
        // The first batch weighs as much as the prior.
        entry.0 += needed as f64 / bytes.max(1) as f64;
        entry.1 += 1.0;
    }

    /// Expected share of bytes behind these conditions that will be needed. The prior is half: it is
    /// about the rows that evidence has left, so what evidence excluded says nothing of them.
    pub fn useful(&self, conditions: &[ConditionId]) -> f64 {
        let (needed, batches) = self.0.lock().waited.get(conditions).copied().unwrap_or_default();
        (needed + 0.5) / (batches + 1.0)
    }

    /// Bytes and rows of leaves that were found, by column.
    pub fn leaves(&self, found: impl Iterator<Item = (usize, (usize, u64))>) {
        let mut inner = self.0.lock();
        for (field, (bytes, rows)) in found {
            let entry = inner.leaves.entry(field).or_default();
            entry.0 += bytes as u64;
            entry.1 += rows;
        }
    }

    /// None until a leaf of any of these fields has been seen.
    pub fn bytes_per_row(&self, fields: impl Iterator<Item = usize>) -> Option<f64> {
        let inner = self.0.lock();
        fields.filter_map(|field| inner.leaves.get(&field)).map(|&(bytes, rows)| bytes as f64 / rows.max(1) as f64).reduce(|a, b| a + b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_with_frozen_clock() {
        let ledger = Ledger::default();
        for _ in 0..4 {
            let form = ledger.form(ConditionId(0), 1, 100000);
            assert_eq!(form, Form::Survivors);
            ledger.filtered((ConditionId(0), 0), form, 1, 1, 1, 0);
        }
    }

    #[test]
    fn useful_answer_cancels_backoff() {
        let mut patience = Patience::default();
        for _ in 0..FUTILE { patience.answered(false); }
        patience.answered(true);
        assert!(patience.try_now());
    }

    #[test]
    fn stale_answers_after_renewal() {
        let ledger = Ledger::default();
        let id = ConditionId(0);
        ledger.0.lock().filters.entry(id).or_default().patience.renew(1);
        for _ in 0..FUTILE { ledger.filtered((id, 0), Form::Whole, 100, 100, 0, 100); }
        assert!(ledger.0.lock().filters[&id].patience.skip == 0);
    }

    #[test]
    fn stale_evidence_after_renewal() {
        let ledger = Ledger::default();
        let key = (ConditionId(0), Kind::Values);
        ledger.0.lock().evidence.entry(key).or_default().patience.renew(1);
        ledger.consulted((key.0, 0), key.1, Some(100), 0);
        assert_eq!(ledger.0.lock().evidence[&key].tested, 0.0);
    }
}
