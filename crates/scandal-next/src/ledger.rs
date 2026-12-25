//! What the scan has learned about its conditions, evidence and leaves.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::condition::{Condition, ConditionId, Generation};
use crate::policy::{CONSULTED_ROWS, FUTILE, MAX_SKIP, PRIOR_REJECTION};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind { TreeZones, ColumnZones, Values }

#[derive(Default)]
pub struct Ledger(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    filters: FxHashMap<ConditionId, Filter>,
    evidence: FxHashMap<(ConditionId, Kind), Consulted>,
    /// By set of open conditions: sum of the needed shares, and batches.
    waited: FxHashMap<SmallVec<[ConditionId; 4]>, (f64, f64)>,
    /// Bytes and rows of leaves by field.
    leaves: FxHashMap<usize, (u64, u64)>,
}

#[derive(Default)]
struct Filter { rows: u64, rejected: u64, nanos: u64 }

#[derive(Default)]
struct Consulted {
    tested: f64,
    /// Rows decided either way. A true proof also saves reading the column.
    decided: f64,
    excluded: f64,
    futile: u32,
    skip: u32,
    generation: Generation,
}

impl Ledger {
    /// Whether to ask this source. After [`FUTILE`] useless answers in a row the gaps between
    /// attempts double.
    pub fn consult(&self, condition: &Condition, kind: Kind) -> bool {
        let mut inner = self.0.lock();
        let entry = inner.evidence.entry((condition.id(), kind)).or_default();
        let generation = condition.generation();
        if entry.generation != generation {
            *entry = Consulted { generation, ..Default::default() };
        }
        if entry.skip > 0 {
            entry.skip -= 1;
            return false;
        }
        true
    }

    pub fn consulted(&self, condition: ConditionId, kind: Kind, tested: u64, excluded: u64, proven: u64) {
        let decided = excluded + proven;
        let mut inner = self.0.lock();
        let entry = inner.evidence.entry((condition, kind)).or_default();
        let weight = (CONSULTED_ROWS as f64 / tested.max(1) as f64).min(1.0);
        entry.tested += tested as f64 * weight;
        entry.decided += decided as f64 * weight;
        entry.excluded += excluded as f64 * weight;
        entry.futile = if decided > 0 { 0 } else { entry.futile + 1 };
        if entry.futile >= FUTILE {
            entry.skip = 1_u32.checked_shl(entry.futile - FUTILE).unwrap_or(MAX_SKIP).min(MAX_SKIP);
        }
    }

    /// Expected fraction of rows this source decides. The prior counts as 1000 rows.
    pub fn expected(&self, condition: ConditionId, kind: Kind) -> f64 {
        let inner = self.0.lock();
        let (tested, decided) = inner.evidence.get(&(condition, kind)).map_or((0.0, 0.0), |e| (e.tested, e.decided));
        (decided + PRIOR_REJECTION * 1000.0) / (tested + 1000.0)
    }

    pub fn filtered(&self, condition: ConditionId, rows: u64, rejected: u64, nanos: u64) {
        let mut inner = self.0.lock();
        let entry = inner.filters.entry(condition).or_default();
        entry.rows += rows;
        entry.rejected += rejected;
        entry.nanos += nanos;
    }

    /// Work per rejected row, counting a byte to read as a nanosecond.
    pub fn rank(&self, condition: &Condition) -> f64 {
        let inner = self.0.lock();
        let bytes: f64 = condition.fields().iter()
            .filter_map(|field| inner.leaves.get(&field.0))
            .map(|&(bytes, rows)| bytes as f64 / rows.max(1) as f64)
            .sum();
        let (rows, rejected, nanos) = inner.filters.get(&condition.id()).map_or((0, 0, 0), |f| (f.rows, f.rejected, f.nanos));
        // The prior is one nanosecond a field and half the rows rejected, over 1000 rows.
        let cpu = (nanos as f64 + 1000.0 * condition.fields().len() as f64) / (rows as f64 + 1000.0);
        let rejection = (rejected as f64 + 500.0) / (rows as f64 + 1000.0);
        (cpu + bytes) / rejection
    }

    /// Expected share of rows that pass all of these. The prior is half for each.
    pub fn passing(&self, conditions: impl Iterator<Item = ConditionId>) -> f64 {
        let inner = self.0.lock();
        conditions.map(|id| {
            let (rows, rejected) = inner.filters.get(&id).map_or((0, 0), |f| (f.rows, f.rejected));
            1.0 - (rejected as f64 + 50.0) / (rows as f64 + 100.0)
        }).product()
    }

    /// Whether a condition that nobody requires has been worth running.
    pub fn pays(&self, condition: ConditionId) -> bool {
        let inner = self.0.lock();
        inner.filters.get(&condition).is_none_or(|f| f.rows < 10_000 || f.rejected * 100 >= f.rows)
    }

    /// Bytes that waited for these conditions, and how many of them were needed after all.
    pub fn waited(&self, conditions: &[ConditionId], bytes: usize, needed: usize) {
        let mut inner = self.0.lock();
        let entry = inner.waited.entry(conditions.into()).or_default();
        // The first batch weighs as much as the prior.
        entry.0 += needed as f64 / bytes.max(1) as f64;
        entry.1 += 1.0;
    }

    /// Expected share of bytes behind these conditions that will be needed. The prior is half, and
    /// less for conditions that evidence has shown to be selective.
    pub fn useful(&self, conditions: &[ConditionId]) -> f64 {
        let inner = self.0.lock();
        let (needed, batches) = inner.waited.get(conditions).copied().unwrap_or_default();
        let kept = |id: &ConditionId| {
            let seen = [Kind::TreeZones, Kind::ColumnZones, Kind::Values].map(|kind| inner.evidence.get(&(*id, kind)));
            seen.into_iter().flatten().map(|e| 1.0 - e.excluded / e.tested.max(1.0)).product::<f64>()
        };
        (needed + 0.5 * conditions.iter().map(kept).product::<f64>()) / (batches + 1.0)
    }

    /// Bytes and rows of leaves that were found, by field.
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
