//! Per-conjunct `RowSet` `Evidence` and advisory `DynamicFilter` generation tracking (`R15`).
//!
//! Never uses flat 2-bit zone grids, which break when Parquet `ColumnIndex` page boundaries
//! differ across columns within the same row group.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwap;

use crate::kernel::row_set::RowSet;
use crate::plan::traits::{ZoneBounds, ZoneMask};

/// Per-conjunct pruning and satisfaction state stored as exact `RowSet`s over `[0..N)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConjunctEvidence {
    /// Rows proven `false` (`falsify(C_i)` held on zone statistics).
    falsified: RowSet,
    /// Rows proven `true` (`satisfy(C_i)` held via strict 4-part `ExactConstant`).
    satisfied: RowSet,
    /// Last `DynamicFilter` generation incorporated into this conjunct (`0` if static/none).
    evaluated_gen: u64,
}

impl ConjunctEvidence {
    /// Creates empty evidence (all rows `Unknown`) at generation `0`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            falsified: RowSet::Empty,
            satisfied: RowSet::Empty,
            evaluated_gen: 0,
        }
    }

    /// Returns the rows proven `DefinitelyFalse` for this conjunct.
    #[must_use]
    pub const fn falsified(&self) -> &RowSet {
        &self.falsified
    }

    /// Returns the rows proven `DefinitelyTrue` for this conjunct.
    #[must_use]
    pub const fn satisfied(&self) -> &RowSet {
        &self.satisfied
    }

    /// Returns the `DynamicFilter` generation last folded into this conjunct.
    #[must_use]
    pub const fn evaluated_gen(&self) -> u64 {
        self.evaluated_gen
    }

    /// Marks `rows` as `DefinitelyFalse` (monotonic: never resurrects already-falsified rows).
    pub fn add_falsified(&mut self, rows: &RowSet) {
        if !rows.is_empty() {
            self.falsified = self.falsified.union(rows);
            // Falsified rows cannot simultaneously remain satisfied.
            if !self.satisfied.is_empty() {
                self.satisfied = self.satisfied.difference(rows);
            }
        }
    }

    /// Marks `rows` as `DefinitelyTrue` (excluding any rows already proven `DefinitelyFalse`).
    pub fn add_satisfied(&mut self, rows: &RowSet) {
        if !rows.is_empty() {
            let clean = rows.difference(&self.falsified);
            self.satisfied = self.satisfied.union(&clean);
        }
    }

    /// Folds zone-level `falsify` mask (`ZoneMask::live[z] == false` means zone `z` is falsified)
    /// over potentially ragged per-column `ZoneBounds`.
    pub fn apply_falsify_zones(
        &mut self,
        bounds: &ZoneBounds,
        live_zones: &ZoneMask,
        generation: u64,
    ) {
        let mut dead_ranges = Vec::new();
        for (idx, &is_live) in live_zones.live.iter().enumerate() {
            if !is_live
                && let Some(range) = bounds.range(idx)
            {
                dead_ranges.push(range);
            }
        }
        if !dead_ranges.is_empty() {
            self.add_falsified(&RowSet::from_ranges(dead_ranges));
        }
        self.evaluated_gen = self.evaluated_gen.max(generation);
    }

    /// Folds zone-level `satisfy` mask (`ZoneMask::live[z] == true` means zone `z` is satisfied)
    /// over potentially ragged per-column `ZoneBounds`.
    pub fn apply_satisfy_zones(&mut self, bounds: &ZoneBounds, satisfied_zones: &ZoneMask) {
        let mut sat_ranges = Vec::new();
        for (idx, &is_sat) in satisfied_zones.live.iter().enumerate() {
            if is_sat
                && let Some(range) = bounds.range(idx)
            {
                sat_ranges.push(range);
            }
        }
        if !sat_ranges.is_empty() {
            self.add_satisfied(&RowSet::from_ranges(sat_ranges));
        }
    }

    /// Computes the `Unknown` subset within `active` that still requires residual leaf evaluation.
    #[must_use]
    pub fn unknown_in(&self, active: &RowSet) -> RowSet {
        active
            .difference(&self.falsified)
            .difference(&self.satisfied)
    }
}

/// Multi-conjunct `RowSet` evidence across `[C_0 .. C_{m-1}]` for a file or morsel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evidence {
    conjuncts: Vec<ConjunctEvidence>,
    /// Latest `DynamicFilter` generation applied across this `Evidence` (`0` if none).
    evaluated_gen: u64,
}

impl Evidence {
    /// Creates `Evidence` for `num_conjuncts` predicates, all initially `Unknown`.
    #[must_use]
    pub fn new(num_conjuncts: usize) -> Self {
        Self {
            conjuncts: vec![ConjunctEvidence::new(); num_conjuncts],
            evaluated_gen: 0,
        }
    }

    /// Returns the number of tracked conjuncts.
    #[must_use]
    pub fn num_conjuncts(&self) -> usize {
        self.conjuncts.len()
    }

    /// Returns the latest `DynamicFilter` generation folded into this `Evidence`.
    #[must_use]
    pub const fn evaluated_gen(&self) -> u64 {
        self.evaluated_gen
    }

    /// Borrows evidence for conjunct `idx`.
    #[must_use]
    pub fn conjunct(&self, idx: usize) -> Option<&ConjunctEvidence> {
        self.conjuncts.get(idx)
    }

    /// Mutably borrows evidence for conjunct `idx`.
    pub fn conjunct_mut(&mut self, idx: usize) -> Option<&mut ConjunctEvidence> {
        self.conjuncts.get_mut(idx)
    }

    /// Returns surviving candidate rows within `span` after subtracting every conjunct's falsified set.
    #[must_use]
    pub fn surviving_rows(&self, span: Range<u64>) -> RowSet {
        let mut live = RowSet::from_range(span);
        for c in &self.conjuncts {
            if live.is_empty() {
                break;
            }
            live = live.difference(&c.falsified);
        }
        live
    }

    /// Returns `true` if every row in `surviving` is proven `DefinitelyTrue` across all conjuncts
    /// (enabling 0-I/O aggregate summaries under `RowSpace::Dense`).
    #[must_use]
    pub fn all_satisfied(&self, surviving: &RowSet) -> bool {
        if surviving.is_empty() {
            return true;
        }
        self.conjuncts
            .iter()
            .all(|c| surviving.difference(&c.satisfied).is_empty())
    }

    /// Returns indices of conjuncts that still have `Unknown` rows inside `active`.
    #[must_use]
    pub fn remaining_unknown_conjuncts(&self, active: &RowSet) -> Vec<usize> {
        if active.is_empty() {
            return Vec::new();
        }
        self.conjuncts
            .iter()
            .enumerate()
            .filter(|(_, c)| !c.unknown_in(active).is_empty())
            .map(|(idx, _)| idx)
            .collect()
    }

    /// Returns `true` if `current_gen` has advanced beyond `self.evaluated_gen`.
    #[must_use]
    pub const fn needs_dynamic_recheck(&self, current_gen: u64) -> bool {
        current_gen > self.evaluated_gen
    }
}

/// Immutable snapshot published into a lock-free `DynamicFilter`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilterSnapshot {
    /// Monotonically increasing generation (`0` = initial empty snapshot).
    pub generation: u64,
    /// Per-conjunct accumulated falsified `RowSet`s, sorted by `conjunct_idx`.
    pub entries: Vec<(usize, RowSet)>,
}

impl FilterSnapshot {
    /// Initial empty snapshot at generation `0`.
    #[must_use]
    pub const fn initial() -> Self {
        Self {
            generation: 0,
            entries: Vec::new(),
        }
    }

    /// Looks up the accumulated falsified `RowSet` for `conjunct_idx`, if any.
    #[must_use]
    pub fn falsified_for(&self, conjunct_idx: usize) -> Option<&RowSet> {
        self.entries
            .binary_search_by_key(&conjunct_idx, |&(idx, _)| idx)
            .ok()
            .map(|pos| &self.entries[pos].1)
    }
}

/// Lock-free advisory `DynamicFilter` (`ArcSwap<FilterSnapshot>` + monotonic `gen: u64`).
///
/// `Scan` never blocks waiting on `DynamicFilter` and never invalidates already-emitted rows;
/// workers check `generation()` before expensive steps and re-evaluate zone stats when bumped.
#[derive(Debug)]
pub struct DynamicFilter {
    snapshot: ArcSwap<FilterSnapshot>,
    next_gen: AtomicU64,
}

impl Default for DynamicFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl DynamicFilter {
    /// Creates an empty `DynamicFilter` at generation `0`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            snapshot: ArcSwap::from_pointee(FilterSnapshot::initial()),
            next_gen: AtomicU64::new(1),
        }
    }

    /// Returns the latest published generation (`0` if no update has been published).
    #[must_use]
    #[inline]
    pub fn generation(&self) -> u64 {
        self.snapshot.load().generation
    }

    /// Loads the current immutable `FilterSnapshot`.
    #[must_use]
    #[inline]
    pub fn load(&self) -> Arc<FilterSnapshot> {
        self.snapshot.load_full()
    }

    /// Publishes a tightened dynamic filter update on `conjunct_idx` (monotonically unioning with
    /// all previously published conjunct entries without overwriting sibling conjuncts!), returning
    /// the newly assigned generation.
    pub fn publish(&self, conjunct_idx: usize, falsified: RowSet) -> u64 {
        let mut generation = 0u64;
        self.snapshot.rcu(|prev| {
            if generation == 0 {
                generation = self.next_gen.fetch_add(1, Ordering::AcqRel);
            }
            let mut entries = prev.entries.clone();
            match entries.binary_search_by_key(&conjunct_idx, |&(idx, _)| idx) {
                Ok(pos) => {
                    entries[pos].1 = entries[pos].1.union(&falsified);
                }
                Err(pos) => {
                    entries.insert(pos, (conjunct_idx, falsified.clone()));
                }
            }
            Arc::new(FilterSnapshot {
                generation,
                entries,
            })
        });
        generation
    }

    /// Folds all per-conjunct updates from the latest `DynamicFilter` snapshot into `evidence`
    /// when `snap.generation > evidence.evaluated_gen`. Returns `true` if `evidence` advanced.
    pub fn refresh_evidence(&self, evidence: &mut Evidence) -> bool {
        let snap = self.snapshot.load();
        if snap.generation <= evidence.evaluated_gen {
            return false;
        }
        for (conjunct_idx, falsified) in &snap.entries {
            if let Some(conj) = evidence.conjunct_mut(*conjunct_idx) {
                conj.add_falsified(falsified);
                conj.evaluated_gen = snap.generation;
            }
        }
        for conj in &mut evidence.conjuncts {
            conj.evaluated_gen = conj.evaluated_gen.max(snap.generation);
        }
        evidence.evaluated_gen = snap.generation;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn misaligned_ragged_column_zones_and_dynamic_gen() {
        // Col 0 has pages [0..300), [300..700), [700..1000)
        // Col 1 has pages [0..500), [500..1000)
        let bounds_c0 = ZoneBounds::Ragged(Arc::from([0..300, 300..700, 700..1000]));
        let bounds_c1 = ZoneBounds::Ragged(Arc::from([0..500, 500..1000]));

        let mut ev = Evidence::new(2);
        if let Some(c0) = ev.conjunct_mut(0) {
            c0.apply_falsify_zones(
                &bounds_c0,
                &ZoneMask {
                    live: vec![false, true, true],
                },
                0,
            );
            c0.apply_satisfy_zones(
                &bounds_c0,
                &ZoneMask {
                    live: vec![false, false, true],
                },
            );
        }
        if let Some(c1) = ev.conjunct_mut(1) {
            c1.apply_falsify_zones(
                &bounds_c1,
                &ZoneMask {
                    live: vec![true, false],
                },
                0,
            );
        }

        // Surviving intersection of [300..1000) and [0..500) is [300..500).
        let surviving = ev.surviving_rows(0..1000);
        assert_eq!(surviving, RowSet::from_range(300..500));
        assert!(!ev.all_satisfied(&surviving));
        assert_eq!(ev.remaining_unknown_conjuncts(&surviving), vec![0, 1]);

        // Dynamic filter narrows conjunct 0 by falsifying [300..450), then conjunct 1 by [480..500)
        // WITHOUT overwriting conjunct 0!
        let df = DynamicFilter::new();
        let g1 = df.publish(0, RowSet::from_range(300..450));
        assert!(ev.needs_dynamic_recheck(g1));
        assert!(df.refresh_evidence(&mut ev));
        assert!(!ev.needs_dynamic_recheck(g1));
        assert_eq!(ev.surviving_rows(0..1000), RowSet::from_range(450..500));

        let g2 = df.publish(1, RowSet::from_range(480..500));
        assert!(ev.needs_dynamic_recheck(g2));
        assert!(df.refresh_evidence(&mut ev));
        assert!(!ev.needs_dynamic_recheck(g2));
        assert_eq!(ev.surviving_rows(0..1000), RowSet::from_range(450..480));
    }
}
