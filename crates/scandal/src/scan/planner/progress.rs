//! Combine independent evidence in physical coordinates. The ordinal sets
//! belong to one validated partition. Only row selections and discharged
//! predicates travel on to children, which may have entirely different cuts.

#[cfg(test)]
mod tests;

use vortex_mask::Mask;

use super::ProofStrength;
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{ConjunctSatisfaction, IndexEvidence, RowSet, ZoneBounds};

#[derive(Debug)]
pub(in crate::scan) struct PruningEvidence {
    zone_count: usize,
    rejected: ZoneSet,
    dynamic: ZoneSet,
    satisfied: Vec<Option<ZoneSet>>,
    candidates: Option<RowSet>,
    dynamic_index: bool,
}

pub(in crate::scan) struct PruningResult {
    pub candidate_rows: RowSet,
    pub restricted: bool,
    pub live_zones: ZoneSet,
    pub static_zones_pruned: u64,
    pub dynamic_zones_pruned: u64,
}

impl PruningEvidence {
    pub(in crate::scan) fn new(zones: usize, conjuncts: usize) -> Self {
        Self {
            zone_count: zones,
            rejected: ZoneSet::default(),
            dynamic: ZoneSet::default(),
            satisfied: vec![None; conjuncts],
            candidates: None,
            dynamic_index: false,
        }
    }

    pub(in crate::scan) fn exhausted(&self) -> bool {
        self.rejected.count() == self.zone_count
            || self.candidates.as_ref().is_some_and(RowSet::is_empty)
    }

    pub(in crate::scan) fn restrict_acquisition(&mut self, active: &RowSet, row_count: u64) {
        if active.len() != row_count {
            self.candidates = Some(active.clone());
        }
    }

    pub(in crate::scan) fn exhausted_in(&self, bounds: &ZoneBounds) -> bool {
        self.exhausted()
            || (!self.rejected.is_empty()
                && self.candidates.as_ref().is_some_and(|rows| {
                    ZoneSet::touched(bounds, rows)
                        .difference(&self.rejected)
                        .is_empty()
                }))
    }

    pub(in crate::scan) fn falsify(&mut self, mask: &Mask, strength: ProofStrength) {
        if mask.len() != self.zone_count || mask.all_false() {
            return;
        }
        let incoming = ZoneSet::from_mask(mask.clone());
        // Attribute each rejected zone to the first proof that removed it.
        if strength == ProofStrength::Dynamic {
            self.dynamic = self.dynamic.union(&incoming.difference(&self.rejected));
        }
        self.rejected = self.rejected.union(&incoming);
    }

    pub(in crate::scan) fn satisfy(&mut self, idx: usize, mask: Mask, strength: ProofStrength) {
        if strength == ProofStrength::Static && mask.len() == self.zone_count && !mask.all_false() {
            self.satisfied[idx] = Some(ZoneSet::from_mask(mask));
        }
    }

    pub(in crate::scan) fn proven(&self, idx: usize) -> bool {
        self.satisfied[idx].as_ref().is_some_and(|proof| {
            proof.count() == self.zone_count
                || (!self.rejected.is_empty()
                    && self.rejected.union(proof).count() == self.zone_count)
        })
    }

    pub(in crate::scan) fn index(
        &mut self,
        idx: usize,
        result: IndexEvidence,
        strength: ProofStrength,
    ) {
        let rows = match strength.restrict(result) {
            IndexEvidence::Unknown => return,
            IndexEvidence::Candidates(rows) => rows,
            IndexEvidence::Exact(rows) => {
                self.satisfied[idx] = Some(ZoneSet::from_mask(Mask::new_true(self.zone_count)));
                rows
            }
        };
        self.dynamic_index |= strength == ProofStrength::Dynamic;
        self.candidates = Some(match self.candidates.take() {
            Some(previous) => previous.intersect(&rows),
            None => rows,
        });
    }

    pub(in crate::scan) fn unchanged(&self) -> bool {
        self.rejected.is_empty()
            && self.candidates.is_none()
            && self.satisfied.iter().all(Option::is_none)
    }

    /// Intersect with the current selection, which may have narrowed while
    /// probes ran. Never enumerate all the other zones of a sparse hit.
    pub(in crate::scan) fn finish(
        self,
        bounds: &ZoneBounds,
        active: &RowSet,
        residuals: &mut [ConjunctSatisfaction],
    ) -> PruningResult {
        let touched = ZoneSet::touched(bounds, active);
        let (candidates, selected) = match &self.candidates {
            Some(index) => {
                let rows = active.intersect(index);
                let selected = ZoneSet::touched(bounds, &rows);
                (rows, selected)
            }
            None => (active.clone(), touched.clone()),
        };
        let rejected = selected.intersection(&self.rejected);
        let live = selected.difference(&rejected);
        let rows = if live.is_empty() {
            RowSet::empty()
        } else if rejected.is_empty() {
            candidates
        } else {
            candidates.difference(&rejected.rows(bounds))
        };
        let removed = touched.count() - live.count();
        let mut dynamic_pruned = touched.intersection(&self.dynamic).count();
        if self.dynamic_index {
            dynamic_pruned += removed - touched.intersection(&self.rejected).count();
        }
        if !live.is_empty() {
            for (slot, proof) in residuals.iter_mut().zip(self.satisfied) {
                let Some(proof) = proof else { continue };
                if slot.is_all() {
                    continue;
                }
                let covered = live.intersection(&proof);
                if covered.count() == live.count() {
                    *slot = ConjunctSatisfaction::All;
                } else if !covered.is_empty() {
                    slot.merge_satisfied(&covered.rows(bounds), &rows);
                }
            }
        }
        PruningResult {
            candidate_rows: rows,
            restricted: self.candidates.is_some(),
            live_zones: live,
            static_zones_pruned: (removed - dynamic_pruned) as u64,
            dynamic_zones_pruned: dynamic_pruned as u64,
        }
    }
}
