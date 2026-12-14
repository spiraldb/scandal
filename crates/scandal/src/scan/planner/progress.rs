//! Combine independent evidence in physical coordinates. The ordinal sets
//! belong to one validated partition. Only row selections and discharged
//! predicates travel on to children, which may have entirely different cuts.

#[cfg(test)]
mod tests;

use std::borrow::Cow;

use rustc_hash::FxHashMap;
use vortex_mask::Mask;

use super::{ProofStrength, Selection};
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{ConjunctSatisfaction, IndexEvidence, RowSet, ZoneBounds};

#[derive(Debug)]
pub(in crate::scan) struct PruningEvidence {
    zone_count: usize,
    rejected: ZoneSet,
    dynamic: ZoneSet,
    // A field probe usually contributes to just one slot. Only the lease
    // owns a dense satisfaction vector across all predicates.
    first: Option<(usize, ZoneSet)>,
    others: FxHashMap<usize, ZoneSet>,
    candidates: Option<RowSet>,
    exact: smallvec::SmallVec<[usize; 2]>,
}

pub(in crate::scan) struct PruningResult {
    pub candidate_rows: RowSet,
    pub restricted: bool,
    pub live_zones: ZoneSet,
    pub static_zones_pruned: u64,
    pub dynamic_zones_pruned: u64,
}

impl PruningEvidence {
    pub(in crate::scan) fn new(zones: usize) -> Self {
        Self {
            zone_count: zones,
            rejected: ZoneSet::default(),
            dynamic: ZoneSet::default(),
            first: None,
            others: FxHashMap::default(),
            candidates: None,
            exact: Default::default(),
        }
    }

    pub(in crate::scan) fn exhausted(&self) -> bool {
        (self.zone_count != 0 && self.rejected.count() == self.zone_count)
            || self.candidates.as_ref().is_some_and(RowSet::is_empty)
    }

    pub(in crate::scan) fn restrict_acquisition(&mut self, active: &RowSet, row_count: u64) {
        if active.len() != row_count {
            self.candidates = Some(active.clone());
        }
    }

    pub(in crate::scan) fn exhausted_in<'a>(
        &self,
        bounds: impl Into<Option<&'a ZoneBounds>>,
    ) -> bool {
        let Some(bounds) = bounds.into() else {
            return self.exhausted();
        };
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
            let incoming = ZoneSet::from_mask(mask);
            match self.first.as_mut() {
                None => self.first = Some((idx, incoming)),
                Some((first, proof)) if *first == idx => *proof = proof.union(&incoming),
                Some(_) => {
                    self.others
                        .entry(idx)
                        .and_modify(|previous| *previous = previous.union(&incoming))
                        .or_insert(incoming);
                }
            }
        }
    }

    fn satisfied(&self, idx: usize) -> Option<&ZoneSet> {
        match &self.first {
            Some((first, proof)) if *first == idx => Some(proof),
            _ => self.others.get(&idx),
        }
    }

    pub(in crate::scan) fn proven(&self, idx: usize) -> bool {
        self.exact.contains(&idx)
            || self.satisfied(idx).is_some_and(|proof| {
                proof.count() == self.zone_count
                    || (!self.rejected.is_empty()
                        && self.rejected.union(proof).count() == self.zone_count)
            })
    }

    /// Price a cold input before publishing the resident facts. Keep masks
    /// in zone coordinates and expand only zones touched by this predicate.
    pub(in crate::scan) fn preview<'a>(
        &self,
        idx: usize,
        bounds: Option<&ZoneBounds>,
        demand: Cow<'a, RowSet>,
    ) -> Cow<'a, RowSet> {
        let Some(bounds) = bounds else { return demand };
        let proof = self.satisfied(idx);
        if self.rejected.is_empty() && proof.is_none() {
            return demand;
        }
        let touched = ZoneSet::touched(bounds, &demand);
        let mut unresolved = touched.difference(&self.rejected);
        if let Some(proof) = proof {
            unresolved = unresolved.difference(proof);
        }
        if unresolved.count() == touched.count() {
            demand
        } else {
            Cow::Owned(demand.intersect(&unresolved.rows(bounds)))
        }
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
                self.exact.push(idx);
                rows
            }
        };
        self.candidates = Some(match self.candidates.take() {
            Some(previous) => previous.intersect(&rows),
            None => rows,
        });
    }

    pub(in crate::scan) fn unchanged(&self) -> bool {
        self.rejected.is_empty() && self.candidates.is_none() && self.first.is_none()
    }

    /// Intersect with the current selection, which may have narrowed while
    /// probes ran. Never enumerate all the other zones of a sparse hit.
    pub(in crate::scan) fn finish<'a>(
        self,
        bounds: impl Into<Option<&'a ZoneBounds>>,
        active: &RowSet,
        residuals: &mut [ConjunctSatisfaction],
    ) -> PruningResult {
        let candidates = self
            .candidates
            .as_ref()
            .map_or_else(|| active.clone(), |index| active.intersect(index));
        if !candidates.is_empty() {
            for idx in self.exact {
                Selection::new(&candidates, residuals).resolve(idx, None);
            }
        }
        let Some(bounds) = bounds.into() else {
            return PruningResult {
                candidate_rows: candidates,
                restricted: self.candidates.is_some(),
                live_zones: ZoneSet::default(),
                static_zones_pruned: 0,
                dynamic_zones_pruned: 0,
            };
        };
        let touched = ZoneSet::touched(bounds, active);
        let selected = if self.candidates.is_some() {
            ZoneSet::touched(bounds, &candidates)
        } else {
            touched.clone()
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
        // Only rejected zone proofs count here. A lookup can narrow a
        // selection regardless of any incidental partition of that domain.
        let removed = touched.intersection(&self.rejected).count();
        let dynamic_pruned = touched.intersection(&self.dynamic).count();
        if !live.is_empty() {
            for (idx, proof) in self.first.into_iter().chain(self.others) {
                if residuals.get(idx).is_none_or(ConjunctSatisfaction::is_all) {
                    continue;
                }
                let covered = live.intersection(&proof);
                if covered.count() == live.count() {
                    Selection::new(&rows, residuals).resolve(idx, None);
                } else if !covered.is_empty() {
                    Selection::new(&rows, residuals).prove(idx, &covered.rows(bounds));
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
