//! Monotone evidence for one binding and one physical partition.
//!
//! Both inline and deferred evaluation feed the same reduction. A result may remove
//! candidates immediately. Only a static proof can remove a residual predicate.
//! Applying it to a narrower selection (such as a sibling filter's output) must
//! never restore a row.

use vortex_mask::Mask;

use super::ProofStrength;
use crate::plan::{ConjunctSatisfaction, IndexEvidence, RowSet, ZoneBounds};

#[derive(Debug)]
pub(in crate::scan) struct EvidenceProgress {
    // Dense storage is justified only after the first actual rejection.
    zone_count: usize,
    rejected: Vec<Option<ProofStrength>>,
    remaining: usize,
    satisfied: Vec<Option<Mask>>,
    candidates: Option<RowSet>,
    dynamic_index: bool,
}

pub(in crate::scan) struct RegionDecision {
    pub rows: RowSet,
    pub restricted: bool,
    pub live: Vec<bool>,
    pub satisfied: Vec<Option<Mask>>,
    pub static_pruned: u64,
    pub dynamic_pruned: u64,
}

impl EvidenceProgress {
    pub(in crate::scan) fn new(zones: usize, conjuncts: usize) -> Self {
        Self {
            zone_count: zones,
            rejected: Vec::new(),
            remaining: zones,
            satisfied: vec![None; conjuncts],
            candidates: None,
            dynamic_index: false,
        }
    }

    pub(in crate::scan) fn exhausted(&self) -> bool {
        self.remaining == 0 || self.candidates.as_ref().is_some_and(RowSet::is_empty)
    }

    /// A selected lease can be empty after intersecting two nonempty facts.
    /// Only pending acquisitions need to retain this initial restriction.
    pub(in crate::scan) fn restrict_acquisition(&mut self, active: &RowSet, row_count: u64) {
        if active.len() != row_count {
            self.candidates = Some(active.clone());
        }
    }

    pub(in crate::scan) fn exhausted_in(&self, bounds: &ZoneBounds) -> bool {
        if self.exhausted() {
            return true;
        }
        let Some(candidates) = &self.candidates else {
            return false;
        };
        self.remaining < self.zone_count
            && !self.rejected.iter().enumerate().any(|(z, rejection)| {
                rejection.is_none()
                    && bounds
                        .range(z)
                        .is_some_and(|span| candidates.overlaps_range(span))
            })
    }

    pub(in crate::scan) fn falsify(&mut self, mask: &Mask, strength: ProofStrength) {
        if mask.len() != self.zone_count || mask.true_count() == 0 {
            return;
        }
        if self.rejected.is_empty() {
            self.rejected.resize(self.zone_count, None);
        }
        for (z, slot) in self.rejected.iter_mut().enumerate() {
            if slot.is_none() && mask.value(z) {
                *slot = Some(strength);
                self.remaining -= 1;
            }
        }
    }

    pub(in crate::scan) fn satisfy(&mut self, idx: usize, mask: Mask, strength: ProofStrength) {
        if strength == ProofStrength::Static && mask.len() == self.zone_count {
            self.satisfied[idx] = Some(mask);
        }
    }

    pub(in crate::scan) fn proven(&self, idx: usize) -> bool {
        self.satisfied[idx].as_ref().is_some_and(|mask| {
            mask.true_count() == mask.len()
                || (self.remaining < mask.len()
                    && self
                        .rejected
                        .iter()
                        .enumerate()
                        .all(|(z, reason)| reason.is_some() || mask.value(z)))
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
                self.satisfied[idx] = Some(Mask::new_true(self.zone_count));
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
            && self
                .satisfied
                .iter()
                .flatten()
                .all(|mask| mask.true_count() == 0)
    }

    /// Decide against the current live rows, which can narrow while probes run.
    pub(in crate::scan) fn finish(
        self,
        bounds: &ZoneBounds,
        active: &RowSet,
        residuals: &mut [ConjunctSatisfaction],
    ) -> RegionDecision {
        let mut static_pruned = 0;
        let mut dynamic_pruned = 0;
        let mut ranges = Vec::new();
        let mut live = Vec::with_capacity(bounds.len());
        let narrowed = self.candidates.as_ref().map(|c| active.intersect(c));
        let candidates = narrowed.as_ref().unwrap_or(active);
        for z in 0..self.zone_count {
            let reason = self.rejected.get(z).copied().flatten();
            let Some(span) = bounds.range(z) else {
                // Only checked bounds reach planning.
                unreachable!("missing physical zone");
            };
            let keep = reason.is_none() && candidates.overlaps_range(span.clone());
            live.push(keep);
            if keep {
                if self.remaining < bounds.len() {
                    ranges.push(span);
                }
            } else if active.overlaps_range(span) {
                if reason.map_or(self.dynamic_index, |r| r == ProofStrength::Dynamic) {
                    dynamic_pruned += 1;
                } else {
                    static_pruned += 1;
                }
            }
        }
        let rows = if self.remaining < bounds.len() {
            candidates.intersect(&RowSet::from_ranges(ranges))
        } else {
            narrowed.unwrap_or_else(|| active.clone())
        };
        if !rows.is_empty() {
            for (slot, proof) in residuals.iter_mut().zip(&self.satisfied) {
                let Some(mask) = proof else { continue };
                if slot.is_all() || mask.true_count() == 0 {
                    continue;
                }
                if live
                    .iter()
                    .enumerate()
                    .all(|(z, keep)| !keep || mask.value(z))
                {
                    *slot = ConjunctSatisfaction::All;
                } else {
                    let spans: Vec<_> = live
                        .iter()
                        .enumerate()
                        .filter(|(z, keep)| **keep && mask.value(*z))
                        .filter_map(|(z, _)| bounds.range(z))
                        .collect();
                    slot.merge_satisfied(&RowSet::from_ranges(spans), &rows);
                }
            }
        }
        RegionDecision {
            rows,
            restricted: self.candidates.is_some(),
            live,
            satisfied: self.satisfied,
            static_pruned,
            dynamic_pruned,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completing_a_probe_never_restores_a_siblings_rows() {
        let bounds = ZoneBounds::Fixed {
            zone_len: 3,
            row_count: 9,
        };
        for strength in [
            ProofStrength::Static,
            ProofStrength::NullableParent,
            ProofStrength::Dynamic,
        ] {
            let mut progress = EvidenceProgress::new(3, 2);
            progress.falsify(
                &Mask::from_iter([false, true, false]),
                ProofStrength::Static,
            );
            progress.index(1, IndexEvidence::Exact(RowSet::from_range(2..9)), strength);
            let mut proofs = [ConjunctSatisfaction::None, ConjunctSatisfaction::None];
            let outcome = progress.finish(
                &bounds,
                &RowSet::from_indices(vec![0, 2, 3, 8]),
                &mut proofs,
            );
            assert_eq!(outcome.rows.to_runs_vec(), [2..3, 8..9]);
            assert_eq!(outcome.live, [true, false, true]);
            assert_eq!(outcome.static_pruned, 1);
            assert_eq!(proofs[1].is_all(), strength == ProofStrength::Static);
        }
    }

    #[test]
    fn stop_when_only_selected_zone_is_falsified() {
        let bounds = ZoneBounds::Fixed {
            zone_len: 5,
            row_count: 10,
        };
        let mut progress = EvidenceProgress::new(2, 2);
        progress.restrict_acquisition(&RowSet::from_indices(vec![1, 3, 8]), 10);
        progress.index(
            0,
            IndexEvidence::Candidates(RowSet::from_range(4..10)),
            ProofStrength::Static,
        );
        assert!(!progress.exhausted_in(&bounds));
        progress.falsify(&Mask::from_iter([false, true]), ProofStrength::Static);
        assert!(progress.exhausted_in(&bounds));
    }

    #[test]
    fn disjoint_indexes_finish_before_the_next_acquisition() {
        let mut progress = EvidenceProgress::new(2, 3);
        for (i, span) in [0..5, 5..10].into_iter().enumerate() {
            progress.index(
                i,
                IndexEvidence::Candidates(RowSet::from_range(span)),
                ProofStrength::Static,
            );
            assert_eq!(progress.exhausted(), i == 1);
        }
    }
}
