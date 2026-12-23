//! Open-time pruning in one physical domain. Each proof retains its own
//! partition. Only surviving rows pass between unrelated partitions.

use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_array::ExecutionCtx;
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::ProofStrength;
use super::progress::PruningEvidence;
use crate::compile::CompiledConjunct;
use crate::compile::evidence::{CompiledProof, ResidentProof, ZoneFacts};
use crate::format::ExpansionRequest;
use crate::plan::{RowSet, ZoneBounds, ZoneSource};

/// Candidate rows still require predicate evaluation. Counts describe only
/// zones touched by candidates at the time each proof was applied.
pub struct ResidentSelection {
    pub candidates: RowSet,
    pub static_zones_pruned: u64,
    pub dynamic_zones_pruned: u64,
}

impl ResidentSelection {
    #[must_use]
    pub fn all(rows: u64) -> Self {
        Self {
            candidates: RowSet::from_range(0..rows),
            static_zones_pruned: 0,
            dynamic_zones_pruned: 0,
        }
    }

    /// Standalone pruning without execution-local dynamic bindings.
    pub fn evaluate(
        rows: u64,
        conjuncts: &[CompiledConjunct],
        resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<Arc<ZoneFacts>>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        Self::select(rows, conjuncts, &[], resolve, ctx)
    }

    /// Apply static proofs first so snapshot credit is incremental even
    /// when the original predicates are interleaved.
    pub fn for_request(
        rows: u64,
        request: &ExpansionRequest,
        resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<Arc<ZoneFacts>>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        if !request.allows_open_pruning() {
            return Ok(Self::all(rows));
        }
        Self::select(
            rows,
            request.open_conjuncts(),
            request.dynamic_slots(),
            resolve,
            ctx,
        )
    }

    /// Publish native proofs ahead of another independent dependency. Only
    /// the worker knows which rows are live and can account for exclusions.
    pub fn before_expansion(
        mut data: Arc<crate::Plan>,
        rows: u64,
        request: &ExpansionRequest,
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<Arc<ZoneFacts>>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Arc<crate::Plan>> {
        // The outermost source is visited first. Keep static credit ahead of snapshots.
        for (_, proof) in Self::proofs(request.open_conjuncts(), request.dynamic_slots()).rev() {
            if let Some(result) = proof.evaluate_resident(rows, &mut resolve, ctx)?
                && result.mask.true_count() != 0
            {
                data = Arc::new(crate::Plan::zoned(
                    data,
                    Arc::new(RegionProof {
                        expression: proof.raw_proof.clone(),
                        result,
                    }),
                ));
            }
        }
        Ok(data)
    }

    /// Bind static satisfaction once across a physical directory. Only a
    /// proof covering the entire child can discharge a predicate before
    /// that child is expanded. Partial coverage stays with the ordinary
    /// row-level evaluator.
    pub fn partition_proofs(
        rows: u64,
        partitions: impl Iterator<Item = (usize, Range<u64>)>,
        request: &ExpansionRequest,
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<Arc<ZoneFacts>>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<(usize, Arc<dyn ZoneSource>)>> {
        if !request.allows_open_pruning() {
            return Ok(Vec::new());
        }
        #[expect(
            clippy::mutable_key_type,
            reason = "ExactBoundExpr keys use immutable expression identity"
        )]
        let mut satisfied = FxHashMap::default();
        let partitions: Vec<_> = partitions
            .filter(|(_, range)| !range.is_empty() && range.end <= rows)
            .collect();
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        for conjunct in request.static_conjuncts() {
            if let Some(proof) = &conjunct.satisfy_proof
                && let Some(result) = proof.evaluate_resident(rows, &mut resolve, ctx)?
            {
                let covered = result.rows();
                if !covered.is_empty() {
                    let mask = Mask::from_iter(
                        partitions
                            .iter()
                            .map(|(_, r)| covered.covers_range(r.clone())),
                    );
                    satisfied.insert(ExactBoundExpr(proof.raw_proof.clone()), mask);
                }
            }
        }
        if satisfied.is_empty() {
            return Ok(Vec::new());
        }
        let proofs = Arc::new(satisfied);
        Ok(partitions
            .into_iter()
            .enumerate()
            .filter_map(|(ordinal, (id, range))| {
                if !proofs.values().any(|mask| mask.value(ordinal)) {
                    return None;
                }
                let source: Arc<dyn ZoneSource> = Arc::new(PartitionProofs {
                    rows: range.end - range.start,
                    proofs: Arc::clone(&proofs),
                    ordinal,
                });
                Some((id, source))
            })
            .collect())
    }

    fn select(
        rows: u64,
        conjuncts: &[CompiledConjunct],
        dynamic: &[usize],
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<Arc<ZoneFacts>>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let mut selection = Self::all(rows);
        for (snapshot, proof) in Self::proofs(conjuncts, dynamic) {
            if selection.candidates.is_empty() {
                break;
            }
            if let Some(result) = proof.evaluate_resident(rows, &mut resolve, ctx)? {
                selection.apply(result, snapshot);
            }
        }
        Ok(selection)
    }

    pub(super) fn proofs<'a>(
        conjuncts: &'a [CompiledConjunct],
        dynamic: &'a [usize],
    ) -> impl DoubleEndedIterator<Item = (bool, &'a Arc<CompiledProof>)> + 'a {
        let fixed = (0..conjuncts.len())
            .filter(|i| dynamic.binary_search(i).is_err())
            .map(|i| (false, i));
        let snapshots = dynamic.iter().map(|&i| (true, i));
        fixed
            .chain(snapshots)
            .filter_map(move |(snapshot, i)| Some((snapshot, conjuncts[i].falsify_proof.as_ref()?)))
    }

    pub(super) fn apply(&mut self, proof: ResidentProof, dynamic: bool) {
        let strength = if dynamic {
            ProofStrength::Dynamic
        } else {
            ProofStrength::Static
        };
        let mut evidence = PruningEvidence::new(proof.bounds.len());
        evidence.falsify(&proof.mask, strength);
        let progress = evidence.finish(&proof.bounds, &self.candidates, &mut []);
        self.candidates = progress.candidate_rows;
        self.static_zones_pruned += progress.static_zones_pruned;
        self.dynamic_zones_pruned += progress.dynamic_zones_pruned;
    }
}

/// An immutable one-zone evidence source. It knows only these proof
/// identities, never raw statistics or aggregate answers.
#[derive(Debug)]
struct PartitionProofs {
    rows: u64,
    proofs: Arc<FxHashMap<ExactBoundExpr, Mask>>,
    ordinal: usize,
}

impl ZoneSource for PartitionProofs {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.rows,
            row_count: self.rows,
        }
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if *bounds != self.zone_bounds() {
            return None;
        }
        Some(
            if self
                .proofs
                .get(&ExactBoundExpr(proof.clone()))
                .is_some_and(|mask| mask.value(self.ordinal))
            {
                Mask::new_true(1)
            } else {
                Mask::new_false(1)
            },
        )
    }
}

#[derive(Debug)]
struct RegionProof {
    // Opening and execution can independently bind the same dynamic snapshot.
    // Compare the bound functions and inputs, including the snapshot identity.
    expression: BoundExpression,
    result: ResidentProof,
}

impl ZoneSource for RegionProof {
    fn zone_bounds(&self) -> ZoneBounds {
        self.result.bounds.clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if *bounds != self.result.bounds {
            return None;
        }
        Some(if &self.expression == proof {
            self.result.mask.clone()
        } else {
            Mask::new_false(bounds.len())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;
    use vortex_error::VortexResult;
    use vortex_expr::root;

    use super::RegionProof;
    use crate::compile::evidence::{CompiledProof, IntegerMembership, ResidentProof};
    use crate::compile::{EvidenceEvaluator, ZoneStats};
    use crate::plan::{ZoneBounds, ZoneSource};

    struct SingleKey;

    impl IntegerMembership for SingleKey {
        type Snapshot = i128;

        fn may_contain(key: &i128, lo: i128, hi: i128) -> bool {
            assert!(lo <= hi);
            (lo..=hi).contains(key)
        }
    }

    #[test]
    fn runtime_membership_rejects_only_proven_misses() -> VortexResult<()> {
        let session = EvidenceEvaluator::default_session();
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let input = root().bind(&dtype)?;
        let zone = |lo: i64, hi: i64| {
            Some(ZoneStats {
                min: Some(Scalar::from(lo)),
                max: Some(Scalar::from(hi)),
                null_count: None,
                nan_count: None,
                is_exact: true,
            })
        };
        let zones = [zone(-8, -5), zone(-2, 2), zone(3, 7), zone(9, 6), None];
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 2 * zones.len() as u64,
        };
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        for (key, expected) in [
            (-5, [false, true, true, false, false]),
            (0, [true, false, true, false, false]),
            (3, [true, true, false, false, false]),
        ] {
            let snapshot = Arc::new(key);
            let compile = |keys| {
                EvidenceEvaluator::falsify_integer_membership::<SingleKey>(&input, session, keys)
                    .map(|proof| proof.expect("integer range proof"))
            };
            let proof = compile(Arc::clone(&snapshot))?;
            let mask = CompiledProof::compile(proof.clone())?.evaluate_bound(
                &bounds,
                |slot, _| {
                    ZoneStats::bind_stat_array(&zones, &bounds, &dtype, &slot.agg, &slot.stat_dtype)
                },
                &mut ctx,
            )?;
            let source = RegionProof {
                expression: proof,
                result: ResidentProof {
                    bounds: bounds.clone(),
                    mask,
                },
            };
            let cached = source
                .try_cached_proof(&compile(snapshot)?, &bounds)
                .expect("matching bounds");
            assert_eq!(std::array::from_fn(|i| cached.value(i)), expected);
            let changed = source
                .try_cached_proof(&compile(Arc::new(key + 1))?, &bounds)
                .expect("matching bounds");
            assert_eq!(changed.true_count(), 0);
        }
        Ok(())
    }
}
