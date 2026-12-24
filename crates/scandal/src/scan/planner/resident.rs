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
use crate::compile::evidence::{CompiledProof, ProofColumn, ResidentProof};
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
        resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<ProofColumn>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        Self::select(rows, conjuncts, &[], resolve, ctx)
    }

    /// Apply static proofs first so snapshot credit is incremental even
    /// when the original predicates are interleaved.
    pub fn for_request(
        rows: u64,
        request: &ExpansionRequest,
        resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<ProofColumn>>,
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

    /// Publish native proofs ahead of another independent dependency in a single
    /// combined [`RegionProof`] layer (preventing $K$ sequential worker rounds on
    /// multi-conjunct groups). Only the worker knows which rows are live and can
    /// account for exclusions.
    pub fn before_expansion(
        data: Arc<crate::Plan>,
        rows: u64,
        request: &ExpansionRequest,
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<ProofColumn>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Arc<crate::Plan>> {
        let mut evaluated = Vec::new();
        for (_, proof) in Self::proofs(request.open_conjuncts(), request.dynamic_slots()) {
            if let Some(result) = proof.evaluate_columns(rows, &mut resolve, ctx)?
                && result.mask.true_count() != 0
            {
                evaluated.push((proof.raw_proof.clone(), result));
            }
        }
        if evaluated.is_empty() {
            return Ok(data);
        }
        let Some(bounds) = ZoneBounds::refinement(evaluated.iter().map(|(_, r)| &r.bounds)) else {
            return Ok(data);
        };
        let mut proofs: Vec<(BoundExpression, Mask)> = Vec::with_capacity(evaluated.len());
        for (expr, result) in evaluated {
            let mask = if result.bounds == bounds {
                result.mask
            } else {
                project_mask_to_refinement(&result.bounds, &result.mask, &bounds)
            };
            if let Some((_, existing)) = proofs.iter_mut().find(|(e, _)| e == &expr) {
                *existing = &*existing | &mask;
            } else {
                proofs.push((expr, mask));
            }
        }
        Ok(Arc::new(crate::Plan::zoned(
            data,
            Arc::new(RegionProof { bounds, proofs }),
        )))
    }

    /// Bind static satisfaction once across a physical directory. Only a
    /// proof covering the entire child can discharge a predicate before
    /// that child is expanded. Partial coverage stays with the ordinary
    /// row-level evaluator.
    pub fn partition_proofs(
        rows: u64,
        partitions: impl Iterator<Item = (usize, Range<u64>)>,
        request: &ExpansionRequest,
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<ProofColumn>>,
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
                && let Some(result) = proof.evaluate_columns(rows, &mut resolve, ctx)?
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
        mut resolve: impl FnMut(&BoundExpression) -> VortexResult<Option<ProofColumn>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let mut selection = Self::all(rows);
        for (snapshot, proof) in Self::proofs(conjuncts, dynamic) {
            if selection.candidates.is_empty() {
                break;
            }
            if let Some(result) = proof.evaluate_columns(rows, &mut resolve, ctx)? {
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

fn project_mask_to_refinement(
    parent_bounds: &ZoneBounds,
    parent_mask: &Mask,
    refined: &ZoneBounds,
) -> Mask {
    let mut parent = 0;
    Mask::from_iter((0..refined.len()).map(|idx| {
        let Some(child) = refined.zone_row_range(idx) else {
            return false;
        };
        while let Some(span) = parent_bounds.zone_row_range(parent) {
            if span.end <= child.start {
                parent += 1;
            } else {
                return child.start >= span.start
                    && child.end <= span.end
                    && parent_mask.value(parent);
            }
        }
        false
    }))
}

#[derive(Debug)]
struct RegionProof {
    bounds: ZoneBounds,
    // Opening and execution can independently bind the same dynamic snapshot.
    // Compare the bound functions and inputs, including the snapshot identity.
    proofs: Vec<(BoundExpression, Mask)>,
}

impl ZoneSource for RegionProof {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if *bounds != self.bounds {
            return None;
        }
        Some(
            self.proofs
                .iter()
                .find(|(expr, _)| expr == proof)
                .map_or_else(|| Mask::new_false(bounds.len()), |(_, mask)| mask.clone()),
        )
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
    use crate::compile::evidence::{CompiledProof, IntegerMembership};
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
                bounds: bounds.clone(),
                proofs: vec![(proof, mask)],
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

    #[test]
    fn before_expansion_combines_multi_conjunct_proofs_into_single_layer() -> VortexResult<()> {
        use vortex_array::dtype::{FieldNames, StructFields};
        use vortex_expr::{and, col, gt, lt};

        use super::ResidentSelection;
        use crate::compile::evidence::{ProofColumn, ZoneFacts};
        use crate::operator::scan::ScanRequest;
        use crate::plan::{Emit, Plan};

        let i64_nn = DType::Primitive(PType::I64, Nullability::NonNullable);
        let dtype = DType::Struct(
            StructFields::new(FieldNames::from(["a", "b"]), vec![i64_nn.clone(), i64_nn]),
            Nullability::NonNullable,
        );
        let col_a = col("a").bind(&dtype)?;
        let col_b = col("b").bind(&dtype)?;
        let filter = and(
            lt(col("a"), vortex_expr::lit(5_i64)),
            gt(col("b"), vortex_expr::lit(50_i64)),
        )
        .bind(&dtype)?;
        let request = ScanRequest::new(Some(filter), Emit::project_all(&dtype))
            .for_expansion(EvidenceEvaluator::default_session());

        // Different ragged partitions for column `a` ([0..4, 4..10]) and column `b` ([0..6, 6..10]).
        let bounds_a = ZoneBounds::Ragged(Arc::from([0..4, 4..10]));
        let bounds_b = ZoneBounds::Ragged(Arc::from([0..6, 6..10]));
        let make_stat = |lo: i64, hi: i64| {
            Some(ZoneStats {
                min: Some(Scalar::from(lo)),
                max: Some(Scalar::from(hi)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })
        };
        let facts_a = Arc::new(ZoneFacts::column(
            bounds_a,
            col_a.clone(),
            vec![make_stat(10, 20), make_stat(0, 10)],
        )?);
        let facts_b = Arc::new(ZoneFacts::column(
            bounds_b,
            col_b.clone(),
            vec![make_stat(0, 100), make_stat(0, 10)],
        )?);

        let leaf = Arc::new(Plan::Empty {
            dtype: dtype.clone(),
        });
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let wrapped = ResidentSelection::before_expansion(
            Arc::clone(&leaf),
            10,
            &request,
            |input| {
                if input == &col_a {
                    Ok(Some(ProofColumn::Facts(Arc::clone(&facts_a))))
                } else if input == &col_b {
                    Ok(Some(ProofColumn::Facts(Arc::clone(&facts_b))))
                } else {
                    Ok(None)
                }
            },
            &mut ctx,
        )?;

        // Must emit ONE single `Plan::Zoned(RegionProof)` layer directly wrapping `leaf`,
        // NEVER K stacked `Plan::Zoned` layers.
        let Plan::Zoned { data, zones } = wrapped.as_ref() else {
            panic!("expected single Plan::Zoned wrapper");
        };
        assert!(
            Arc::ptr_eq(data, &leaf),
            "before_expansion must not stack multiple Plan::Zoned layers"
        );
        let source = zones.partition(data).expect("bound RegionProof");
        // Common refinement of [0..4, 4..10] and [0..6, 6..10] is [0..4, 4..6, 6..10].
        let refined = source.zone_bounds();
        assert_eq!(refined, ZoneBounds::Ragged(Arc::from([0..4, 4..6, 6..10])));
        let p0 = request.open_conjuncts()[0].falsify_proof.as_ref().unwrap();
        let p1 = request.open_conjuncts()[1].falsify_proof.as_ref().unwrap();
        let m0 = source.try_cached_proof(&p0.raw_proof, &refined).unwrap();
        let m1 = source.try_cached_proof(&p1.raw_proof, &refined).unwrap();
        assert_eq!(
            [m0.value(0), m0.value(1), m0.value(2)],
            [true, false, false]
        );
        assert_eq!(
            [m1.value(0), m1.value(1), m1.value(2)],
            [false, false, true]
        );
        Ok(())
    }
}
