//! Open-time pruning in one physical domain. Each proof retains its own
//! partition. Only surviving rows pass between unrelated partitions.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use super::ProofStrength;
use super::progress::PruningEvidence;
use crate::compile::CompiledConjunct;
use crate::compile::evidence::{CompiledProof, ResidentProof, ZoneFacts};
use crate::format::ExpansionRequest;
use crate::plan::RowSet;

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
    ) -> impl Iterator<Item = (bool, &'a Arc<CompiledProof>)> + 'a {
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
