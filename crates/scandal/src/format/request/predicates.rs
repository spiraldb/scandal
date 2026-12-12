//! File-open proofs are valid only for the filters offered to this region.
use std::sync::Arc;

use vortex_array::ExecutionCtx;

use crate::compile::{Blueprint, CompiledConjunct, EvidenceEvaluator};
use crate::plan::ScanQuery;

#[derive(Debug)]
pub(super) struct OpenPredicates {
    pub(super) all: Vec<CompiledConjunct>,
    pub(super) static_only: Option<Vec<CompiledConjunct>>,
}

impl OpenPredicates {
    /// Borrow the blueprint directly for an unrestricted static query.
    /// Otherwise copy only residual predicates and refresh dynamic proofs
    /// from exactly the snapshots supplied to the format.
    pub(super) fn bind(bp: &Blueprint, region: Option<&ScanQuery>) -> Option<Arc<Self>> {
        let updates = bp.dyn_updates();
        let count = region.map_or(bp.conjuncts.len(), |q| q.filters.len());
        if count == bp.conjuncts.len() && updates.iter().all(Option::is_none) {
            return None;
        }
        let slots = region.and_then(|q| q.residual_slots.as_deref());
        let slot = |idx: usize| slots.map_or(idx, |s| s[idx]);
        let mut ctx = None;
        let mut all = Vec::with_capacity(count);
        let mut dynamic = false;
        for i in 0..count {
            let idx = slot(i);
            let c = &bp.conjuncts[idx];
            if updates[idx].is_none() {
                all.push(c.clone());
                continue;
            }
            dynamic = true;
            let expr = region.map_or_else(
                || Blueprint::snapshot_dynamic_expr(&c.eval),
                |q| q.filters[i].clone(),
            );
            let ctx = ctx.get_or_insert_with(|| {
                ExecutionCtx::new(EvidenceEvaluator::default_session().clone())
            });
            let mut bound =
                Blueprint::compile_single_conjunct(expr, c.filter_cols.clone(), None, ctx);
            // A snapshot may refute a zone. It cannot discharge a live predicate.
            bound.satisfy_proof = None;
            bound.single_col_satisfy = None;
            bound.single_path_satisfy = None;
            all.push(bound);
        }
        let static_only = dynamic.then(|| {
            all.iter()
                .enumerate()
                .filter(|(i, _)| updates[slot(*i)].is_none())
                .map(|(_, c)| c.clone())
                .collect()
        });
        Some(Arc::new(Self { all, static_only }))
    }
}
