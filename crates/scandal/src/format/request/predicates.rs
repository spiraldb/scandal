//! File-open proofs are valid only for the filters offered to this region.
use std::sync::Arc;

use vortex_array::ExecutionCtx;

use crate::compile::{Blueprint, CompiledConjunct, EvidenceEvaluator};

#[derive(Debug, Default)]
pub(super) struct OpenPredicates {
    pub(super) all: Vec<CompiledConjunct>,
    pub(super) static_only: Option<Vec<CompiledConjunct>>,
}

impl OpenPredicates {
    /// Static roots borrow compiled predicates directly. A live predicate is
    /// captured once, before deriving either the format view or its proofs.
    pub(super) fn snapshot(bp: &Blueprint) -> Option<Arc<Self>> {
        let updates = bp.dyn_updates();
        if updates.iter().all(Option::is_none) {
            return None;
        }
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let mut static_only = Vec::new();
        let mut all = Vec::with_capacity(bp.conjuncts.len());
        for (slot, conjunct) in bp.conjuncts.iter().enumerate() {
            if updates[slot].is_none() {
                static_only.push(conjunct.clone());
                all.push(conjunct.clone());
                continue;
            }
            let expr = Blueprint::snapshot_dynamic_expr(&conjunct.eval);
            let mut bound = Blueprint::compile_single_conjunct(
                expr,
                conjunct.filter_cols.clone(),
                None,
                &mut ctx,
            );
            // A snapshot may refute a zone. It cannot discharge a live predicate.
            bound.satisfy_proof = None;
            bound.single_col_satisfy = None;
            bound.single_path_satisfy = None;
            all.push(bound);
        }
        Some(Arc::new(Self {
            all,
            static_only: Some(static_only),
        }))
    }

    /// Slots are ordinals in compiled order. Never recover them from an
    /// expression, which may appear more than once or change with a generation.
    pub(super) fn residual(
        bp: &Blueprint,
        snapshot: &[CompiledConjunct],
        slots: &[usize],
    ) -> Arc<Self> {
        let updates = bp.dyn_updates();
        let mut all = Vec::new();
        let mut static_only = None;
        for &slot in slots {
            if updates[slot].is_some() {
                static_only.get_or_insert_with(|| all.clone());
            } else if let Some(kept) = &mut static_only {
                kept.push(snapshot[slot].clone());
            }
            all.push(snapshot[slot].clone());
        }
        Arc::new(Self { all, static_only })
    }
}
