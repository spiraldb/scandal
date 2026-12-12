//! File-open proofs are valid only for the filters offered to this region.
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_session::VortexSession;

use super::ScanRequest;
use crate::compile::QueryMasks;
use crate::plan::{LayoutPredicate, PredicateId, ScanQuery};

use crate::compile::{Blueprint, CompiledConjunct};

#[derive(Debug, Default)]
pub(super) struct OpenPredicates {
    pub(super) all: Vec<CompiledConjunct>,
    pub(super) static_only: Option<Vec<CompiledConjunct>>,
}

impl OpenPredicates {
    /// Build the static subset alongside the active generation. Only the
    /// original Blueprint ordinal identifies a live predicate after narrowing.
    fn collect(
        bp: &Blueprint,
        bindings: impl IntoIterator<Item = (usize, CompiledConjunct)>,
    ) -> Self {
        let mut all = Vec::new();
        let mut static_only = None;
        for (slot, bound) in bindings {
            if bp.dyn_updates()[slot].is_some() {
                static_only.get_or_insert_with(|| all.clone());
            } else if let Some(kept) = &mut static_only {
                kept.push(bound.clone());
            }
            all.push(bound);
        }
        Self { all, static_only }
    }

    /// A snapshot or schema-local rewrite can refute a region. Neither
    /// can discharge a table predicate for a subsequent generation.
    fn pruning_only(mut bound: CompiledConjunct) -> CompiledConjunct {
        bound.satisfy_proof = None;
        bound.single_col_satisfy = None;
        bound.single_path_satisfy = None;
        bound
    }

    pub(super) fn snapshot(bp: &Blueprint, session: &VortexSession) -> Option<Arc<Self>> {
        let updates = bp.dyn_updates();
        if updates.iter().all(Option::is_none) {
            return None;
        }
        let mut ctx = ExecutionCtx::new(session.clone());
        let bindings = bp.conjuncts().iter().enumerate().map(|(slot, c)| {
            let bound = if updates[slot].is_some() {
                Self::pruning_only(Blueprint::compile_single_conjunct(
                    Blueprint::snapshot_dynamic_expr(&c.eval),
                    c.filter_cols.clone(),
                    Some(session),
                    &mut ctx,
                ))
            } else {
                c.clone()
            };
            (slot, bound)
        });
        Some(Arc::new(Self::collect(bp, bindings)))
    }

    pub(super) fn for_file(request: &ScanRequest, file: &DType, inputs: &ScanQuery) -> Self {
        if inputs.row_predicates().is_empty() {
            return Self::default();
        }
        let mut ctx = ExecutionCtx::new(request.session().clone());
        let bindings = inputs.row_predicates().iter().filter_map(|predicate| {
            let PredicateId::Filter(slot) = predicate.id else {
                return None;
            };
            let masks = QueryMasks::referenced_field_masks(&predicate.expression);
            let cols = QueryMasks::masks_to_col_mask(&masks, Some(file));
            let bound = Blueprint::compile_single_conjunct(
                predicate.expression.clone(),
                cols,
                Some(request.session()),
                &mut ctx,
            );
            Some((slot, Self::pruning_only(bound)))
        });
        Self::collect(&request.spec.blueprint, bindings)
    }

    pub(super) fn residual(request: &ScanRequest, predicates: &[LayoutPredicate]) -> Arc<Self> {
        let snapshot = request.open_conjuncts();
        debug_assert_eq!(snapshot.len(), request.spec.blueprint.conjuncts().len());
        let bindings = predicates.iter().filter_map(|predicate| {
            let PredicateId::Filter(slot) = predicate.id else {
                return None;
            };
            let bound = &snapshot[slot];
            debug_assert_eq!(bound.eval, predicate.expression);
            Some((slot, bound.clone()))
        });
        Arc::new(Self::collect(&request.spec.blueprint, bindings))
    }
}
