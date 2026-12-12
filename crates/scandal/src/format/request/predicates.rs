//! File-open proofs are valid only for the filters offered to this region.
use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;

use super::ScanRequest;
use crate::compile::QueryMasks;
use crate::compile::mask::rebind_bound_expr_to_dtype;
use crate::plan::FieldMaskOps;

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

    /// Keep each independently valid predicate, even if a sibling field
    /// needs a cast or a default. A successful rebind alone is insufficient:
    /// changing integer widths could change the meaning of an expression.
    pub(super) fn for_file(request: &ScanRequest, file: &DType) -> Self {
        if !request.allows_open_pruning() || request.open_conjuncts().is_empty() {
            return Self::default();
        }
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let mut rebind = |filters: &[CompiledConjunct]| {
            filters
                .iter()
                .filter_map(|c| {
                    if !Self::unchanged_inputs(&c.eval, file) {
                        return None;
                    }
                    let eval = rebind_bound_expr_to_dtype(&c.eval, file).ok()?;
                    let masks = QueryMasks::referenced_field_masks(&eval);
                    let cols = QueryMasks::masks_to_col_mask(&masks, Some(file));
                    let mut bound = Blueprint::compile_single_conjunct(eval, cols, None, &mut ctx);
                    // File predicates are only pruning hints. The table owns
                    // discharge, including dependencies on live generations.
                    bound.satisfy_proof = None;
                    bound.single_col_satisfy = None;
                    bound.single_path_satisfy = None;
                    Some(bound)
                })
                .collect()
        };
        Self {
            all: rebind(request.open_conjuncts()),
            static_only: request
                .has_open_dynamic_conjuncts()
                .then(|| rebind(request.static_conjuncts())),
        }
    }

    fn unchanged_inputs(expr: &BoundExpression, file: &DType) -> bool {
        if expr.is_root() {
            return false;
        }
        if expr.children().iter().any(BoundExpression::is_root) {
            return FieldMaskOps::physical_field(expr, file).is_some();
        }
        expr.children()
            .iter()
            .all(|child| Self::unchanged_inputs(child, file))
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
