//! Incremental scan planning. Each decision consumes only available metadata,
//! bindings and proofs. Workers apply the decision, own pending operations and
//! resume planning when the next input is ready.
//!
//! Expansion narrows the row and predicate scope. Evidence binding determines
//! legal proofs before considering costs. Field demand maps remaining predicates
//! and outputs to a projection or a guarded shortcut with a decode fallback.

pub(crate) mod opening;
pub(super) mod progress;
pub(crate) mod resident;
mod selection;
pub(super) use selection::Selection;
mod state;
pub(super) mod traversal;
pub(super) use state::Planner;

pub(super) mod evaluation;
pub(super) mod expansion;
pub(super) mod fields;
pub(super) mod metadata_aggregates;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::expr::BoundExpression;

use crate::compile::evidence::CompiledProof;
use crate::compile::{CompiledConjunct, ScanProgram};
use crate::plan::{ColumnSelection, ConjunctSatisfaction, IndexEvidence};

#[derive(Clone, Debug)]
pub(super) struct CachedDynamicProofs {
    pub(super) dyn_gen: u64,
    pub(super) snap_eval: BoundExpression,
    pub(super) falsify_proof: Option<Arc<CompiledProof>>,
    pub(super) single_path_snap_eval: Option<BoundExpression>,
    pub(super) single_path_falsify: Option<Arc<CompiledProof>>,
    pub(super) single_path_null_can_satisfy: bool,
}

impl CachedDynamicProofs {
    pub(super) fn snapshot(
        conjunct: &CompiledConjunct,
        dyn_gen: u64,
        ctx: &mut ExecutionCtx,
        compile: impl Fn(&BoundExpression) -> Option<BoundExpression>,
    ) -> Self {
        let falsify =
            |expr: &BoundExpression| CompiledProof::compile(compile(expr)?).ok().map(Arc::new);
        let snap_eval = ScanProgram::snapshot_dynamic_expr(&conjunct.eval);
        let single_path_snap_eval = conjunct
            .single_path_expr
            .as_ref()
            .map(|(_, expr)| ScanProgram::snapshot_dynamic_expr(expr));
        Self {
            dyn_gen,
            falsify_proof: falsify(&snap_eval),
            snap_eval,
            single_path_falsify: single_path_snap_eval.as_ref().and_then(falsify),
            single_path_null_can_satisfy: single_path_snap_eval
                .as_ref()
                .is_none_or(|expr| ScanProgram::leaf_expr_null_can_satisfy(expr, ctx)),
            single_path_snap_eval,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum EvidenceScope {
    Root,
    Path {
        conjunct: usize,
        nullable_parent: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProofStrength {
    Static,
    NullableParent,
    Dynamic,
}

impl ProofStrength {
    // A leaf hit cannot prove parent validity. A snapshot hit cannot discharge
    // a filter for later generations. Both can still narrow the candidate set.
    pub(super) fn restrict(self, result: IndexEvidence) -> IndexEvidence {
        match result {
            IndexEvidence::Exact(rows) if self != Self::Static => IndexEvidence::Candidates(rows),
            other => other,
        }
    }
}

/// A legal binding before considering the cost or availability of an index.
pub(super) struct EvidenceBinding {
    // The preparation API accepts only an original compiled root conjunct.
    // Path and dynamic bindings must use their narrowed, live predicate.
    pub(super) can_prepare: bool,
    pub(super) predicate: BoundExpression,
    pub(super) columns: ColumnSelection,
    pub(super) falsify: Option<Arc<CompiledProof>>,
    pub(super) satisfy: Option<Arc<CompiledProof>>,
    pub(super) strength: ProofStrength,
}

impl EvidenceScope {
    pub(super) fn bind(
        self,
        idx: usize,
        conjunct: &CompiledConjunct,
        dynamic: Option<&CachedDynamicProofs>,
        satisfaction_by_slot: &[ConjunctSatisfaction],
    ) -> Option<EvidenceBinding> {
        if satisfaction_by_slot
            .get(idx)
            .is_some_and(|sat| sat.covers_at(|| dynamic.map(|p| p.dyn_gen)))
        {
            return None;
        }
        let (predicate, columns, falsify, satisfy, nullable) = match self {
            Self::Root => (
                dynamic.map_or(&conjunct.eval, |d| &d.snap_eval),
                conjunct.filter_cols.clone(),
                dynamic.map_or(&conjunct.falsify_proof, |d| &d.falsify_proof),
                &conjunct.satisfy_proof,
                false,
            ),
            Self::Path {
                conjunct: target,
                nullable_parent,
            } => {
                if idx != target
                    || (nullable_parent
                        && dynamic.map_or(conjunct.single_path_null_can_satisfy, |d| {
                            d.single_path_null_can_satisfy
                        }))
                {
                    return None;
                }
                let predicate = match dynamic {
                    Some(d) => d.single_path_snap_eval.as_ref()?,
                    None => &conjunct.single_path_expr.as_ref()?.1,
                };
                (
                    predicate,
                    ColumnSelection::all(),
                    dynamic.map_or(&conjunct.single_path_falsify, |d| &d.single_path_falsify),
                    &conjunct.single_path_satisfy,
                    nullable_parent,
                )
            }
        };
        let strength = if dynamic.is_some() {
            ProofStrength::Dynamic
        } else if nullable {
            ProofStrength::NullableParent
        } else {
            ProofStrength::Static
        };
        Some(EvidenceBinding {
            can_prepare: matches!(self, Self::Root) && dynamic.is_none(),
            predicate: predicate.clone(),
            columns,
            falsify: falsify.clone(),
            satisfy: if strength == ProofStrength::Static {
                satisfy.clone()
            } else {
                None
            },
            strength,
        })
    }
}

impl Planner {
    /// Scope and bind the predicate before any source is asked about cost.
    pub(super) fn evidence_binding(
        &self,
        idx: usize,
        scope: EvidenceScope,
        satisfaction_by_slot: &[ConjunctSatisfaction],
    ) -> Option<EvidenceBinding> {
        scope.bind(
            idx,
            &self.request.program().conjuncts[idx],
            self.proofs.get(idx).and_then(Option::as_ref),
            satisfaction_by_slot,
        )
    }
}
