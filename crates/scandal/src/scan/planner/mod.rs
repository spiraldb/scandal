//! Incremental scan planning. Each decision consumes only available metadata,
//! bindings and proofs. Workers apply the decision, own pending operations and
//! resume planning when the next input is ready.
//!
//! Expansion narrows the row and predicate scope. Evidence binding determines
//! legal proofs before considering costs. Field demand maps remaining predicates
//! and outputs to a projection or a guarded shortcut with a decode fallback.

mod path;
mod state;
pub(super) use state::Planner;

pub(super) mod expansion;
pub(super) mod fields;
pub(super) mod fold;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::expr::BoundExpression;

use crate::compile::evidence::CompiledProof;
use crate::compile::{Blueprint, CompiledConjunct};
use crate::plan::{ColMask, ConjunctSatisfaction, EvidenceCost, IndexEvidence, PreparedIndex};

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
        let snap_eval = Blueprint::snapshot_dynamic_expr(&conjunct.eval);
        let single_path_snap_eval = conjunct
            .single_path_expr
            .as_ref()
            .map(|(_, expr)| Blueprint::snapshot_dynamic_expr(expr));
        Self {
            dyn_gen,
            falsify_proof: falsify(&snap_eval),
            snap_eval,
            single_path_falsify: single_path_snap_eval.as_ref().and_then(falsify),
            single_path_null_can_satisfy: single_path_snap_eval
                .as_ref()
                .is_none_or(|expr| Blueprint::leaf_expr_null_can_satisfy(expr, ctx)),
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
    pub(super) columns: ColMask,
    pub(super) falsify: Option<Arc<CompiledProof>>,
    pub(super) satisfy: Option<Arc<CompiledProof>>,
    pub(super) strength: ProofStrength,
}

impl From<Option<(usize, bool)>> for EvidenceScope {
    fn from(path: Option<(usize, bool)>) -> Self {
        match path {
            Some((conjunct, nullable_parent)) => Self::Path {
                conjunct,
                nullable_parent,
            },
            None => Self::Root,
        }
    }
}

impl EvidenceScope {
    pub(super) fn bind(
        self,
        idx: usize,
        conjunct: &CompiledConjunct,
        dynamic: Option<&CachedDynamicProofs>,
        satisfaction: &[ConjunctSatisfaction],
    ) -> Option<EvidenceBinding> {
        if satisfaction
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
                    ColMask::all(),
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

/// A pending probe needs an I/O-capable slot. In-memory probes run inline
/// unless the source itself yields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IndexAction {
    Skip(IndexSkip),
    Probe,
    Defer { estimated_bytes: usize },
}

/// A declined probe keeps the predicate as a residual. Reasons are stable
/// across inline and deferred execution, including in decision replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IndexSkip {
    Unavailable,
    UnknownLeafSize,
    TooManyBytes,
    ExtraRoundTrip,
}

impl IndexAction {
    pub(super) fn should_probe(self) -> bool {
        !matches!(self, Self::Skip(_))
    }

    pub(super) fn choose(
        cost: Option<EvidenceCost>,
        leaf_bytes: impl FnOnce() -> u64,
        high_latency: impl FnOnce() -> bool,
    ) -> Self {
        match cost {
            None => Self::Skip(IndexSkip::Unavailable),
            Some(EvidenceCost::InMemory) => Self::Probe,
            Some(EvidenceCost::IoIndex { estimated_bytes }) => {
                let bytes = leaf_bytes();
                // At most 20% of the leaf cost, with a 1 MiB floor for remote reads.
                if bytes == 0 {
                    Self::Skip(IndexSkip::UnknownLeafSize)
                } else if estimated_bytes as u64 > bytes / 5 {
                    Self::Skip(IndexSkip::TooManyBytes)
                } else if bytes < 1_048_576 && high_latency() {
                    Self::Skip(IndexSkip::ExtraRoundTrip)
                } else {
                    Self::Defer { estimated_bytes }
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum IndexProbe {
    Prepared(Arc<dyn PreparedIndex>),
    Direct(BoundExpression),
}

#[derive(Clone, Debug)]
pub(super) struct EvidencePlan {
    pub(super) falsify: Option<Arc<CompiledProof>>,
    pub(super) satisfy: Option<Arc<CompiledProof>>,
    pub(super) strength: ProofStrength,
    pub(super) index: Option<IndexProbe>,
    pub(super) deferred_bytes: Option<usize>,
}

impl EvidenceBinding {
    pub(super) fn evaluate(
        self,
        action: IndexAction,
        prepared: Option<Arc<dyn PreparedIndex>>,
    ) -> EvidencePlan {
        let index = action.should_probe().then(|| match prepared {
            Some(index) => IndexProbe::Prepared(index),
            None => IndexProbe::Direct(self.predicate),
        });
        EvidencePlan {
            falsify: self.falsify,
            satisfy: self.satisfy,
            strength: self.strength,
            index,
            deferred_bytes: match action {
                IndexAction::Defer { estimated_bytes } => Some(estimated_bytes),
                _ => None,
            },
        }
    }
}
