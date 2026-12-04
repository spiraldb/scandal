//! Immutable `Blueprint` / `CompiledQuery` produced by Stage 1 compilation.

use std::sync::Arc;

use vortex_array::dtype::DType;

use crate::plan::{ColMask, FieldId, RowSpace};

use super::conjunct::{ConjunctSplitter, PredicateExpr};
use super::fn_props::AggregateFnProperties;
use super::mask::QueryMasks;
use super::stats_expr::{CompiledConjunct, FalsifyExpr, SatisfyExpr};

/// Overflow handling for `AggKind::Sum` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumOverflow {
    Checked,
    Wrapping,
    Saturating,
}

/// Empty-input behavior for `AggKind::Sum` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumEmpty {
    Null,
    Zero,
}

/// NaN policy for `AggKind::Sum` (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumNanPolicy {
    Propagate,
    Skip,
}

/// Float ordering for `MIN`/`MAX` aggregates (`R13`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AggFloatOrder {
    SkipNaN,
    TotalOrderNaNHigh,
}

/// Parameterized aggregate specification for Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggKind {
    CountStar,
    Sum {
        col: FieldId,
        accum_type: DType,
        overflow: SumOverflow,
        empty: SumEmpty,
        nan_policy: SumNanPolicy,
    },
    Min {
        col: FieldId,
        order: AggFloatOrder,
    },
    Max {
        col: FieldId,
        order: AggFloatOrder,
    },
    First {
        col: FieldId,
    },
    Last {
        col: FieldId,
    },
    GroupBy {
        key_cols: Vec<FieldId>,
        aggs: Vec<AggKind>,
    },
    /// Host-defined aggregate governed by [`AggregateFnProperties`].
    Custom {
        func: Arc<dyn AggregateFnProperties>,
        col: FieldId,
    },
}

/// Immutable compiled query blueprint produced by Stage 1 (`QueryPlan::compile`).
#[derive(Clone, Debug, PartialEq)]
pub struct Blueprint {
    pub conjuncts: Vec<CompiledConjunct>,
    pub masks: QueryMasks,
    pub aggregates: Vec<AggKind>,
    pub row_space: RowSpace,
    /// `Some(col)` iff ALL aggregates are `Min`/`Max` on the exact same `col`
    /// (enabling single-column extremal self-pruning).
    pub extremal_self_prune_col: Option<FieldId>,
}

impl Blueprint {
    /// Compiles a filter predicate, projection mask, and aggregates into an immutable `Blueprint`.
    #[must_use]
    pub fn compile(
        filter: Option<&PredicateExpr>,
        project_cols: ColMask,
        aggregates: Vec<AggKind>,
        row_space: RowSpace,
    ) -> Self {
        let raw_conjuncts = ConjunctSplitter::split(filter, row_space);
        let masks = QueryMasks::compute(&raw_conjuncts, project_cols, &aggregates);
        let extremal_self_prune_col = Self::compute_extremal_self_prune_col(&aggregates);

        let conjuncts = raw_conjuncts
            .into_iter()
            .zip(masks.filter_cols.iter().cloned())
            .map(|(eval, filter_cols)| CompiledConjunct {
                falsify: FalsifyExpr::compile(&eval),
                satisfy: SatisfyExpr::compile(&eval),
                eval,
                filter_cols,
            })
            .collect();

        Self {
            conjuncts,
            masks,
            aggregates,
            row_space,
            extremal_self_prune_col,
        }
    }

    fn compute_extremal_self_prune_col(aggregates: &[AggKind]) -> Option<FieldId> {
        if aggregates.is_empty() {
            return None;
        }
        let mut target: Option<FieldId> = None;
        for agg in aggregates {
            let col = match agg {
                AggKind::Min { col, .. } | AggKind::Max { col, .. } => *col,
                _ => return None,
            };
            match target {
                Some(existing) if existing != col => return None,
                None => target = Some(col),
                Some(_) => {}
            }
        }
        target
    }
}
