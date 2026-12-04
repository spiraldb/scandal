//! Predicate conjunct splitting and `RowSpace::Sparse` `C_exists` injection.

use std::fmt;
use std::sync::Arc;

use smallvec::SmallVec;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{ColMask, FieldId, RowSpace};

use super::fn_props::ScalarFnProperties;
use super::mask::QueryMasks;

/// Vectorized host residual filter closure signature for [`PredicateExpr::CustomPredicate`].
pub type CustomPredicateEval =
    Arc<dyn Fn(&[ArrayRef], usize, &mut ExecutionCtx) -> VortexResult<Mask> + Send + Sync>;

/// Comparison operator for symbolic predicate compilation.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    NotEq,
    Lt,
    Lte,
    Gt,
    Gte,
}

/// Comparison semantics for floating-point and total-order predicates.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CompareMode {
    Float,
    TotalOrder,
}

/// Pure AST representation of a filter predicate for Stage 1 compilation.
#[derive(Clone)]
pub enum PredicateExpr {
    Literal(bool),
    Column(FieldId),
    Compare {
        op: CompareOp,
        mode: CompareMode,
        col: FieldId,
        lit: Scalar,
    },
    /// Column-to-column comparison (e.g., `l_receiptdate > l_commitdate` in TPC-H Q4/Q12/Q21).
    ColCmp {
        lhs: FieldId,
        op: CompareOp,
        rhs: FieldId,
        mode: CompareMode,
    },
    And(Vec<PredicateExpr>),
    Or(Box<PredicateExpr>, Box<PredicateExpr>),
    Not(Box<PredicateExpr>),
    IsNull(FieldId),
    IsNotNull(FieldId),
    Contains {
        col: FieldId,
        needle: Arc<str>,
    },
    /// UTF-8 prefix match (e.g., `p_type LIKE 'PROMO%'` in TPC-H Q14) with zone prefix-range pruning.
    StartsWith {
        col: FieldId,
        prefix: Arc<str>,
    },
    /// UTF-8 suffix match (e.g., `LIKE '%BRASS'`).
    EndsWith {
        col: FieldId,
        suffix: Arc<str>,
    },
    /// Mandatory leaf-only existence check injected for `RowSpace::Sparse`.
    Exists,
    /// Fallible expression (e.g., checked division or cast) that cannot be pushed to `Dict` values.
    Fallible {
        op: &'static str,
        col: FieldId,
    },
    /// Host-defined scalar predicate governed by [`ScalarFnProperties`].
    CustomScalar {
        func: Arc<dyn ScalarFnProperties>,
        cols: Vec<FieldId>,
    },
    /// Arbitrary host-engine residual filter (e.g., `l_extendedprice * (1 - l_discount) > 1000`)
    /// evaluated inside `Worker`'s late-materialization filter stage before payload reads.
    CustomPredicate {
        cols: SmallVec<[FieldId; 2]>,
        eval: CustomPredicateEval,
    },
}

impl PredicateExpr {
    /// Constructs a [`PredicateExpr::CustomPredicate`] over `cols`.
    #[must_use]
    pub fn custom_predicate<I, F>(cols: I, eval: F) -> Self
    where
        I: IntoIterator<Item = FieldId>,
        F: Fn(&[ArrayRef], usize, &mut ExecutionCtx) -> VortexResult<Mask> + Send + Sync + 'static,
    {
        Self::CustomPredicate {
            cols: cols.into_iter().collect(),
            eval: Arc::new(eval),
        }
    }

    /// Returns the sorted, deduplicated [`ColMask`] referenced by this predicate.
    #[must_use]
    pub fn referenced_cols(&self) -> ColMask {
        let mut ids = Vec::new();
        QueryMasks::collect_cols_into(self, &mut ids);
        ColMask::from_indices(ids)
    }
}

impl fmt::Debug for PredicateExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(b) => f.debug_tuple("Literal").field(b).finish(),
            Self::Column(c) => f.debug_tuple("Column").field(c).finish(),
            Self::Compare { op, mode, col, lit } => f
                .debug_struct("Compare")
                .field("op", op)
                .field("mode", mode)
                .field("col", col)
                .field("lit", lit)
                .finish(),
            Self::ColCmp { lhs, op, rhs, mode } => f
                .debug_struct("ColCmp")
                .field("lhs", lhs)
                .field("op", op)
                .field("rhs", rhs)
                .field("mode", mode)
                .finish(),
            Self::And(cs) => f.debug_tuple("And").field(cs).finish(),
            Self::Or(l, r) => f.debug_tuple("Or").field(l).field(r).finish(),
            Self::Not(inner) => f.debug_tuple("Not").field(inner).finish(),
            Self::IsNull(c) => f.debug_tuple("IsNull").field(c).finish(),
            Self::IsNotNull(c) => f.debug_tuple("IsNotNull").field(c).finish(),
            Self::Contains { col, needle } => f
                .debug_struct("Contains")
                .field("col", col)
                .field("needle", needle)
                .finish(),
            Self::StartsWith { col, prefix } => f
                .debug_struct("StartsWith")
                .field("col", col)
                .field("prefix", prefix)
                .finish(),
            Self::EndsWith { col, suffix } => f
                .debug_struct("EndsWith")
                .field("col", col)
                .field("suffix", suffix)
                .finish(),
            Self::Exists => f.write_str("Exists"),
            Self::Fallible { op, col } => f
                .debug_struct("Fallible")
                .field("op", op)
                .field("col", col)
                .finish(),
            Self::CustomScalar { func, cols } => f
                .debug_struct("CustomScalar")
                .field("func", func)
                .field("cols", cols)
                .finish(),
            Self::CustomPredicate { cols, eval } => f
                .debug_struct("CustomPredicate")
                .field("cols", cols)
                .field("eval_ptr", &Arc::as_ptr(eval))
                .finish(),
        }
    }
}

impl PartialEq for PredicateExpr {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Literal(a), Self::Literal(b)) => a == b,
            (Self::Column(a), Self::Column(b)) => a == b,
            (
                Self::Compare {
                    op: oa,
                    mode: ma,
                    col: ca,
                    lit: la,
                },
                Self::Compare {
                    op: ob,
                    mode: mb,
                    col: cb,
                    lit: lb,
                },
            ) => oa == ob && ma == mb && ca == cb && la == lb,
            (
                Self::ColCmp {
                    lhs: la,
                    op: oa,
                    rhs: ra,
                    mode: ma,
                },
                Self::ColCmp {
                    lhs: lb,
                    op: ob,
                    rhs: rb,
                    mode: mb,
                },
            ) => la == lb && oa == ob && ra == rb && ma == mb,
            (Self::And(a), Self::And(b)) => a == b,
            (Self::Or(la, ra), Self::Or(lb, rb)) => la == lb && ra == rb,
            (Self::Not(a), Self::Not(b)) => a == b,
            (Self::IsNull(a), Self::IsNull(b)) => a == b,
            (Self::IsNotNull(a), Self::IsNotNull(b)) => a == b,
            (
                Self::Contains {
                    col: ca,
                    needle: na,
                },
                Self::Contains {
                    col: cb,
                    needle: nb,
                },
            ) => ca == cb && na == nb,
            (
                Self::StartsWith {
                    col: ca,
                    prefix: pa,
                },
                Self::StartsWith {
                    col: cb,
                    prefix: pb,
                },
            ) => ca == cb && pa == pb,
            (
                Self::EndsWith {
                    col: ca,
                    suffix: sa,
                },
                Self::EndsWith {
                    col: cb,
                    suffix: sb,
                },
            ) => ca == cb && sa == sb,
            (Self::Exists, Self::Exists) => true,
            (Self::Fallible { op: oa, col: ca }, Self::Fallible { op: ob, col: cb }) => {
                oa == ob && ca == cb
            }
            (
                Self::CustomScalar { func: fa, cols: ca },
                Self::CustomScalar { func: fb, cols: cb },
            ) => fa == fb && ca == cb,
            (
                Self::CustomPredicate { cols: ca, eval: ea },
                Self::CustomPredicate { cols: cb, eval: eb },
            ) => ca == cb && Arc::ptr_eq(ea, eb),
            _ => false,
        }
    }
}

/// Splits a filter predicate into top-level conjuncts `[C_0 .. C_{m-1}]`.
#[derive(Debug, Default)]
pub struct ConjunctSplitter;

impl ConjunctSplitter {
    /// Splits `expr` into top-level conjuncts, injecting `PredicateExpr::Exists` for `RowSpace::Sparse`.
    #[must_use]
    pub fn split(expr: Option<&PredicateExpr>, row_space: RowSpace) -> Vec<PredicateExpr> {
        let mut out = Vec::new();
        if let Some(pred) = expr {
            Self::flatten_and(pred, &mut out);
        }
        if matches!(row_space, RowSpace::Sparse { .. }) {
            out.push(PredicateExpr::Exists);
        }
        out
    }

    fn flatten_and(expr: &PredicateExpr, out: &mut Vec<PredicateExpr>) {
        match expr {
            PredicateExpr::And(children) => {
                for child in children {
                    Self::flatten_and(child, out);
                }
            }
            other => out.push(other.clone()),
        }
    }
}
