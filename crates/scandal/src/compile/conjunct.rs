//! Predicate conjunct splitting and `RowSpace::Sparse` `C_exists` injection.

use vortex_array::scalar::Scalar;

use crate::plan::{FieldId, RowSpace};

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
#[derive(Clone, Debug, PartialEq)]
pub enum PredicateExpr {
    Literal(bool),
    Column(FieldId),
    Compare {
        op: CompareOp,
        mode: CompareMode,
        col: FieldId,
        lit: Scalar,
    },
    And(Vec<PredicateExpr>),
    Or(Box<PredicateExpr>, Box<PredicateExpr>),
    Not(Box<PredicateExpr>),
    IsNull(FieldId),
    IsNotNull(FieldId),
    Contains {
        col: FieldId,
        needle: std::sync::Arc<str>,
    },
    /// Mandatory leaf-only existence check injected for `RowSpace::Sparse`.
    Exists,
    /// Fallible expression (e.g., checked division or cast) that cannot be pushed to `Dict` values.
    Fallible { op: &'static str, col: FieldId },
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
