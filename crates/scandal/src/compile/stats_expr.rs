//! Symbolic `falsify(C_i)` and `satisfy(C_i)` compilation over `ZoneSource` statistics.

use std::sync::Arc;

use vortex_array::scalar::{PValue, Scalar};

use crate::plan::{ColMask, FieldId};

use super::conjunct::{CompareMode, CompareOp, PredicateExpr};
use super::dict_pushdown::{DictPushdownCompiler, DictPushdownEligibility};
use super::fn_props::ScalarFnProperties;

/// Zone-level statistics for a single column.
///
/// `min` and `max` must already exclude deprecated v1 stats (e.g. Parquet `is_min_max_deprecated()`).
#[derive(Clone, Debug, PartialEq)]
pub struct ZoneStats {
    pub min: Option<Scalar>,
    pub max: Option<Scalar>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    /// True iff bounds are exact (not truncated, not deprecated v1 stats).
    pub is_exact: bool,
}

impl ZoneStats {
    /// Strict 4-part `ExactConstant` check required for `satisfy(C_i)`:
    /// 1. `is_exact` (non-truncated, non-deprecated)
    /// 2. `min == max` (both `Some`)
    /// 3. `null_count == Some(0)`
    /// 4. `nan_count == Some(0)`
    #[must_use]
    pub fn is_exact_constant(&self) -> bool {
        if !self.is_exact || self.null_count != Some(0) || self.nan_count != Some(0) {
            return false;
        }
        matches!((&self.min, &self.max), (Some(lo), Some(hi)) if lo == hi)
    }

    /// Widens signed zeros for IEEE-754 `CompareMode::Float` pruning:
    /// `min == +0.0 -> -0.0` (preserving `f16`/`f32`/`f64` dtype & nullability).
    #[must_use]
    pub fn widen_min_zero(s: &Scalar) -> Scalar {
        let Some(prim) = s.as_primitive_opt() else {
            return s.clone();
        };
        let nullability = s.dtype().nullability();
        match prim.pvalue() {
            Some(PValue::F16(v)) if v.to_f32() == 0.0 && v.is_sign_positive() => {
                Scalar::primitive(-v, nullability)
            }
            Some(PValue::F32(v)) if v == 0.0 && v.is_sign_positive() => {
                Scalar::primitive(-0.0_f32, nullability)
            }
            Some(PValue::F64(v)) if v == 0.0 && v.is_sign_positive() => {
                Scalar::primitive(-0.0_f64, nullability)
            }
            _ => s.clone(),
        }
    }

    /// Widens signed zeros for IEEE-754 `CompareMode::Float` pruning:
    /// `max == -0.0 -> +0.0` (preserving `f16`/`f32`/`f64` dtype & nullability).
    #[must_use]
    pub fn widen_max_zero(s: &Scalar) -> Scalar {
        let Some(prim) = s.as_primitive_opt() else {
            return s.clone();
        };
        let nullability = s.dtype().nullability();
        match prim.pvalue() {
            Some(PValue::F16(v)) if v.to_f32() == 0.0 && v.is_sign_negative() => {
                Scalar::primitive(-v, nullability)
            }
            Some(PValue::F32(v)) if v == 0.0 && v.is_sign_negative() => {
                Scalar::primitive(0.0_f32, nullability)
            }
            Some(PValue::F64(v)) if v == 0.0 && v.is_sign_negative() => {
                Scalar::primitive(0.0_f64, nullability)
            }
            _ => s.clone(),
        }
    }

    fn is_nan_scalar(s: &Scalar) -> bool {
        let Some(prim) = s.as_primitive_opt() else {
            return false;
        };
        match prim.pvalue() {
            Some(PValue::F16(v)) => v.is_nan(),
            Some(PValue::F32(v)) => v.is_nan(),
            Some(PValue::F64(v)) => v.is_nan(),
            _ => false,
        }
    }

    fn as_f64_float(s: &Scalar) -> Option<f64> {
        let prim = s.as_primitive_opt()?;
        match prim.pvalue()? {
            PValue::F16(v) => Some(f64::from(v.to_f32())),
            PValue::F32(v) => Some(f64::from(v)),
            PValue::F64(v) => Some(v),
            _ => None,
        }
    }

    fn compare_scalars(op: CompareOp, mode: CompareMode, lhs: &Scalar, rhs: &Scalar) -> bool {
        if mode == CompareMode::Float
            && let (Some(a), Some(b)) = (Self::as_f64_float(lhs), Self::as_f64_float(rhs))
        {
            return match op {
                CompareOp::Eq => a == b,
                CompareOp::NotEq => a != b,
                CompareOp::Lt => a < b,
                CompareOp::Lte => a <= b,
                CompareOp::Gt => a > b,
                CompareOp::Gte => a >= b,
            };
        }
        match op {
            CompareOp::Eq => lhs == rhs,
            CompareOp::NotEq => lhs != rhs,
            CompareOp::Lt => lhs < rhs,
            CompareOp::Lte => lhs <= rhs,
            CompareOp::Gt => lhs > rhs,
            CompareOp::Gte => lhs >= rhs,
        }
    }
}

/// Symbolic expression proving a zone is `DefinitelyFalse`.
#[derive(Clone, Debug, PartialEq)]
pub enum FalsifyExpr {
    Never,
    Always,
    IsNull(FieldId),
    Compare {
        op: CompareOp,
        mode: CompareMode,
        col: FieldId,
        lit: Scalar,
    },
    CustomScalar {
        func: Arc<dyn ScalarFnProperties>,
        col: FieldId,
    },
    And(Box<FalsifyExpr>, Box<FalsifyExpr>),
    Or(Box<FalsifyExpr>, Box<FalsifyExpr>),
}

impl FalsifyExpr {
    /// Compiles `pred` into a symbolic `FalsifyExpr`.
    /// Note: `falsify(A OR B) = falsify(A) AND falsify(B)`.
    #[must_use]
    pub fn compile(pred: &PredicateExpr) -> Self {
        match pred {
            PredicateExpr::Literal(false) => Self::Always,
            PredicateExpr::Literal(true) | PredicateExpr::Exists => Self::Never,
            PredicateExpr::IsNull(col) => Self::IsNull(*col),
            PredicateExpr::Compare { op, mode, col, lit } => {
                if ZoneStats::is_nan_scalar(lit) {
                    Self::Never
                } else {
                    Self::Compare {
                        op: *op,
                        mode: *mode,
                        col: *col,
                        lit: lit.clone(),
                    }
                }
            }
            PredicateExpr::CustomScalar { func, cols } => {
                if let [col] = cols.as_slice() {
                    Self::CustomScalar {
                        func: Arc::clone(func),
                        col: *col,
                    }
                } else {
                    Self::Never
                }
            }
            PredicateExpr::Or(lhs, rhs) => {
                Self::And(Box::new(Self::compile(lhs)), Box::new(Self::compile(rhs)))
            }
            PredicateExpr::And(children) => {
                let mut acc = Self::Never;
                for child in children {
                    let compiled = Self::compile(child);
                    acc = match acc {
                        Self::Never => compiled,
                        other => Self::Or(Box::new(other), Box::new(compiled)),
                    };
                }
                acc
            }
            _ => Self::Never,
        }
    }

    /// Evaluates whether the zone is `DefinitelyFalse` given column statistics.
    #[must_use]
    pub fn eval<'a>(&self, stats: &dyn Fn(FieldId) -> Option<&'a ZoneStats>) -> bool {
        match self {
            Self::Never => false,
            Self::Always => true,
            Self::IsNull(col) => stats(*col).is_some_and(|st| st.null_count == Some(0)),
            Self::CustomScalar { func, col } => stats(*col)
                .and_then(|st| func.stat_falsify(st))
                .unwrap_or(false),
            Self::And(lhs, rhs) => lhs.eval(stats) && rhs.eval(stats),
            Self::Or(lhs, rhs) => lhs.eval(stats) || rhs.eval(stats),
            Self::Compare { op, mode, col, lit } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                let (Some(min), Some(max)) = (&st.min, &st.max) else {
                    return false;
                };
                if ZoneStats::is_nan_scalar(min) || ZoneStats::is_nan_scalar(max) {
                    return false;
                }
                let requires_no_nan =
                    *mode == CompareMode::TotalOrder || *op == CompareOp::NotEq;
                if requires_no_nan && st.nan_count != Some(0) {
                    return false;
                }
                let lo = ZoneStats::widen_min_zero(min);
                let hi = ZoneStats::widen_max_zero(max);
                match op {
                    CompareOp::Eq => lit < &lo || lit > &hi,
                    CompareOp::NotEq => {
                        st.is_exact && st.null_count == Some(0) && &lo == lit && &hi == lit
                    }
                    CompareOp::Lt => &lo >= lit,
                    CompareOp::Lte => &lo > lit,
                    CompareOp::Gt => &hi <= lit,
                    CompareOp::Gte => &hi < lit,
                }
            }
        }
    }
}

/// Symbolic expression proving a zone is `DefinitelyTrue`.
#[derive(Clone, Debug, PartialEq)]
pub enum SatisfyExpr {
    Never,
    Always,
    IsNotNull(FieldId),
    ExactConstantCompare {
        op: CompareOp,
        mode: CompareMode,
        col: FieldId,
        lit: Scalar,
    },
    CustomScalar {
        func: Arc<dyn ScalarFnProperties>,
        col: FieldId,
    },
    And(Box<SatisfyExpr>, Box<SatisfyExpr>),
    Or(Box<SatisfyExpr>, Box<SatisfyExpr>),
}

impl SatisfyExpr {
    /// Compiles `pred` into a symbolic `SatisfyExpr`.
    #[must_use]
    pub fn compile(pred: &PredicateExpr) -> Self {
        match pred {
            PredicateExpr::Literal(true) => Self::Always,
            PredicateExpr::IsNotNull(col) => Self::IsNotNull(*col),
            PredicateExpr::Compare { op, mode, col, lit } => {
                if lit.is_null() || ZoneStats::is_nan_scalar(lit) {
                    Self::Never
                } else {
                    Self::ExactConstantCompare {
                        op: *op,
                        mode: *mode,
                        col: *col,
                        lit: lit.clone(),
                    }
                }
            }
            PredicateExpr::CustomScalar { func, cols } => {
                if let [col] = cols.as_slice() {
                    Self::CustomScalar {
                        func: Arc::clone(func),
                        col: *col,
                    }
                } else {
                    Self::Never
                }
            }
            PredicateExpr::And(children) => {
                let mut acc = Self::Always;
                for child in children {
                    let compiled = Self::compile(child);
                    acc = match acc {
                        Self::Always => compiled,
                        other => Self::And(Box::new(other), Box::new(compiled)),
                    };
                }
                acc
            }
            PredicateExpr::Or(lhs, rhs) => {
                Self::Or(Box::new(Self::compile(lhs)), Box::new(Self::compile(rhs)))
            }
            _ => Self::Never,
        }
    }

    /// Evaluates whether the zone is `DefinitelyTrue` (requires `ExactConstant` for comparisons).
    #[must_use]
    pub fn eval<'a>(&self, stats: &dyn Fn(FieldId) -> Option<&'a ZoneStats>) -> bool {
        match self {
            Self::Never => false,
            Self::Always => true,
            Self::IsNotNull(col) => stats(*col).is_some_and(|st| st.null_count == Some(0)),
            Self::CustomScalar { func, col } => stats(*col)
                .and_then(|st| func.stat_satisfy(st))
                .unwrap_or(false),
            Self::And(lhs, rhs) => lhs.eval(stats) && rhs.eval(stats),
            Self::Or(lhs, rhs) => lhs.eval(stats) || rhs.eval(stats),
            Self::ExactConstantCompare { op, mode, col, lit } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                if !st.is_exact_constant() {
                    return false;
                }
                let Some(val) = &st.min else {
                    return false;
                };
                ZoneStats::compare_scalars(*op, *mode, val, lit)
            }
        }
    }
}

/// A compiled conjunct with its three symbolic forms (`falsify`, `satisfy`, `eval`) and `filter_cols`.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledConjunct {
    pub falsify: FalsifyExpr,
    pub satisfy: SatisfyExpr,
    pub eval: PredicateExpr,
    pub filter_cols: ColMask,
}

impl CompiledConjunct {
    /// Evaluates `Plan::Dict` value-pushdown eligibility for this conjunct (`R5`).
    #[must_use]
    pub fn dict_pushdown(&self) -> DictPushdownEligibility {
        DictPushdownCompiler::check(&self.eval)
    }
}
