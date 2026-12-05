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

    fn partial_cmp_scalars(
        mode: CompareMode,
        lhs: &Scalar,
        rhs: &Scalar,
    ) -> Option<std::cmp::Ordering> {
        if lhs.is_null() || rhs.is_null() {
            return None;
        }
        if mode == CompareMode::Float
            && let (Some(a), Some(b)) = (Self::as_f64_float(lhs), Self::as_f64_float(rhs))
        {
            return a.partial_cmp(&b);
        }
        if lhs.dtype() == rhs.dtype() {
            lhs.partial_cmp(rhs)
        } else if lhs.dtype().eq_ignore_nullability(rhs.dtype()) {
            lhs.clone()
                .into_nullable()
                .partial_cmp(&rhs.clone().into_nullable())
        } else {
            None
        }
    }

    fn compare_scalars(op: CompareOp, mode: CompareMode, lhs: &Scalar, rhs: &Scalar) -> bool {
        let Some(ord) = Self::partial_cmp_scalars(mode, lhs, rhs) else {
            return false;
        };
        match op {
            CompareOp::Eq => ord.is_eq(),
            CompareOp::NotEq => ord.is_ne(),
            CompareOp::Lt => ord.is_lt(),
            CompareOp::Lte => ord.is_le(),
            CompareOp::Gt => ord.is_gt(),
            CompareOp::Gte => ord.is_ge(),
        }
    }
}

/// Symbolic expression proving a zone is `DefinitelyFalse`.
#[derive(Clone, Debug, PartialEq)]
pub enum FalsifyExpr {
    Never,
    Always,
    IsNull(FieldId),
    IsNotNull(FieldId),
    Compare {
        op: CompareOp,
        mode: CompareMode,
        col: FieldId,
        lit: Scalar,
    },
    ColCmp {
        lhs: FieldId,
        op: CompareOp,
        rhs: FieldId,
        mode: CompareMode,
    },
    StartsWith {
        col: FieldId,
        prefix: Arc<str>,
    },
    EndsWith {
        col: FieldId,
        suffix: Arc<str>,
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
            PredicateExpr::Literal(true) => Self::Never,
            PredicateExpr::IsNull(col) => Self::IsNull(*col),
            PredicateExpr::IsNotNull(col) => Self::IsNotNull(*col),
            PredicateExpr::Compare { op, mode, col, lit } => {
                if lit.is_null() {
                    Self::Always
                } else if ZoneStats::is_nan_scalar(lit) {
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
            PredicateExpr::ColCmp { lhs, op, rhs, mode } => Self::ColCmp {
                lhs: *lhs,
                op: *op,
                rhs: *rhs,
                mode: *mode,
            },
            PredicateExpr::StartsWith { col, prefix } => {
                if prefix.is_empty() {
                    Self::Never
                } else {
                    Self::StartsWith {
                        col: *col,
                        prefix: Arc::clone(prefix),
                    }
                }
            }
            PredicateExpr::EndsWith { col, suffix } => {
                if suffix.is_empty() {
                    Self::Never
                } else {
                    Self::EndsWith {
                        col: *col,
                        suffix: Arc::clone(suffix),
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
            Self::IsNotNull(col) => stats(*col).is_some_and(|st| {
                st.is_exact
                    && st.min.is_none()
                    && st.max.is_none()
                    && st.nan_count == Some(0)
                    && st.null_count.is_some_and(|n| n > 0)
            }),
            Self::CustomScalar { func, col } => stats(*col)
                .and_then(|st| func.stat_falsify(st))
                .unwrap_or(false),
            Self::And(lhs, rhs) => lhs.eval(stats) && rhs.eval(stats),
            Self::Or(lhs, rhs) => lhs.eval(stats) || rhs.eval(stats),
            Self::Compare { op, mode, col, lit } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                if st.is_exact
                    && st.min.is_none()
                    && st.max.is_none()
                    && st.nan_count == Some(0)
                    && st.null_count.is_some_and(|n| n > 0)
                {
                    return true;
                }
                let (Some(min), Some(max)) = (&st.min, &st.max) else {
                    return false;
                };
                if ZoneStats::is_nan_scalar(min) || ZoneStats::is_nan_scalar(max) {
                    return false;
                }
                let requires_no_nan = *mode == CompareMode::TotalOrder || *op == CompareOp::NotEq;
                if requires_no_nan && st.nan_count != Some(0) {
                    return false;
                }
                let lo = ZoneStats::widen_min_zero(min);
                let hi = ZoneStats::widen_max_zero(max);
                let Some(cmp_lo) = ZoneStats::partial_cmp_scalars(*mode, lit, &lo) else {
                    return false;
                };
                let Some(cmp_hi) = ZoneStats::partial_cmp_scalars(*mode, lit, &hi) else {
                    return false;
                };
                match op {
                    CompareOp::Eq => cmp_lo.is_lt() || cmp_hi.is_gt(),
                    CompareOp::NotEq => {
                        st.is_exact && st.null_count == Some(0) && cmp_lo.is_eq() && cmp_hi.is_eq()
                    }
                    CompareOp::Lt => cmp_lo.is_le(),
                    CompareOp::Lte => cmp_lo.is_lt(),
                    CompareOp::Gt => cmp_hi.is_ge(),
                    CompareOp::Gte => cmp_hi.is_gt(),
                }
            }
            Self::ColCmp { lhs, op, rhs, mode } => {
                let (Some(st_l), Some(st_r)) = (stats(*lhs), stats(*rhs)) else {
                    return false;
                };
                let (Some(min_l), Some(max_l), Some(min_r), Some(max_r)) =
                    (&st_l.min, &st_l.max, &st_r.min, &st_r.max)
                else {
                    return false;
                };
                if ZoneStats::is_nan_scalar(min_l)
                    || ZoneStats::is_nan_scalar(max_l)
                    || ZoneStats::is_nan_scalar(min_r)
                    || ZoneStats::is_nan_scalar(max_r)
                {
                    return false;
                }
                let requires_no_nan = *mode == CompareMode::TotalOrder || *op == CompareOp::NotEq;
                if requires_no_nan && (st_l.nan_count != Some(0) || st_r.nan_count != Some(0)) {
                    return false;
                }
                let (lo_l, hi_l, lo_r, hi_r) = if *mode == CompareMode::Float {
                    (
                        ZoneStats::widen_min_zero(min_l),
                        ZoneStats::widen_max_zero(max_l),
                        ZoneStats::widen_min_zero(min_r),
                        ZoneStats::widen_max_zero(max_r),
                    )
                } else {
                    (min_l.clone(), max_l.clone(), min_r.clone(), max_r.clone())
                };
                match op {
                    CompareOp::Eq => {
                        ZoneStats::partial_cmp_scalars(*mode, &hi_l, &lo_r)
                            .is_some_and(std::cmp::Ordering::is_lt)
                            || ZoneStats::partial_cmp_scalars(*mode, &lo_l, &hi_r)
                                .is_some_and(std::cmp::Ordering::is_gt)
                    }
                    CompareOp::NotEq => {
                        st_l.is_exact
                            && st_r.is_exact
                            && st_l.null_count == Some(0)
                            && st_r.null_count == Some(0)
                            && ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo_l, &hi_l)
                            && ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo_r, &hi_r)
                            && ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo_l, &lo_r)
                    }
                    CompareOp::Lt => ZoneStats::partial_cmp_scalars(*mode, &lo_l, &hi_r)
                        .is_some_and(std::cmp::Ordering::is_ge),
                    CompareOp::Lte => ZoneStats::partial_cmp_scalars(*mode, &lo_l, &hi_r)
                        .is_some_and(std::cmp::Ordering::is_gt),
                    CompareOp::Gt => ZoneStats::partial_cmp_scalars(*mode, &hi_l, &lo_r)
                        .is_some_and(std::cmp::Ordering::is_le),
                    CompareOp::Gte => ZoneStats::partial_cmp_scalars(*mode, &hi_l, &lo_r)
                        .is_some_and(std::cmp::Ordering::is_lt),
                }
            }
            Self::StartsWith { col, prefix } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                if st.is_exact
                    && st.min.is_none()
                    && st.max.is_none()
                    && st.nan_count == Some(0)
                    && st.null_count.is_some_and(|n| n > 0)
                {
                    return true;
                }
                let (Some(min), Some(max)) = (&st.min, &st.max) else {
                    return false;
                };
                let (Some(min_s), Some(max_s)) = (
                    min.as_utf8_opt().and_then(|u| u.value()),
                    max.as_utf8_opt().and_then(|u| u.value()),
                ) else {
                    return false;
                };
                let lo = min_s.as_bytes();
                let hi = max_s.as_bytes();
                let p = prefix.as_bytes();
                hi < p || (lo > p && !lo.starts_with(p))
            }
            Self::EndsWith { col, suffix } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                if st.is_exact
                    && st.min.is_none()
                    && st.max.is_none()
                    && st.nan_count == Some(0)
                    && st.null_count.is_some_and(|n| n > 0)
                {
                    return true;
                }
                if !st.is_exact {
                    return false;
                }
                let (Some(min), Some(max)) = (&st.min, &st.max) else {
                    return false;
                };
                let (Some(min_s), Some(max_s)) = (
                    min.as_utf8_opt().and_then(|u| u.value()),
                    max.as_utf8_opt().and_then(|u| u.value()),
                ) else {
                    return false;
                };
                min_s == max_s && !min_s.as_bytes().ends_with(suffix.as_bytes())
            }
        }
    }
}

/// Symbolic expression proving a zone is `DefinitelyTrue`.
#[derive(Clone, Debug, PartialEq)]
pub enum SatisfyExpr {
    Never,
    Always,
    IsNull(FieldId),
    IsNotNull(FieldId),
    ExactConstantCompare {
        op: CompareOp,
        mode: CompareMode,
        col: FieldId,
        lit: Scalar,
    },
    ColCmp {
        lhs: FieldId,
        op: CompareOp,
        rhs: FieldId,
        mode: CompareMode,
    },
    StartsWith {
        col: FieldId,
        prefix: Arc<str>,
    },
    EndsWith {
        col: FieldId,
        suffix: Arc<str>,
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
            PredicateExpr::IsNull(col) => Self::IsNull(*col),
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
            PredicateExpr::ColCmp { lhs, op, rhs, mode } => Self::ColCmp {
                lhs: *lhs,
                op: *op,
                rhs: *rhs,
                mode: *mode,
            },
            PredicateExpr::StartsWith { col, prefix } => Self::StartsWith {
                col: *col,
                prefix: Arc::clone(prefix),
            },
            PredicateExpr::EndsWith { col, suffix } => Self::EndsWith {
                col: *col,
                suffix: Arc::clone(suffix),
            },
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
            Self::IsNull(col) => stats(*col).is_some_and(|st| {
                st.is_exact
                    && st.min.is_none()
                    && st.max.is_none()
                    && st.nan_count == Some(0)
                    && st.null_count.is_some_and(|n| n > 0)
            }),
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
                if !st.is_exact || st.null_count != Some(0) || st.nan_count != Some(0) {
                    return false;
                }
                let (Some(min), Some(max)) = (&st.min, &st.max) else {
                    return false;
                };
                let (lo, hi) = if *mode == CompareMode::Float {
                    (
                        ZoneStats::widen_min_zero(min),
                        ZoneStats::widen_max_zero(max),
                    )
                } else {
                    (min.clone(), max.clone())
                };
                match op {
                    CompareOp::Eq => {
                        st.is_exact_constant()
                            && ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo, lit)
                    }
                    CompareOp::NotEq => {
                        ZoneStats::compare_scalars(CompareOp::Lt, *mode, &hi, lit)
                            || ZoneStats::compare_scalars(CompareOp::Gt, *mode, &lo, lit)
                    }
                    CompareOp::Lt => ZoneStats::compare_scalars(CompareOp::Lt, *mode, &hi, lit),
                    CompareOp::Lte => ZoneStats::compare_scalars(CompareOp::Lte, *mode, &hi, lit),
                    CompareOp::Gt => ZoneStats::compare_scalars(CompareOp::Gt, *mode, &lo, lit),
                    CompareOp::Gte => ZoneStats::compare_scalars(CompareOp::Gte, *mode, &lo, lit),
                }
            }
            Self::ColCmp { lhs, op, rhs, mode } => {
                let (Some(st_l), Some(st_r)) = (stats(*lhs), stats(*rhs)) else {
                    return false;
                };
                if !st_l.is_exact
                    || !st_r.is_exact
                    || st_l.null_count != Some(0)
                    || st_r.null_count != Some(0)
                    || st_l.nan_count != Some(0)
                    || st_r.nan_count != Some(0)
                {
                    return false;
                }
                let (Some(min_l), Some(max_l), Some(min_r), Some(max_r)) =
                    (&st_l.min, &st_l.max, &st_r.min, &st_r.max)
                else {
                    return false;
                };
                let (lo_l, hi_l, lo_r, hi_r) = if *mode == CompareMode::Float {
                    (
                        ZoneStats::widen_min_zero(min_l),
                        ZoneStats::widen_max_zero(max_l),
                        ZoneStats::widen_min_zero(min_r),
                        ZoneStats::widen_max_zero(max_r),
                    )
                } else {
                    (min_l.clone(), max_l.clone(), min_r.clone(), max_r.clone())
                };
                match op {
                    CompareOp::Eq => {
                        ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo_l, &hi_l)
                            && ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo_r, &hi_r)
                            && ZoneStats::compare_scalars(CompareOp::Eq, *mode, &lo_l, &lo_r)
                    }
                    CompareOp::NotEq => {
                        ZoneStats::compare_scalars(CompareOp::Lt, *mode, &hi_l, &lo_r)
                            || ZoneStats::compare_scalars(CompareOp::Gt, *mode, &lo_l, &hi_r)
                    }
                    CompareOp::Lt => ZoneStats::compare_scalars(CompareOp::Lt, *mode, &hi_l, &lo_r),
                    CompareOp::Lte => {
                        ZoneStats::compare_scalars(CompareOp::Lte, *mode, &hi_l, &lo_r)
                    }
                    CompareOp::Gt => ZoneStats::compare_scalars(CompareOp::Gt, *mode, &lo_l, &hi_r),
                    CompareOp::Gte => {
                        ZoneStats::compare_scalars(CompareOp::Gte, *mode, &lo_l, &hi_r)
                    }
                }
            }
            Self::StartsWith { col, prefix } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                if st.null_count != Some(0) {
                    return false;
                }
                if prefix.is_empty() {
                    return true;
                }
                if !st.is_exact {
                    return false;
                }
                let (Some(min), Some(max)) = (&st.min, &st.max) else {
                    return false;
                };
                let (Some(min_s), Some(max_s)) = (
                    min.as_utf8_opt().and_then(|u| u.value()),
                    max.as_utf8_opt().and_then(|u| u.value()),
                ) else {
                    return false;
                };
                let p = prefix.as_bytes();
                min_s.as_bytes().starts_with(p) && max_s.as_bytes().starts_with(p)
            }
            Self::EndsWith { col, suffix } => {
                let Some(st) = stats(*col) else {
                    return false;
                };
                if st.null_count != Some(0) {
                    return false;
                }
                if suffix.is_empty() {
                    return true;
                }
                if !st.is_exact_constant() {
                    return false;
                }
                let Some(val_s) = st
                    .min
                    .as_ref()
                    .and_then(|m| m.as_utf8_opt())
                    .and_then(|u| u.value())
                else {
                    return false;
                };
                val_s.as_bytes().ends_with(suffix.as_bytes())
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
