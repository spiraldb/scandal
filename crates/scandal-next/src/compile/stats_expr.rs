use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_error::VortexResult;
use vortex_expr::bound::{
    gt as bound_gt, gt_eq as bound_gt_eq, lit as bound_lit, lt as bound_lt,
    or_collect as bound_or_collect,
};
use vortex_expr::stats::rewrite::StatsRewriteRule;
use vortex_expr::stats::rewrite::helpers::{max as stat_max, min as stat_min};
use vortex_session::VortexSession;

use crate::expr::Utf8PrefixIn;
use crate::expr::utf8_prefix_in::PrefixUpperBound;
/// Zone-level statistics for a single column.
///
/// `min` and `max` must already exclude deprecated v1 stats (e.g. Parquet `is_min_max_deprecated()`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneStats {
    pub min: Option<Scalar>,
    pub max: Option<Scalar>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    /// True iff bounds are exact (not truncated, not deprecated v1 stats).
    pub is_exact: bool,
}

impl ZoneStats {
    /// Canonical sanitizer for raw format-supplied zone bounds (`min`, `max`, `null_count`,
    /// `nan_count`, `is_exact`, `dtype`).
    ///
    /// - Discards null or `NaN` min/max scalars (clearing `is_exact` if either bound is dropped
    ///   or missing).
    /// - For floating-point `dtype`s: widens `+0.0` min to `-0.0` and `-0.0` max to `+0.0`
    ///   (preserving IEEE-754 signed-zero soundness) and clears `is_exact` when widening occurs or
    ///   when `nan_count` is not known to be `Some(0)`.
    /// - For non-float `dtype`s: initializes `nan_count = Some(0)` when omitted.
    #[must_use]
    pub fn from_raw_bounds(
        min: Option<Scalar>,
        max: Option<Scalar>,
        null_count: Option<u64>,
        nan_count: Option<u64>,
        mut is_exact: bool,
        dtype: &DType,
    ) -> Self {
        let is_float = dtype.is_float();
        let sanitize_bound =
            |bound: Option<Scalar>, is_min: bool, exact: &mut bool| -> Option<Scalar> {
                let s = bound?;
                if s.is_null() {
                    *exact = false;
                    return None;
                }
                if is_float
                    && let Some(prim) = s.as_primitive_opt()
                    && let Some(pv) = prim.pvalue()
                {
                    match pv {
                        PValue::F16(v) => {
                            if v.is_nan() {
                                *exact = false;
                                return None;
                            }
                            if is_min
                                && v == vortex_array::dtype::half::f16::from_f32(0.0)
                                && v.is_sign_positive()
                            {
                                *exact = false;
                                return Some(Scalar::primitive(
                                    vortex_array::dtype::half::f16::from_f32(-0.0),
                                    s.dtype().nullability(),
                                ));
                            }
                            if !is_min
                                && v == vortex_array::dtype::half::f16::from_f32(0.0)
                                && v.is_sign_negative()
                            {
                                *exact = false;
                                return Some(Scalar::primitive(
                                    vortex_array::dtype::half::f16::from_f32(0.0),
                                    s.dtype().nullability(),
                                ));
                            }
                        }
                        PValue::F32(v) => {
                            if v.is_nan() {
                                *exact = false;
                                return None;
                            }
                            if is_min && v == 0.0 && v.is_sign_positive() {
                                *exact = false;
                                return Some(Scalar::primitive(-0.0f32, s.dtype().nullability()));
                            }
                            if !is_min && v == 0.0 && v.is_sign_negative() {
                                *exact = false;
                                return Some(Scalar::primitive(0.0f32, s.dtype().nullability()));
                            }
                        }
                        PValue::F64(v) => {
                            if v.is_nan() {
                                *exact = false;
                                return None;
                            }
                            if is_min && v == 0.0 && v.is_sign_positive() {
                                *exact = false;
                                return Some(Scalar::primitive(-0.0f64, s.dtype().nullability()));
                            }
                            if !is_min && v == 0.0 && v.is_sign_negative() {
                                *exact = false;
                                return Some(Scalar::primitive(0.0f64, s.dtype().nullability()));
                            }
                        }
                        _ => {}
                    }
                }
                Some(s)
            };

        let min = sanitize_bound(min, true, &mut is_exact);
        let max = sanitize_bound(max, false, &mut is_exact);
        if min.is_none() || max.is_none() {
            is_exact = false;
        }
        let nan_count = if !is_float && nan_count.is_none() {
            Some(0)
        } else {
            nan_count
        };
        if is_float && nan_count != Some(0) {
            is_exact = false;
        }
        Self {
            min,
            max,
            null_count,
            nan_count,
            is_exact,
        }
    }

    /// Strict 4-part `ExactConstant` check:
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

    /// Widens signed zeros for IEEE-754 float pruning:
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

    /// Widens signed zeros for IEEE-754 float pruning:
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

    /// Returns `true` iff `s` holds a float `NaN`.
    #[must_use]
    pub fn is_nan_scalar(s: &Scalar) -> bool {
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
}
/// Native [`StatsRewriteRule`] pruning zones directly on [`Utf8PrefixIn`] without requiring a
/// redundant `and(envelope, prefix_in)` wrapper expression.
#[derive(Debug)]
pub(super) struct Utf8PrefixInStatsRule;

impl StatsRewriteRule for Utf8PrefixInStatsRule {
    fn scalar_fn_id(&self) -> ScalarFnId {
        Utf8PrefixIn.id()
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let opts = expr.as_::<Utf8PrefixIn>();
        let Some((env_lo, env_hi)) = opts.bounding_envelope() else {
            return Ok(Some(bound_lit(true)));
        };
        let source = expr.child(0);
        let lo_false =
            stat_max(source, session).map(|src_max| bound_lt(src_max, bound_lit(env_lo)));
        let hi_false = match env_hi {
            Some(PrefixUpperBound::Exclusive(hi)) => stat_min(source, session)
                .map(|src_min| bound_gt_eq(src_min, bound_lit(hi.as_str()))),
            Some(PrefixUpperBound::Inclusive(hi)) => {
                stat_min(source, session).map(|src_min| bound_gt(src_min, bound_lit(hi.as_str())))
            }
            None => None,
        };
        Ok(bound_or_collect(lo_false.into_iter().chain(hi_false)))
    }
}
