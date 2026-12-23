//! `ZoneStats` helper and `CompiledConjunct` descriptor for Stage-1 compilation.

use std::sync::Arc;

use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::all_nan::AllNan;
use vortex_array::aggregate_fn::fns::all_non_nan::AllNonNan;
use vortex_array::aggregate_fn::fns::all_non_null::AllNonNull;
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::is_constant::IsConstant;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::BufferAllocatorRef;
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
use crate::plan::{ColumnSelection, FieldOrdinal, FieldPath, LowerBound, UpperBound, ZoneBounds};

use super::dict_pushdown::DictPushdownEligibility;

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

    /// Returns the directional [`LowerBound`] view of `self.min`.
    #[must_use]
    pub fn lower_bound(&self) -> Option<LowerBound> {
        self.min.clone().map(|s| {
            if self.is_exact {
                LowerBound::Exact(s)
            } else {
                LowerBound::InclusiveLower(s)
            }
        })
    }

    /// Returns the directional [`UpperBound`] view of `self.max` (`None` when `!self.is_exact && self.min == self.max`,
    /// which indicates an unincremented truncated prefix that is NOT a valid upper bound).
    #[must_use]
    pub fn upper_bound(&self) -> Option<UpperBound> {
        if !self.is_exact
            && self.min.is_some()
            && self.min == self.max
            && matches!(
                self.max.as_ref().map(Scalar::dtype),
                Some(DType::Utf8(_) | DType::Binary(_))
            )
        {
            return None;
        }
        self.max.clone().map(|s| {
            if self.is_exact {
                UpperBound::Exact(s)
            } else {
                UpperBound::InclusiveUpper(s)
            }
        })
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

    /// Soundly projects parent-zone statistics onto a sub-interval of length `sub_len` inside a
    /// parent zone of length `parent_len` (`sub_len <= parent_len`).
    ///
    /// - `min`/`max` remain valid outer bounds for falsification.
    /// - `null_count` / `nan_count` keep `Some(0)` or `Some(parent_len) -> Some(sub_len)` and
    ///   become `None` on strict sub-intervals when mixed (`0 < count < parent_len`).
    /// - `is_exact` remains `true` on strict sub-intervals only when `self.is_exact_constant()`.
    #[must_use]
    pub fn project_to_subrange(&self, sub_len: u64, parent_len: u64) -> Self {
        if sub_len == parent_len {
            return self.clone();
        }
        let null_count = match self.null_count {
            Some(0) => Some(0),
            Some(n) if n == parent_len => Some(sub_len),
            _ => None,
        };
        let nan_count = match self.nan_count {
            Some(0) => Some(0),
            Some(n) if n == parent_len => Some(sub_len),
            _ => None,
        };
        Self {
            min: self.min.clone(),
            max: self.max.clone(),
            null_count,
            nan_count,
            is_exact: self.is_exact_constant(),
        }
    }

    /// Materializes an `N_zones`-length nullable `ArrayRef` for built-in pruning statistics
    /// (`Min`, `Max`, `NullCount`, `NanCount`, `IsConstant`, `AllNull`, `AllNonNull`, `AllNan`, `AllNonNan`)
    /// from per-zone `Option<ZoneStats>`.
    pub fn bind_stat_array(
        zones: &[Option<ZoneStats>],
        bounds: &ZoneBounds,
        col_dtype: &DType,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
    ) -> VortexResult<Option<ArrayRef>> {
        let nzones = zones.len();
        let minimum = agg.is::<Min>();
        if minimum || agg.is::<Max>() {
            // The common bounds exclude NaNs. An aggregate that includes
            // them needs its own state unless the type rules them out.
            if col_dtype.is_float() && Stat::from_aggregate_fn(agg).is_none() {
                return Ok(None);
            }
            let target = stat_dtype.as_nullable();
            let bound = |zone: &Option<Self>| -> VortexResult<Option<Scalar>> {
                let Some(stats) = zone else { return Ok(None) };
                let valid = |s: &Scalar| !s.is_null() && !Self::is_nan_scalar(s);
                // Never use an unincremented truncated prefix as a maximum.
                let value = if minimum {
                    stats
                        .min
                        .as_ref()
                        .filter(|s| valid(s))
                        .map(Self::widen_min_zero)
                } else {
                    stats
                        .upper_bound()
                        .filter(|b| valid(b.scalar()))
                        .map(|b| Self::widen_max_zero(b.scalar()))
                };
                value
                    .map(|s| {
                        let s = s.into_nullable();
                        if s.dtype() == &target {
                            Ok(s)
                        } else {
                            s.cast(&target)
                        }
                    })
                    .transpose()
            };
            // A one-zone proof can stay scalar throughout expression evaluation.
            // Keep missing bounds on the ordinary nullable path. A constant
            // null has a separate meaning to the proof evaluator.
            if let [zone] = zones
                && let Some(value) = bound(zone)?
            {
                return Ok(Some(ConstantArray::new(value, 1).into_array()));
            }
            let mut builder =
                builder_with_capacity_in(&target, nzones, BufferAllocatorRef::static_ref());
            for zone in zones {
                match bound(zone)? {
                    Some(value) => builder.append_scalar(&value)?,
                    None => builder.append_null(),
                }
            }
            return Ok(Some(builder.finish()));
        }

        if agg.is::<NullCount>() {
            let arr = PrimitiveArray::from_option_iter(zones.iter().enumerate().map(|(z, opt)| {
                let z_rows = bounds
                    .zone_row_range(z)
                    .map_or(0, |r| r.end.saturating_sub(r.start));
                opt.as_ref()
                    .and_then(|st| st.null_count)
                    .filter(|&nc| nc <= z_rows)
            }));
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<NanCount>() {
            let is_flt = col_dtype.is_float();
            let arr = PrimitiveArray::from_option_iter(zones.iter().enumerate().map(|(z, opt)| {
                let z_rows = bounds
                    .zone_row_range(z)
                    .map_or(0, |r| r.end.saturating_sub(r.start));
                opt.as_ref()
                    .and_then(|st| if is_flt { st.nan_count } else { Some(0) })
                    .filter(|&nc| nc <= z_rows)
            }));
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<IsConstant>() {
            let arr = BoolArray::from_iter(zones.iter().map(|opt| {
                opt.as_ref().and_then(|st| {
                    if st.is_exact_constant() {
                        Some(true)
                    } else if st.is_exact
                        && st.min.is_some()
                        && st.max.is_some()
                        && st.min != st.max
                    {
                        Some(false)
                    } else {
                        None
                    }
                })
            }));
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<AllNull>() {
            let arr = BoolArray::from_iter(zones.iter().enumerate().map(|(z, opt)| {
                let z_rows = bounds
                    .zone_row_range(z)
                    .map_or(0, |r| r.end.saturating_sub(r.start));
                opt.as_ref()
                    .and_then(|st| st.null_count)
                    .filter(|&nc| nc <= z_rows)
                    .map(|nc| z_rows > 0 && nc == z_rows)
            }));
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<AllNonNull>() {
            let arr = BoolArray::from_iter(
                zones
                    .iter()
                    .map(|opt| opt.as_ref().and_then(|st| st.null_count).map(|nc| nc == 0)),
            );
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<AllNan>() {
            let is_flt = col_dtype.is_float();
            let arr = BoolArray::from_iter(zones.iter().enumerate().map(|(z, opt)| {
                let z_rows = bounds
                    .zone_row_range(z)
                    .map_or(0, |r| r.end.saturating_sub(r.start));
                if !is_flt {
                    return Some(false);
                }
                opt.as_ref()
                    .and_then(|st| st.nan_count)
                    .filter(|&nc| nc <= z_rows)
                    .map(|nc| z_rows > 0 && nc == z_rows)
            }));
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<AllNonNan>() {
            let is_flt = col_dtype.is_float();
            let arr = BoolArray::from_iter(zones.iter().map(|opt| {
                if !is_flt {
                    Some(true)
                } else {
                    opt.as_ref().and_then(|st| st.nan_count).map(|nc| nc == 0)
                }
            }));
            return Ok(Some(arr.into_array()));
        }

        Ok(None)
    }
}

/// Precompiled minimal `k`-column `DType::Struct` expression for multi-column top-level conjuncts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledSubStructExpr {
    /// Sorted top-level `FieldOrdinal`s included in the compact struct.
    pub col_ids: Arc<[FieldOrdinal]>,
    /// Field names matching `col_ids` in sorted order.
    pub field_names: vortex_array::dtype::FieldNames,
    /// Expected `DType` of the compact `k`-column `DType::Struct`.
    pub sub_dtype: DType,
    /// Predicate bound against the compact `k`-column `DType::Struct`.
    pub eval: BoundExpression,
}

/// Precompiled filter conjunct bundling open `BoundExpression` residual evaluation,
/// `falsify`/`satisfy` proofs, referenced `ColumnSelection`, and single-column `Plan::Dict` / per-column
/// `Plan::Zoned` pushdown forms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledConjunct {
    /// Residual predicate bound to the scan's root `DType`.
    pub eval: BoundExpression,
    /// Optional stats-backed falsifier (`true` => 0 rows in zone can match).
    pub falsify_proof: Option<Arc<super::evidence::CompiledProof>>,
    /// Optional stats-backed satisfier (`true` => ALL rows in zone match).
    pub satisfy_proof: Option<Arc<super::evidence::CompiledProof>>,
    /// Minimal referenced column/path mask for late materialization.
    pub filter_cols: ColumnSelection,
    /// `Plan::Dict` values-pushdown eligibility (`nullable_codes = true` conservative check).
    pub dict_pushdown: DictPushdownEligibility<FieldOrdinal>,
    /// `Plan::Dict` values-pushdown eligibility (`nullable_codes = false` non-nullable check).
    pub dict_pushdown_non_nullable: DictPushdownEligibility<FieldOrdinal>,
    /// Arbitrary-depth [`FieldPath`] `Plan::Dict` values-pushdown eligibility (`nullable_codes = true`).
    pub dict_pushdown_path: DictPushdownEligibility<FieldPath>,
    /// Arbitrary-depth [`FieldPath`] `Plan::Dict` values-pushdown eligibility (`nullable_codes = false`).
    pub dict_pushdown_path_non_nullable: DictPushdownEligibility<FieldPath>,
    /// When `eval` references a single top-level column `col_id`, holds `(col_id, col_rooted_expr)`
    /// where `get_item(col_name, root())` has been rewritten to `root()` at `col_dtype`.
    pub single_col_expr: Option<(FieldOrdinal, BoundExpression)>,
    /// Precompiled `falsify` proof for `single_col_expr` (used on per-column `Plan::Zoned`, e.g. `VortexZoneSource`).
    pub single_col_falsify: Option<Arc<super::evidence::CompiledProof>>,
    /// Precompiled `satisfy` proof for `single_col_expr` (used on per-column `Plan::Zoned`, e.g. `VortexZoneSource`).
    pub single_col_satisfy: Option<Arc<super::evidence::CompiledProof>>,
    /// When `eval` references a single arbitrary-depth [`FieldPath`], holds `(path, path_rooted_expr)`
    /// where the `GetItem` chain for `path` has been rewritten to `root()` at the target `DType`.
    pub single_path_expr: Option<(FieldPath, BoundExpression)>,
    /// Precompiled `falsify` proof for `single_path_expr` (used on nested & top-level `Plan::Zoned`).
    pub single_path_falsify: Option<Arc<super::evidence::CompiledProof>>,
    /// Precompiled `satisfy` proof for `single_path_expr` (used on nested & top-level `Plan::Zoned`).
    pub single_path_satisfy: Option<Arc<super::evidence::CompiledProof>>,
    /// `true` iff evaluating `single_path_expr` on a 1-row `NULL` leaf can yield `true`
    /// (suppresses `single_path_falsify` when an enclosing `Plan::Struct` along `path` is nullable).
    pub single_path_null_can_satisfy: bool,
    /// The host rechecks this predicate, so execution may skip it.
    pub advisory: bool,
    /// `true` iff every scalar operator inside `eval` is infallible (safe to evaluate on dead rows
    /// without risking division-by-zero, cast, or overflow errors).
    pub is_infallible: bool,
    /// Pre-bound minimal `k`-column `DType::Struct` expression for multi-column top-level conjuncts.
    pub sub_struct_expr: Option<CompiledSubStructExpr>,
}

impl CompiledConjunct {
    /// Returns top-level `Plan::Dict` pushdown eligibility (`nullable_codes = true`).
    #[inline]
    #[must_use]
    pub const fn dict_pushdown(&self) -> DictPushdownEligibility<FieldOrdinal> {
        self.dict_pushdown
    }

    /// Returns precomputed top-level `Plan::Dict` pushdown eligibility for `nullable_codes`.
    #[inline]
    #[must_use]
    pub const fn dict_pushdown_for_nullability(
        &self,
        nullable_codes: bool,
    ) -> DictPushdownEligibility<FieldOrdinal> {
        if nullable_codes {
            self.dict_pushdown
        } else {
            self.dict_pushdown_non_nullable
        }
    }

    /// Returns arbitrary-depth [`FieldPath`] `Plan::Dict` pushdown eligibility (`nullable_codes = true`).
    #[inline]
    #[must_use]
    pub const fn dict_pushdown_path(&self) -> &DictPushdownEligibility<FieldPath> {
        &self.dict_pushdown_path
    }

    /// Returns precomputed [`FieldPath`] `Plan::Dict` pushdown eligibility for `nullable_codes`.
    #[inline]
    #[must_use]
    pub const fn dict_pushdown_path_for_nullability(
        &self,
        nullable_codes: bool,
    ) -> &DictPushdownEligibility<FieldPath> {
        if nullable_codes {
            &self.dict_pushdown_path
        } else {
            &self.dict_pushdown_path_non_nullable
        }
    }

    /// Whether the host rechecks this static or dynamic predicate.
    #[inline]
    #[must_use]
    pub const fn is_advisory(&self) -> bool {
        self.advisory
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::FutureExt;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_error::VortexResult;
    use vortex_expr::{ScalarFnExprExt, get_item, root};

    use crate::IoContext;
    use crate::compile::evidence::CompiledProof;
    use crate::compile::{EvidenceEvaluator, ZoneStats};
    use crate::expr::{Utf8PrefixIn, Utf8PrefixInOptions};
    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{ZoneBounds, ZoneSource, ZoneStatRequest};

    #[derive(Debug)]
    struct StaticUtf8Zones {
        bounds: ZoneBounds,
        stats: Vec<Option<ZoneStats>>,
    }

    impl ZoneSource for StaticUtf8Zones {
        fn zone_bounds(&self) -> ZoneBounds {
            self.bounds.clone()
        }

        fn bind_zone_stats<'a>(
            &'a self,
            requests: &'a [ZoneStatRequest<'a>],
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
            let col_dtype = DType::Utf8(Nullability::NonNullable);
            let res = requests
                .iter()
                .map(|req| {
                    ZoneStats::bind_stat_array(
                        &self.stats,
                        &self.bounds,
                        &col_dtype,
                        req.agg,
                        req.stat_dtype,
                    )
                })
                .collect();
            futures::future::ready(res).boxed()
        }
    }

    #[test]
    fn evidence_evaluator_prunes_zones_directly_on_utf8_prefix_in() -> VortexResult<()> {
        let session = crate::session::new_scan_session();
        let table_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["phone"]),
                vec![DType::Utf8(Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        // Bare `Utf8PrefixIn` without any `and(envelope, ...)` wrapper.
        let opts = Utf8PrefixInOptions::new(2, &["13", "31", "23", "29", "30", "18", "17"], &[]);
        let pred = Utf8PrefixIn
            .new_expr(opts, [get_item("phone", root())])
            .bind(&table_dt)?;

        let falsify = EvidenceEvaluator::compile_falsify_with_session(&pred, &session)
            .expect("Utf8PrefixIn must compile a native falsify proof");
        let compiled = CompiledProof::compile(falsify)?;

        // 4 zones:
        // z0: ["01-000", "12-999"] -> max < "13" => PRUNED
        // z1: ["13-000", "19-999"] -> overlaps   => KEPT
        // z2: ["31-000", "31-999"] -> overlaps   => KEPT
        // z3: ["32-000", "99-999"] -> min >= "32" => PRUNED
        let mk_zone = |lo: &str, hi: &str| {
            Some(ZoneStats::from_raw_bounds(
                Some(Scalar::from(lo)),
                Some(Scalar::from(hi)),
                Some(0),
                Some(0),
                true,
                &DType::Utf8(Nullability::NonNullable),
            ))
        };
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 10,
            row_count: 40,
        };
        let source = StaticUtf8Zones {
            bounds: bounds.clone(),
            stats: vec![
                mk_zone("01-000", "12-999"),
                mk_zone("13-000", "19-999"),
                mk_zone("31-000", "31-999"),
                mk_zone("32-000", "99-999"),
            ],
        };
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut io_session = scope.session();
        let mut io = IoContext::new(&scope, &mut io_session);
        let mut ctx = vortex_array::ExecutionCtx::new(session.clone());
        let pruned = futures::FutureExt::now_or_never(EvidenceEvaluator::eval_compiled_proof(
            &compiled, &source, &bounds, &mut io, &mut ctx,
        ))
        .expect("in-memory zone proof completes synchronously")?;

        assert!(pruned.value(0), "zone below min prefix '13' must be pruned");
        assert!(!pruned.value(1), "zone overlapping '13'..'19' must be kept");
        assert!(!pruned.value(2), "zone overlapping '31' must be kept");
        assert!(pruned.value(3), "zone >= '32' must be pruned");

        // Also confirm Utf8PrefixIn executes directly via the unified session.
        let sample =
            VarBinViewArray::from_iter_str(["12-999", "13-000", "31-999", "32-000"]).into_array();
        let root_pred = Utf8PrefixIn
            .new_expr(Utf8PrefixInOptions::new(2, &["13", "31"], &[]), [root()])
            .bind(sample.dtype())?;
        let mask = vortex_expr::ArrayExprExt::apply_bound(sample, &root_pred)?
            .execute::<vortex_array::arrays::BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        assert_eq!(
            (0..4).map(|i| mask.value(i)).collect::<Vec<_>>(),
            vec![false, true, true, false]
        );
        Ok(())
    }
}
