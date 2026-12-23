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
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar, StringLike};
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BufferAllocatorRef, ByteBuffer};
use vortex_error::VortexResult;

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

    /// Constructs [`ZoneStats`] from explicit directional [`LowerBound`] and [`UpperBound`]s.
    ///
    /// - Sets `is_exact = true` only when **both** bounds are present and [`LowerBound::Exact`] /
    ///   [`UpperBound::Exact`].
    /// - Automatically initializes `nan_count = Some(0)` when any bound carries a non-float
    ///   `DType` and `nan_count` is omitted.
    #[must_use]
    pub fn from_directional_bounds(
        lower: Option<LowerBound>,
        upper: Option<UpperBound>,
        null_count: Option<u64>,
        nan_count: Option<u64>,
    ) -> Self {
        let is_exact = matches!(
            (&lower, &upper),
            (Some(LowerBound::Exact(_)), Some(UpperBound::Exact(_)))
        );
        let non_float_bound = lower
            .as_ref()
            .map(LowerBound::scalar)
            .or_else(|| upper.as_ref().map(UpperBound::scalar))
            .is_some_and(|s| !s.dtype().is_float());
        let resolved_nan_count = nan_count.or_else(|| non_float_bound.then_some(0));
        Self {
            min: lower.map(LowerBound::into_scalar),
            max: upper.map(UpperBound::into_scalar),
            null_count,
            nan_count: resolved_nan_count,
            is_exact,
        }
    }

    /// Pit-of-success constructor for writers that prefix-truncated UTF-8 (or Binary) `min` and
    /// `max` bounds **without** incrementing `max` into a valid upper bound.
    ///
    /// - Keeps `min` as [`LowerBound::InclusiveLower`] (since `prefix(s) <= s`).
    /// - Increments `max` lexicographically into [`UpperBound::InclusiveUpper`] (`s < succ(prefix(s))`),
    ///   or discards `max` (`None`) on `\u{10FFFF}` / `0xFF` overflow so no upper-bound rule can
    ///   ever mis-prune or mis-satisfy.
    /// - Marks `is_exact = false` and sets `nan_count = Some(0)` for non-float dtypes.
    #[must_use]
    pub fn from_truncated_utf8(
        min: Option<Scalar>,
        max: Option<Scalar>,
        null_count: Option<u64>,
    ) -> Self {
        let lower = min.filter(|s| !s.is_null()).map(LowerBound::InclusiveLower);
        let upper = max
            .filter(|s| !s.is_null())
            .and_then(|s| Self::increment_truncated_upper_scalar(&s))
            .map(UpperBound::InclusiveUpper);
        let mut out = Self::from_directional_bounds(lower, upper, null_count, Some(0));
        out.is_exact = false;
        out
    }

    fn increment_truncated_upper_scalar(s: &Scalar) -> Option<Scalar> {
        let nullability: Nullability = s.dtype().nullability();
        if let Some(utf8) = s.as_utf8_opt() {
            let val = utf8.value()?;
            let succ = val.as_str().to_owned().increment().ok()?;
            return Some(Scalar::utf8(succ, nullability));
        }
        if let Some(bin) = s.as_binary_opt() {
            let bytes = bin.value()?;
            let mut buf = bytes.as_slice().to_vec();
            for b in buf.iter_mut().rev() {
                let (next, overflow) = b.overflowing_add(1);
                *b = next;
                if !overflow {
                    return Some(Scalar::binary(ByteBuffer::from(buf), nullability));
                }
            }
            return None;
        }
        None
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
    /// Normalized single-column equality / `IN` / `OR`-of-`Eq` / `ListContains` membership set,
    /// consumed by [`crate::plan::SecondaryIndex::prepare_index`].
    pub eq_set: Option<super::program::EqSet>,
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
