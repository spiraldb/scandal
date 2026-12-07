//! `ZoneStats` helper and `CompiledConjunct` descriptor for Stage-1 compilation.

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
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::VortexResult;

use crate::plan::{ColMask, FieldId, FieldPath, ZoneBounds};

use super::dict_pushdown::{DictPathPushdownEligibility, DictPushdownEligibility};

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
        let target_dt = stat_dtype.as_nullable();

        if agg.is::<Min>() {
            let mut builder =
                builder_with_capacity_in(&target_dt, nzones, BufferAllocatorRef::static_ref());
            for opt in zones {
                match opt.as_ref().and_then(|st| st.min.as_ref()) {
                    Some(sc) if !sc.is_null() && !Self::is_nan_scalar(sc) => {
                        let widened = Self::widen_min_zero(sc).into_nullable();
                        let aligned = if widened.dtype() == &target_dt {
                            widened
                        } else {
                            widened.cast(&target_dt)?
                        };
                        builder.append_scalar(&aligned)?;
                    }
                    _ => builder.append_null(),
                }
            }
            return Ok(Some(builder.finish()));
        }

        if agg.is::<Max>() {
            let mut builder =
                builder_with_capacity_in(&target_dt, nzones, BufferAllocatorRef::static_ref());
            for opt in zones {
                // When `!is_exact && min == max` (a writer that truncated without incrementing `max`),
                // `max` is NOT a valid upper bound and would falsely prove `min == max` for `!=`/`==`!
                let suppressed_unincremented = opt
                    .as_ref()
                    .is_some_and(|st| !st.is_exact && st.min.is_some() && st.min == st.max);
                match opt
                    .as_ref()
                    .filter(|_| !suppressed_unincremented)
                    .and_then(|st| st.max.as_ref())
                {
                    Some(sc) if !sc.is_null() && !Self::is_nan_scalar(sc) => {
                        let widened = Self::widen_max_zero(sc).into_nullable();
                        let aligned = if widened.dtype() == &target_dt {
                            widened
                        } else {
                            widened.cast(&target_dt)?
                        };
                        builder.append_scalar(&aligned)?;
                    }
                    _ => builder.append_null(),
                }
            }
            return Ok(Some(builder.finish()));
        }

        if agg.is::<NullCount>() {
            let arr = PrimitiveArray::from_option_iter(zones.iter().enumerate().map(|(z, opt)| {
                let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
                opt.as_ref()
                    .and_then(|st| st.null_count)
                    .filter(|&nc| nc <= z_rows)
            }));
            return Ok(Some(arr.into_array()));
        }

        if agg.is::<NanCount>() {
            let is_flt = col_dtype.is_float();
            let arr = PrimitiveArray::from_option_iter(zones.iter().enumerate().map(|(z, opt)| {
                let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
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
                let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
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
                let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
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

/// Precompiled filter conjunct bundling open `BoundExpression` residual evaluation,
/// `falsify`/`satisfy` proofs, referenced `ColMask`, and single-column `Plan::Dict` / per-column
/// `Plan::Indexed` pushdown forms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledConjunct {
    /// Residual predicate bound to the scan's root `DType`.
    pub eval: BoundExpression,
    /// Optional stats-backed falsifier (`true` => 0 rows in zone can match).
    pub falsify_proof: Option<BoundExpression>,
    /// Optional stats-backed satisfier (`true` => ALL rows in zone match).
    pub satisfy_proof: Option<BoundExpression>,
    /// Minimal referenced column/path mask for late materialization.
    pub filter_cols: ColMask,
    /// `Plan::Dict` values-pushdown eligibility (`nullable_codes = true` conservative check).
    pub dict_pushdown: DictPushdownEligibility,
    /// Arbitrary-depth [`FieldPath`] `Plan::Dict` values-pushdown eligibility (`nullable_codes = true`).
    pub dict_pushdown_path: DictPathPushdownEligibility,
    /// When `eval` references a single top-level column `col_id`, holds `(col_id, col_rooted_expr)`
    /// where `get_item(col_name, root())` has been rewritten to `root()` at `col_dtype`.
    pub single_col_expr: Option<(FieldId, BoundExpression)>,
    /// Precompiled `falsify` proof for `single_col_expr` (used on per-column `Plan::Indexed`, e.g. `VortexZoneSource`).
    pub single_col_falsify: Option<BoundExpression>,
    /// Precompiled `satisfy` proof for `single_col_expr` (used on per-column `Plan::Indexed`, e.g. `VortexZoneSource`).
    pub single_col_satisfy: Option<BoundExpression>,
    /// When `eval` references a single arbitrary-depth [`FieldPath`], holds `(path, path_rooted_expr)`
    /// where the `GetItem` chain for `path` has been rewritten to `root()` at the target `DType`.
    pub single_path_expr: Option<(FieldPath, BoundExpression)>,
    /// Precompiled `falsify` proof for `single_path_expr` (used on nested & top-level `Plan::Indexed`).
    pub single_path_falsify: Option<BoundExpression>,
    /// Precompiled `satisfy` proof for `single_path_expr` (used on nested & top-level `Plan::Indexed`).
    pub single_path_satisfy: Option<BoundExpression>,
    /// `true` iff evaluating `single_path_expr` on a 1-row `NULL` leaf can yield `true`
    /// (suppresses `single_path_falsify` when an enclosing `Plan::Struct` along `path` is nullable).
    pub single_path_null_can_satisfy: bool,
    /// `true` iff this conjunct is a purely-dynamic pushdown filter (e.g. Top-K or HashJoin
    /// `DynamicExpression` / `DynamicComparison`) whose producer re-applies the predicate upstream,
    /// allowing adaptive unselective backoff with periodic and `dyn_gen` re-probing.
    pub advisory_dynamic: bool,
}

impl CompiledConjunct {
    /// Returns top-level `Plan::Dict` pushdown eligibility (`nullable_codes = true`).
    #[inline]
    #[must_use]
    pub const fn dict_pushdown(&self) -> DictPushdownEligibility {
        self.dict_pushdown
    }

    /// Returns arbitrary-depth [`FieldPath`] `Plan::Dict` pushdown eligibility (`nullable_codes = true`).
    #[inline]
    #[must_use]
    pub const fn dict_pushdown_path(&self) -> &DictPathPushdownEligibility {
        &self.dict_pushdown_path
    }

    /// Returns `true` iff this conjunct is eligible for advisory unselective dynamic backoff.
    #[inline]
    #[must_use]
    pub const fn is_advisory_dynamic(&self) -> bool {
        self.advisory_dynamic
    }
}
