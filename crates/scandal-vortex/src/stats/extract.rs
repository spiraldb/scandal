//! Extraction and prebuilt columnar caching of [`ZoneStats`] from Vortex `ZonedLayout` and `AggregateStats`.

use std::ops::Range;

use vortex_array::aggregate_fn::fns::bounded_max::{BOUNDED_MAX_BOUND, BoundedMax};
use vortex_array::aggregate_fn::fns::bounded_min::BoundedMin;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnSatisfaction};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use scandal::compile::ZoneStats;
use scandal::plan::{AggRequest, ZoneBounds};

use crate::registry::PrebuiltZoneStatColumns;

pub(crate) fn canon_opt(
    col: Option<&ArrayRef>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    match col {
        Some(c) => c
            .clone()
            .execute::<Canonical>(ctx)
            .map(|can| Some(can.into_array())),
        None => Ok(None),
    }
}

/// Resolve mergeable state before any pruning projection. In particular,
/// BoundedMax must retain both the bound and the unknown bit.
pub(super) fn resolve_zone_partial<'a>(
    st: &'a StructArray,
    aggregate_fns: &[AggregateFnRef],
    req: &AggRequest,
) -> Option<&'a ArrayRef> {
    let legacy = Stat::from_aggregate_fn(req.func());
    // Legacy truncated extrema require the per-zone precision checks in
    // extract_zone_stats_from_struct even when the scalar type matches.
    let truncated = match legacy {
        Some(Stat::Min) => st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED),
        Some(Stat::Max) => st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED),
        _ => None,
    };
    if truncated.is_some() {
        return None;
    }
    st.unmasked_field_by_name_opt(req.func().to_string())
        .or_else(|| {
            aggregate_fns
                .iter()
                .filter(|stored| stored.can_satisfy(req.func()).is_exact())
                .find_map(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
        })
        .or_else(|| st.unmasked_field_by_name_opt(legacy?.name()))
}

/// Resolves a stored zone-map field array for `requested` using the same precedence as
/// upstream `vortex_layout::layouts::zoned::zone_map::ZoneMap`:
/// 1. Direct `requested.to_string()` field match (`AggregateFnSatisfaction::Exact`).
/// 2. `stored.can_satisfy(requested)`: `Exact` over `Approximate`, returning the finalized
///    result array (via `BoundedMax.finalize` / `get_item(BOUNDED_MAX_BOUND)` when `BoundedMax`)
///    and whether the match is `Exact`.
/// 3. Legacy `Stat::name()` fallback when `aggregate_fns` is empty (e.g. `vortex.stats`).
pub(super) fn resolve_zone_stat_column(
    st: &StructArray,
    aggregate_fns: &[AggregateFnRef],
    requested: &AggregateFnRef,
) -> VortexResult<Option<(ArrayRef, bool)>> {
    let field_name = requested.to_string();
    if let Some(col) = st.unmasked_field_by_name_opt(&field_name) {
        return finalize_stored_stat_column(requested, col).map(|arr| Some((arr, true)));
    }

    let mut approximate: Option<(&AggregateFnRef, &ArrayRef)> = None;
    for stored in aggregate_fns {
        let Some(col) = st.unmasked_field_by_name_opt(stored.to_string()) else {
            continue;
        };
        match stored.can_satisfy(requested) {
            AggregateFnSatisfaction::Exact => {
                return finalize_stored_stat_column(stored, col).map(|arr| Some((arr, true)));
            }
            AggregateFnSatisfaction::Approximate => {
                approximate = Some((stored, col));
            }
            AggregateFnSatisfaction::No => {}
        }
    }
    if let Some((stored, col)) = approximate {
        return finalize_stored_stat_column(stored, col).map(|arr| Some((arr, false)));
    }

    if let Some(stat) = Stat::from_aggregate_fn(requested)
        && let Some(col) = st.unmasked_field_by_name_opt(stat.name())
    {
        return Ok(Some((col.clone(), true)));
    }

    // Fallback when `aggregate_fns` was omitted by a synthetic unit-test `StructArray`:
    // scan field names for `BoundedMin` / `BoundedMax` prefixes satisfying `Stat::Min` / `Stat::Max`.
    if aggregate_fns.is_empty() {
        if Stat::Min.aggregate_fn().as_ref() == Some(requested)
            && let Some(col) = find_field_with_prefix(st, "vortex.bounded_min")
        {
            return Ok(Some((col.clone(), false)));
        }
        if Stat::Max.aggregate_fn().as_ref() == Some(requested)
            && let Some(col) = find_field_with_prefix(st, "vortex.bounded_max")
        {
            return col
                .get_item(BOUNDED_MAX_BOUND)
                .map(|arr| Some((arr, false)));
        }
    }

    Ok(None)
}

fn finalize_stored_stat_column(stored: &AggregateFnRef, col: &ArrayRef) -> VortexResult<ArrayRef> {
    if stored.is::<BoundedMax>() {
        col.get_item(BOUNDED_MAX_BOUND)
    } else {
        Ok(col.clone())
    }
}

pub(crate) fn canonical_stat_col(
    st: &StructArray,
    stat: Stat,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    canon_opt(resolve_exact_stat_col(st, &[], stat).as_ref(), ctx)
}

pub(crate) fn canonical_prefixed_col(
    st: &StructArray,
    prefix: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    canon_opt(find_field_with_prefix(st, prefix), ctx)
}

pub(crate) fn canonical_field_col(
    st: &StructArray,
    name: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    canon_opt(st.unmasked_field_by_name_opt(name), ctx)
}

fn find_field_with_prefix<'a>(st: &'a StructArray, prefix: &str) -> Option<&'a ArrayRef> {
    st.struct_fields()
        .names()
        .iter()
        .enumerate()
        .find_map(|(idx, name)| {
            name.as_ref()
                .starts_with(prefix)
                .then(|| st.unmasked_field(idx))
        })
}

fn has_bounded_stat_fields(st: &StructArray, aggregate_fns: &[AggregateFnRef]) -> bool {
    aggregate_fns
        .iter()
        .any(|f| f.is::<BoundedMin>() || f.is::<BoundedMax>())
        || find_field_with_prefix(st, "vortex.bounded_min").is_some()
        || find_field_with_prefix(st, "vortex.bounded_max").is_some()
}

fn resolve_stat_col(
    st: &StructArray,
    aggregate_fns: &[AggregateFnRef],
    stat: Stat,
) -> VortexResult<Option<(ArrayRef, bool)>> {
    match stat.aggregate_fn() {
        Some(f) => resolve_zone_stat_column(st, aggregate_fns, &f),
        None => Ok(None),
    }
}

pub(crate) fn resolve_exact_stat_col(
    st: &StructArray,
    aggregate_fns: &[AggregateFnRef],
    stat: Stat,
) -> Option<ArrayRef> {
    resolve_stat_col(st, aggregate_fns, stat)
        .ok()
        .flatten()
        .filter(|(_, exact)| *exact)
        .map(|(arr, _)| arr)
}

pub(super) fn extract_zone_stats_from_struct(
    st: &StructArray,
    col_dtype: &DType,
    aggregate_fns: &[AggregateFnRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<ZoneStats>> {
    let n = st.len();
    let (min_col, min_exact_fn) = match resolve_stat_col(st, aggregate_fns, Stat::Min)? {
        Some((arr, exact)) => (canon_opt(Some(&arr), ctx)?, exact),
        None => (None, false),
    };
    let (max_col, max_exact_fn) = match resolve_stat_col(st, aggregate_fns, Stat::Max)? {
        Some((arr, exact)) => (canon_opt(Some(&arr), ctx)?, exact),
        None => (None, false),
    };
    let min_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED), ctx)?;
    let max_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED), ctx)?;
    let nc_col = match resolve_exact_stat_col(st, aggregate_fns, Stat::NullCount) {
        Some(arr) => canon_opt(Some(&arr), ctx)?,
        None => None,
    };
    let nan_col = match resolve_exact_stat_col(st, aggregate_fns, Stat::NaNCount) {
        Some(arr) => canon_opt(Some(&arr), ctx)?,
        None => None,
    };

    let mut out = Vec::with_capacity(n);
    for z in 0..n {
        let min_trunc = !min_exact_fn || is_trunc_at(min_trunc_col.as_ref(), z, ctx)?;
        let max_trunc = !max_exact_fn || is_trunc_at(max_trunc_col.as_ref(), z, ctx)?;

        let raw_min = min_col
            .as_ref()
            .map(|c| c.execute_scalar(z, ctx))
            .transpose()?;
        let raw_max = max_col
            .as_ref()
            .map(|c| c.execute_scalar(z, ctx))
            .transpose()?;

        let null_count = match nc_col.as_ref() {
            Some(c) => scalar_as_u64(&c.execute_scalar(z, ctx)?),
            None => None,
        };
        let nan_count = if !col_dtype.is_float() {
            Some(0)
        } else {
            match nan_col.as_ref() {
                Some(c) => scalar_as_u64(&c.execute_scalar(z, ctx)?),
                None => None,
            }
        };

        out.push(ZoneStats::from_raw_bounds(
            raw_min,
            raw_max,
            null_count,
            nan_count,
            !min_trunc && !max_trunc,
            col_dtype,
        ));
    }
    Ok(out)
}

fn is_trunc_at(col: Option<&ArrayRef>, z: usize, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
    match col {
        Some(c) => Ok(c
            .execute_scalar(z, ctx)?
            .as_bool_opt()
            .and_then(|b| b.value())
            .unwrap_or(true)),
        None => Ok(false),
    }
}

pub(super) fn zone_stats_from_aggregate_stats(
    agg_st: &AggregateStats,
    col_dtype: &DType,
) -> Option<ZoneStats> {
    let min_fn = Stat::Min.aggregate_fn()?;
    let max_fn = Stat::Max.aggregate_fn()?;
    let (min, min_exact) = extract_bound_from_precision(
        agg_st.get(&min_fn),
        col_dtype.is_float(),
        ZoneStats::widen_min_zero,
    );
    let (max, max_exact) = extract_bound_from_precision(
        agg_st.get(&max_fn),
        col_dtype.is_float(),
        ZoneStats::widen_max_zero,
    );
    let null_count = Stat::NullCount
        .aggregate_fn()
        .and_then(|f| agg_st.get(&f).as_exact().and_then(|s| scalar_as_u64(&s)));
    let nan_count = if !col_dtype.is_float() {
        Some(0)
    } else {
        Stat::NaNCount
            .aggregate_fn()
            .and_then(|f| agg_st.get(&f).as_exact().and_then(|s| scalar_as_u64(&s)))
    };
    Some(ZoneStats {
        min,
        max,
        null_count,
        nan_count,
        is_exact: min_exact && max_exact,
    })
}

fn extract_bound_from_precision(
    prec: Precision<Scalar>,
    is_float: bool,
    widen: fn(&Scalar) -> Scalar,
) -> (Option<Scalar>, bool) {
    match prec {
        Precision::Exact(s) if !s.is_null() && !ZoneStats::is_nan_scalar(&s) => {
            let widened = widen(&s);
            let exact = !is_float || widened == s;
            (Some(widened), exact)
        }
        Precision::Inexact(s) if !s.is_null() && !ZoneStats::is_nan_scalar(&s) => {
            (Some(widen(&s)), false)
        }
        _ => (None, false),
    }
}

/// Zero-copy columnar extraction of `min`, `max`, `null_count`, and `nan_count` directly from a
/// decoded `ZonedLayout` `StructArray`, avoiding per-zone `Scalar` unpacking and array rebuilding
/// on the 99% non-float, non-truncated common case.
pub(super) fn build_prebuilt_from_struct(
    st: &StructArray,
    col_dtype: &DType,
    aggregate_fns: &[AggregateFnRef],
    zone_len: u64,
    row_count: u64,
    ctx: &mut ExecutionCtx,
) -> VortexResult<PrebuiltZoneStatColumns> {
    let n = st.len();
    if n == 0 || col_dtype.is_struct() {
        return Ok(PrebuiltZoneStatColumns {
            col_dtype: Some(col_dtype.clone()),
            ..PrebuiltZoneStatColumns::default()
        });
    }

    let is_all_false_bool =
        |col: Option<&ArrayRef>, ctx: &mut ExecutionCtx| -> VortexResult<bool> {
            let Some(arr) = col else {
                return Ok(true);
            };
            let b = arr.clone().execute::<BoolArray>(ctx)?;
            Ok(b.all_valid(ctx)? && b.into_bit_buffer().true_count() == 0)
        };

    let min_arr = if !col_dtype.is_float()
        && is_all_false_bool(st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED), ctx)?
    {
        resolve_exact_stat_col(st, aggregate_fns, Stat::Min)
    } else {
        None
    };

    let max_arr = if !col_dtype.is_float()
        && is_all_false_bool(st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED), ctx)?
    {
        resolve_exact_stat_col(st, aggregate_fns, Stat::Max)
    } else {
        None
    };

    if has_bounded_stat_fields(st, aggregate_fns) && (min_arr.is_none() || max_arr.is_none()) {
        let extracted = extract_zone_stats_from_struct(st, col_dtype, aggregate_fns, ctx)?;
        return Ok(build_prebuilt_stat_columns(
            &extracted, col_dtype, zone_len, row_count,
        ));
    }

    let null_count_arr = resolve_exact_stat_col(st, aggregate_fns, Stat::NullCount);
    let nan_count_arr = if !col_dtype.is_float() {
        Some(ConstantArray::new(Scalar::primitive(0u64, Nullability::Nullable), n).into_array())
    } else {
        resolve_exact_stat_col(st, aggregate_fns, Stat::NaNCount)
    };

    Ok(PrebuiltZoneStatColumns {
        col_dtype: Some(col_dtype.clone()),
        min_arr,
        max_arr,
        null_count_arr,
        nan_count_arr,
    })
}

pub(super) fn build_prebuilt_stat_columns(
    extracted: &[ZoneStats],
    col_dtype: &DType,
    zone_len: u64,
    row_count: u64,
) -> PrebuiltZoneStatColumns {
    if extracted.is_empty() {
        return PrebuiltZoneStatColumns {
            col_dtype: Some(col_dtype.clone()),
            ..PrebuiltZoneStatColumns::default()
        };
    }
    let opt_zones: Vec<Option<ZoneStats>> = extracted.iter().cloned().map(Some).collect();
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: zone_len.max(1),
        row_count,
    };
    let val_dt = col_dtype.as_nullable();
    let u64_dt = DType::Primitive(PType::U64, Nullability::Nullable);
    let bind = |stat: Stat, dt: &DType| {
        stat.aggregate_fn().and_then(|f| {
            ZoneStats::bind_stat_array(&opt_zones, &bounds, col_dtype, &f, dt)
                .ok()
                .flatten()
        })
    };
    PrebuiltZoneStatColumns {
        col_dtype: Some(col_dtype.clone()),
        min_arr: bind(Stat::Min, &val_dt),
        max_arr: bind(Stat::Max, &val_dt),
        null_count_arr: bind(Stat::NullCount, &u64_dt),
        nan_count_arr: bind(Stat::NaNCount, &u64_dt),
    }
}

pub(crate) fn align_stat_dtype(arr: ArrayRef, stat_dtype: &DType) -> VortexResult<ArrayRef> {
    let target_dt = stat_dtype.as_nullable();
    if arr.dtype() == &target_dt {
        Ok(arr)
    } else {
        arr.cast(target_dt)
    }
}

pub(super) fn lookup_prebuilt_stat(
    prebuilt: &PrebuiltZoneStatColumns,
    agg: &AggregateFnRef,
    stat_dtype: &DType,
    slice_range: Option<Range<usize>>,
) -> VortexResult<Option<ArrayRef>> {
    let cand = match Stat::from_aggregate_fn(agg) {
        Some(Stat::Min) => prebuilt.min_arr.as_ref(),
        Some(Stat::Max) => prebuilt.max_arr.as_ref(),
        Some(Stat::NullCount) => prebuilt.null_count_arr.as_ref(),
        Some(Stat::NaNCount) => prebuilt.nan_count_arr.as_ref(),
        _ => None,
    };
    let Some(base_arr) = cand else {
        return Ok(None);
    };
    let sliced = match slice_range {
        Some(r) if r != (0..base_arr.len()) => base_arr.slice(r)?,
        _ => base_arr.clone(),
    };
    align_stat_dtype(sliced, stat_dtype).map(Some)
}

pub(crate) fn scalar_as_u64(s: &Scalar) -> Option<u64> {
    u64::try_from(s).ok()
}
