//! Extraction and prebuilt columnar caching of [`ZoneStats`] from Vortex `ZonedLayout` and `AggregateStats`.

use std::ops::Range;

use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::bounded_max::{BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use scandal::compile::ZoneStats;
use scandal::plan::ZoneBounds;

use crate::registry::PrebuiltZoneStatColumns;

pub(super) fn canon_opt(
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

fn find_bounded_stat_field<'a>(st: &'a StructArray, prefix: &str) -> Option<&'a ArrayRef> {
    let sf = st.struct_fields();
    for (idx, name) in sf.names().iter().enumerate() {
        if name.as_ref().starts_with(prefix) {
            return Some(st.unmasked_field(idx));
        }
    }
    None
}

fn has_bounded_stat_fields(st: &StructArray) -> bool {
    find_bounded_stat_field(st, "vortex.bounded_min").is_some()
        || find_bounded_stat_field(st, "vortex.bounded_max").is_some()
}

fn extract_bounded_max_scalar(s: &Scalar) -> Option<Scalar> {
    if s.is_null() {
        return None;
    }
    let st = s.as_struct_opt()?;
    let unknown = st
        .field(BOUNDED_MAX_UNKNOWN)
        .or_else(|| st.field_by_idx(1))
        .and_then(|u| u.as_bool_opt().and_then(|b| b.value()))
        .unwrap_or(true);
    if unknown {
        return None;
    }
    let bound = st.field(BOUNDED_MAX_BOUND).or_else(|| st.field_by_idx(0))?;
    (!bound.is_null() && !bound.dtype().is_struct()).then_some(bound)
}

pub(super) fn extract_zone_stats_from_struct(
    st: &StructArray,
    col_dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<ZoneStats>> {
    let n = st.len();
    let exact_min_field = Stat::Min
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(Stat::Min.name()));
    let (min_field, min_from_bounded) = match exact_min_field {
        Some(col) => (Some(col), false),
        None => (find_bounded_stat_field(st, "vortex.bounded_min"), true),
    };
    let min_col = canon_opt(min_field, ctx)?;

    let exact_max_field = Stat::Max
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(Stat::Max.name()));
    let (max_field, max_from_bounded) = match exact_max_field {
        Some(col) => (Some(col), false),
        None => (find_bounded_stat_field(st, "vortex.bounded_max"), true),
    };
    let max_col = canon_opt(max_field, ctx)?;

    let min_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED), ctx)?;
    let max_trunc_col = canon_opt(st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED), ctx)?;
    let nc_col = canon_opt(
        Stat::NullCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NullCount.name())),
        ctx,
    )?;
    let nan_col = canon_opt(
        Stat::NaNCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NaNCount.name())),
        ctx,
    )?;

    let mut out = Vec::with_capacity(n);
    for z in 0..n {
        let min_trunc = min_from_bounded
            || match min_trunc_col.as_ref() {
                Some(c) => c
                    .execute_scalar(z, ctx)?
                    .as_bool_opt()
                    .and_then(|b| b.value())
                    .unwrap_or(true),
                None => false,
            };
        let max_trunc = max_from_bounded
            || match max_trunc_col.as_ref() {
                Some(c) => c
                    .execute_scalar(z, ctx)?
                    .as_bool_opt()
                    .and_then(|b| b.value())
                    .unwrap_or(true),
                None => false,
            };

        let mut float_widened = false;
        let raw_min = match min_col.as_ref() {
            Some(c) => {
                let s = c.execute_scalar(z, ctx)?;
                if s.is_null() || s.dtype().is_struct() || ZoneStats::is_nan_scalar(&s) {
                    None
                } else {
                    let widened = ZoneStats::widen_min_zero(&s);
                    if col_dtype.is_float() && widened != s {
                        float_widened = true;
                    }
                    Some(widened)
                }
            }
            None => None,
        };
        let raw_max = match max_col.as_ref() {
            Some(c) => {
                let s = c.execute_scalar(z, ctx)?;
                let extracted = if max_from_bounded || s.dtype().is_struct() {
                    extract_bounded_max_scalar(&s)
                } else if s.is_null() {
                    None
                } else {
                    Some(s)
                };
                match extracted {
                    Some(bound) if !ZoneStats::is_nan_scalar(&bound) => {
                        let widened = ZoneStats::widen_max_zero(&bound);
                        if col_dtype.is_float() && widened != bound {
                            float_widened = true;
                        }
                        Some(widened)
                    }
                    _ => None,
                }
            }
            None => None,
        };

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

        out.push(ZoneStats {
            is_exact: !min_trunc
                && !max_trunc
                && !float_widened
                && raw_min.is_some()
                && raw_max.is_some(),
            min: raw_min,
            max: raw_max,
            null_count,
            nan_count,
        });
    }
    Ok(out)
}

pub(super) fn zone_stats_from_aggregate_stats(
    agg_st: &AggregateStats,
    col_dtype: &DType,
) -> Option<ZoneStats> {
    let min_fn = Stat::Min.aggregate_fn()?;
    let max_fn = Stat::Max.aggregate_fn()?;
    let (min, min_exact) = match agg_st.get(&min_fn) {
        Precision::Exact(s) if !s.is_null() && !ZoneStats::is_nan_scalar(&s) => {
            let widened = ZoneStats::widen_min_zero(&s);
            let exact = !col_dtype.is_float() || widened == s;
            (Some(widened), exact)
        }
        Precision::Inexact(s) if !s.is_null() && !ZoneStats::is_nan_scalar(&s) => {
            (Some(ZoneStats::widen_min_zero(&s)), false)
        }
        _ => (None, false),
    };
    let (max, max_exact) = match agg_st.get(&max_fn) {
        Precision::Exact(s) if !s.is_null() && !ZoneStats::is_nan_scalar(&s) => {
            let widened = ZoneStats::widen_max_zero(&s);
            let exact = !col_dtype.is_float() || widened == s;
            (Some(widened), exact)
        }
        Precision::Inexact(s) if !s.is_null() && !ZoneStats::is_nan_scalar(&s) => {
            (Some(ZoneStats::widen_max_zero(&s)), false)
        }
        _ => (None, false),
    };
    let null_count = Stat::NullCount
        .aggregate_fn()
        .and_then(|f| match agg_st.get(&f) {
            Precision::Exact(s) => scalar_as_u64(&s),
            _ => None,
        });
    let nan_count = if !col_dtype.is_float() {
        Some(0)
    } else {
        Stat::NaNCount
            .aggregate_fn()
            .and_then(|f| match agg_st.get(&f) {
                Precision::Exact(s) => scalar_as_u64(&s),
                _ => None,
            })
    };
    Some(ZoneStats {
        min,
        max,
        null_count,
        nan_count,
        is_exact: min_exact && max_exact,
    })
}

/// Zero-copy columnar extraction of `min`, `max`, `null_count`, and `nan_count` directly from a
/// decoded `ZonedLayout` `StructArray`, avoiding per-zone `Scalar` unpacking and array rebuilding
/// on the 99% non-float, non-truncated common case.
pub(super) fn build_prebuilt_from_struct(
    st: &StructArray,
    col_dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<PrebuiltZoneStatColumns> {
    let n = st.len();
    if n == 0 || col_dtype.is_struct() {
        return Ok(PrebuiltZoneStatColumns {
            col_dtype: Some(col_dtype.clone()),
            ..PrebuiltZoneStatColumns::default()
        });
    }

    if has_bounded_stat_fields(st) {
        let extracted = extract_zone_stats_from_struct(st, col_dtype, ctx)?;
        return Ok(build_prebuilt_stat_columns(
            &extracted,
            col_dtype,
            8_192,
            8_192_u64.saturating_mul(n as u64),
        ));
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
        Stat::Min
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::Min.name()))
            .cloned()
    } else {
        None
    };

    let max_arr = if !col_dtype.is_float()
        && is_all_false_bool(st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED), ctx)?
    {
        Stat::Max
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::Max.name()))
            .cloned()
    } else {
        None
    };

    let null_count_arr = Stat::NullCount
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(Stat::NullCount.name()))
        .cloned();

    let nan_count_arr = if !col_dtype.is_float() {
        Some(ConstantArray::new(Scalar::primitive(0u64, Nullability::Nullable), n).into_array())
    } else {
        Stat::NaNCount
            .aggregate_fn()
            .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
            .or_else(|| st.unmasked_field_by_name_opt(Stat::NaNCount.name()))
            .cloned()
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
        zone_len: zone_len.max(1),
        row_count,
    };
    let val_dt = col_dtype.as_nullable();
    let u64_dt = DType::Primitive(PType::U64, Nullability::Nullable);
    let min_arr = Stat::Min.aggregate_fn().and_then(|f| {
        ZoneStats::bind_stat_array(&opt_zones, &bounds, col_dtype, &f, &val_dt)
            .ok()
            .flatten()
    });
    let max_arr = Stat::Max.aggregate_fn().and_then(|f| {
        ZoneStats::bind_stat_array(&opt_zones, &bounds, col_dtype, &f, &val_dt)
            .ok()
            .flatten()
    });
    let null_count_arr = Stat::NullCount.aggregate_fn().and_then(|f| {
        ZoneStats::bind_stat_array(&opt_zones, &bounds, col_dtype, &f, &u64_dt)
            .ok()
            .flatten()
    });
    let nan_count_arr = Stat::NaNCount.aggregate_fn().and_then(|f| {
        ZoneStats::bind_stat_array(&opt_zones, &bounds, col_dtype, &f, &u64_dt)
            .ok()
            .flatten()
    });
    PrebuiltZoneStatColumns {
        col_dtype: Some(col_dtype.clone()),
        min_arr,
        max_arr,
        null_count_arr,
        nan_count_arr,
    }
}

pub(super) fn lookup_prebuilt_stat(
    prebuilt: &PrebuiltZoneStatColumns,
    agg: &AggregateFnRef,
    stat_dtype: &DType,
    slice_range: Option<Range<usize>>,
) -> VortexResult<Option<ArrayRef>> {
    let cand: Option<&ArrayRef> = if Stat::Min.aggregate_fn().as_ref() == Some(agg) {
        prebuilt.min_arr.as_ref()
    } else if Stat::Max.aggregate_fn().as_ref() == Some(agg) {
        prebuilt.max_arr.as_ref()
    } else if Stat::NullCount.aggregate_fn().as_ref() == Some(agg) {
        prebuilt.null_count_arr.as_ref()
    } else if Stat::NaNCount.aggregate_fn().as_ref() == Some(agg) {
        prebuilt.nan_count_arr.as_ref()
    } else {
        None
    };
    let Some(base_arr) = cand else {
        return Ok(None);
    };
    let sliced = match slice_range {
        Some(r) if r != (0..base_arr.len()) => base_arr.slice(r)?,
        _ => base_arr.clone(),
    };
    let target_dt = stat_dtype.as_nullable();
    if sliced.dtype() == &target_dt {
        Ok(Some(sliced))
    } else {
        sliced.cast(target_dt).map(Some)
    }
}

fn scalar_as_u64(s: &Scalar) -> Option<u64> {
    let p = s.as_primitive_opt()?;
    match p.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}
