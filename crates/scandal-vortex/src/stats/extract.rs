//! Resolve raw mergeable states separately from pruning bounds.

use std::num::NonZeroUsize;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::bounded_max::BoundedMax;
use vortex_array::aggregate_fn::fns::bounded_min::BoundedMin;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use scandal::compile::ZoneStats;
use scandal::plan::AggRequest;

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
    // VortexZoneTable even when the scalar type matches.
    let truncated = match legacy {
        Some(Stat::Min) => st.unmasked_field_by_name_opt(MIN_IS_TRUNCATED),
        Some(Stat::Max) => st.unmasked_field_by_name_opt(MAX_IS_TRUNCATED),
        _ => None,
    };
    if truncated.is_some() {
        return None;
    }
    exact_column(st, aggregate_fns, req.func())
}

/// Approximate extrema belong exclusively to VortexZoneTable, which also
/// handles the unknown flag and truncation metadata.
pub(super) fn exact_column<'a>(
    st: &'a StructArray,
    aggregate_fns: &[AggregateFnRef],
    requested: &AggregateFnRef,
) -> Option<&'a ArrayRef> {
    st.unmasked_field_by_name_opt(requested.to_string())
        .or_else(|| {
            aggregate_fns
                .iter()
                .filter(|stored| stored.can_satisfy(requested).is_exact())
                .find_map(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
        })
        .or_else(|| st.unmasked_field_by_name_opt(Stat::from_aggregate_fn(requested)?.name()))
}

pub(crate) fn canonical_stat_col(
    st: &StructArray,
    aggregates: &[AggregateFnRef],
    stat: Stat,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    canon_opt(resolve_exact_stat_col(st, aggregates, stat).as_ref(), ctx)
}

/// Use the physical aggregate declaration and its exact options. Older
/// layouts with no descriptors carry the byte limit in the field name.
pub(crate) fn bounded_field(
    fields: &StructFields,
    aggregates: &[AggregateFnRef],
    stat: Stat,
) -> Option<usize> {
    let prefix = match stat {
        Stat::Min => "vortex.bounded_min",
        Stat::Max => "vortex.bounded_max",
        _ => return None,
    };
    if !aggregates.is_empty() {
        return aggregates
            .iter()
            .filter(|agg| match stat {
                Stat::Min => agg.is::<BoundedMin>(),
                Stat::Max => agg.is::<BoundedMax>(),
                _ => false,
            })
            .find_map(|agg| fields.find(agg.to_string()));
    }
    fields.names().iter().position(|name| {
        let Some(suffix) = name.as_ref().strip_prefix(prefix) else {
            return false;
        };
        suffix.is_empty()
            || suffix
                .strip_prefix('(')
                .and_then(|rest| rest.strip_suffix(')'))
                .is_some_and(|bytes| {
                    bytes.bytes().all(|b| b.is_ascii_digit())
                        && bytes.parse::<NonZeroUsize>().is_ok()
                })
    })
}

pub(crate) fn canonical_bounded_col(
    st: &StructArray,
    aggregates: &[AggregateFnRef],
    stat: Stat,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let index = bounded_field(st.struct_fields(), aggregates, stat);
    canon_opt(index.map(|i| st.unmasked_field(i)), ctx)
}

pub(crate) fn canonical_field_col(
    st: &StructArray,
    name: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    canon_opt(st.unmasked_field_by_name_opt(name), ctx)
}

pub(crate) fn resolve_exact_stat_col(
    st: &StructArray,
    aggregate_fns: &[AggregateFnRef],
    stat: Stat,
) -> Option<ArrayRef> {
    exact_column(st, aggregate_fns, &stat.aggregate_fn()?).cloned()
}

pub(super) fn zone_stats_from_aggregate_stats(
    agg_st: &AggregateStats,
    col_dtype: &DType,
) -> Option<ZoneStats> {
    let min_fn = Stat::Min.aggregate_fn()?;
    let max_fn = Stat::Max.aggregate_fn()?;
    let min = agg_st.get(&min_fn);
    // An inexact legacy Max may be just a prefix. Only BoundedMax
    // guarantees a rounded upper bound (null when incrementing failed).
    let max = match agg_st.get(&max_fn) {
        Precision::Inexact(_) if matches!(col_dtype, DType::Utf8(_) | DType::Binary(_)) => {
            agg_st.iter()
                .find(|stat| stat.aggregate_fn().is::<BoundedMax>())
                .map_or(Precision::Absent, |stat| stat.value().clone().into_inexact())
        }
        max => max,
    };
    let exact = matches!(min, Precision::Exact(_)) && matches!(max, Precision::Exact(_));
    let value = |p| match p {
        Precision::Exact(s) | Precision::Inexact(s) => Some(s),
        Precision::Absent => None,
    };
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
    Some(ZoneStats::from_raw_bounds(
        value(min),
        value(max),
        null_count,
        nan_count,
        exact,
        col_dtype,
    ))
}

pub(crate) fn align_stat_dtype(arr: ArrayRef, stat_dtype: &DType) -> VortexResult<ArrayRef> {
    let target_dt = stat_dtype.as_nullable();
    if arr.dtype() == &target_dt {
        Ok(arr)
    } else {
        arr.cast(target_dt)
    }
}

pub(crate) fn scalar_as_u64(s: &Scalar) -> Option<u64> {
    u64::try_from(s).ok()
}
