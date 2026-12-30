//! Resolve raw mergeable states separately from pruning bounds.

use scandal::condition::{InclusiveUpper, Zone};
use std::num::NonZeroUsize;
use std::sync::LazyLock;
use vortex_array::aggregate_fn::fns::all_nan::AllNan;
use vortex_array::aggregate_fn::fns::all_non_nan::AllNonNan;
use vortex_array::aggregate_fn::fns::all_non_null::AllNonNull;
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::bounded_max::BoundedMax;
use vortex_array::aggregate_fn::fns::bounded_min::BoundedMin;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::layouts::file_stats::AggregateStats;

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

/// Only an exact match on the aggregate options supplies a stored extreme.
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

/// A true flag proves an endpoint of the count. A false flag gives no count.
pub(super) struct Count {
    pub stat: Stat,
    pub all: AggregateFnRef,
    pub none: AggregateFnRef,
}

pub(super) static NULLS: LazyLock<Count> = LazyLock::new(|| Count {
    stat: Stat::NullCount,
    all: AllNull.bind(EmptyOptions),
    none: AllNonNull.bind(EmptyOptions),
});
pub(super) static NANS: LazyLock<Count> = LazyLock::new(|| Count {
    stat: Stat::NaNCount,
    all: AllNan.bind(EmptyOptions),
    none: AllNonNan.bind(EmptyOptions),
});

pub(super) fn flagged_count(rows: u64, all: bool, none: bool) -> Option<u64> {
    all.then_some(rows).or(none.then_some(0))
}

pub(super) fn zone_stats_from_aggregate_stats(
    agg_st: &AggregateStats,
    col_dtype: &DType,
    rows: u64,
) -> Option<Zone> {
    let min_fn = Stat::Min.aggregate_fn()?;
    let max_fn = Stat::Max.aggregate_fn()?;
    let min = agg_st.get(&min_fn);
    let max = agg_st.get(&max_fn);
    let value = |p| match p {
        Precision::Exact(s) | Precision::Inexact(s) => Some(s),
        Precision::Absent => None,
    };
    let count = |kind: &Count, possible: bool| {
        if !possible {
            return Some(0);
        }
        let flag = |f| agg_st.get(f).as_exact().and_then(|s| s.as_bool().value()) == Some(true);
        agg_st
            .get(&kind.stat.aggregate_fn()?)
            .as_exact()
            .and_then(|s| scalar_as_u64(&s))
            .or_else(|| flagged_count(rows, flag(&kind.all), flag(&kind.none)))
    };
    Some(Zone {
        min_exact: matches!(min, Precision::Exact(_)),
        max_exact: matches!(max, Precision::Exact(_)),
        min: value(min),
        upper: value(max).map(InclusiveUpper),
        null_count: count(&NULLS, col_dtype.is_nullable()),
        nan_count: count(&NANS, col_dtype.is_float()),
        ..Zone::default()
    })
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
