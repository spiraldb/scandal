//! Per-zone statistics decoded from a column's `ZonedLayout` stats table.

use scandal::compile::ZoneStats;
use scandal::format::{FileZone, FileZones};
use vortex_array::aggregate_fn::AggregateFnVTableExt as _;
use vortex_array::aggregate_fn::fns::bounded_max::BOUNDED_MAX_BOUND;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

/// Decodes every zone's entry from a column's canonical stats table `stats`.
pub(super) fn decode_zones(
    stats: &StructArray,
    zone_len: u64,
    rows: u64,
    file_sorted: bool,
    column_dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<FileZones> {
    let nzones = stats.len();
    if zone_len == 0 || rows.div_ceil(zone_len) != nzones as u64 {
        vortex_error::vortex_bail!("zone table does not cover its field");
    }
    let min_c = canonical_stat(stats, Stat::Min, ctx)?;
    let max_c = canonical_stat(stats, Stat::Max, ctx)?;
    let nc_c = canonical_stat(stats, Stat::NullCount, ctx)?;
    let nan_c = canonical_stat(stats, Stat::NaNCount, ctx)?;
    let is_sorted = |strict| IsSorted.bind(IsSortedOptions { strict }).to_string();
    let sorted_c = match canonical_field(stats, &is_sorted(false), ctx)? {
        Some(c) => Some(c),
        None => canonical_field(stats, Stat::IsSorted.name(), ctx)?,
    };
    let strict_c = match canonical_field(stats, &is_sorted(true), ctx)? {
        Some(c) => Some(c),
        None => canonical_field(stats, Stat::IsStrictSorted.name(), ctx)?,
    };
    let min_trunc_c = canonical_field(stats, vortex_layout::layouts::zoned::MIN_IS_TRUNCATED, ctx)?;
    let max_trunc_c = canonical_field(stats, vortex_layout::layouts::zoned::MAX_IS_TRUNCATED, ctx)?;
    // Strings and binaries carry byte-bounded `BoundedMin` / `BoundedMax` columns instead of
    // `Min` / `Max`: valid bounds, never exact.
    let bounded_min_c = canonical_prefixed(stats, "vortex.bounded_min", ctx)?;
    let bounded_max_c = canonical_prefixed(stats, "vortex.bounded_max", ctx)?
        .map(|c| c.get_item(BOUNDED_MAX_BOUND))
        .transpose()?;
    let is_float = column_dtype.is_float();
    let is_nullable = column_dtype.is_nullable();
    let mut at = |col: &Option<ArrayRef>, z: usize| -> Option<Scalar> {
        col.as_ref().and_then(|c| c.execute_scalar(z, ctx).ok())
    };
    let value = |s: Option<Scalar>| s.filter(|s| !s.is_null() && !s.dtype().is_struct());

    let mut out = Vec::with_capacity(nzones);
    for z in 0..nzones {
        let truncated =
            |s: Option<Scalar>| s.and_then(|s| s.as_bool_opt()?.value()).unwrap_or(false);
        let min_trunc = truncated(at(&min_trunc_c, z));
        let max_trunc = truncated(at(&max_trunc_c, z));
        // A truncated min or max is still a bound, just not the extremum.
        let min_bound = value(at(&min_c, z));
        let max_bound = value(at(&max_c, z));
        let lo = min_bound.clone().filter(|_| !min_trunc);
        let hi = max_bound.clone().filter(|_| !max_trunc);
        let (min_bound, bounded_lo) = match min_bound {
            Some(b) => (Some(b), false),
            None => (value(at(&bounded_min_c, z)), true),
        };
        let (max_bound, bounded_hi) = match max_bound {
            Some(b) => (Some(b), false),
            None => (value(at(&bounded_max_c, z)), true),
        };
        let null_count = if is_nullable {
            at(&nc_c, z).and_then(|s| scalar_to_u64(&s))
        } else {
            Some(0)
        };
        let has_nan = is_float && at(&nan_c, z).and_then(|s| scalar_to_u64(&s)) != Some(0);
        let is_sorted = proven_sorted(at(&sorted_c, z)) || proven_sorted(at(&strict_c, z));
        let min_widened = min_bound.as_ref().map(ZoneStats::widen_min_zero);
        let max_widened = max_bound.as_ref().map(ZoneStats::widen_max_zero);
        let start = (z as u64) * zone_len;
        out.push(FileZone {
            row_count: zone_len.min(rows - start),
            stats: ZoneStats {
                min: min_widened,
                max: max_widened,
                null_count,
                nan_count: (!has_nan).then_some(0),
                is_exact: !bounded_lo && !bounded_hi && lo.is_some() && hi.is_some(),
            },
            sorted_descending: (file_sorted || is_sorted).then_some(false),
        });
    }
    Ok(FileZones {
        zones: out,
        fine: false,
    })
}

/// Whether an `is_sorted` statistic proves its rows sorted. Zone maps store the aggregate's
/// partial, a struct whose `is_sorted` field holds the answer; a plain bool is read as is.
pub(super) fn proven_sorted(entry: Option<Scalar>) -> bool {
    entry
        .and_then(|s| match s.as_struct_opt() {
            Some(partial) => partial.field("is_sorted"),
            None => Some(s),
        })
        .and_then(|s| s.as_bool_opt()?.value())
        .unwrap_or(false)
}

pub(super) fn canonical_stat(
    stats: &StructArray,
    stat: Stat,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let field = stat
        .aggregate_fn()
        .and_then(|f| stats.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| stats.unmasked_field_by_name_opt(stat.name()));
    field
        .map(|c| {
            c.clone()
                .execute::<Canonical>(ctx)
                .map(IntoArray::into_array)
        })
        .transpose()
}

/// The canonical column of the first stats field whose name starts with `prefix`, for aggregates
/// whose name carries their options.
pub(super) fn canonical_prefixed(
    stats: &StructArray,
    prefix: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let name = stats
        .struct_fields()
        .names()
        .iter()
        .find(|name| name.as_ref().starts_with(prefix))
        .cloned();
    match name {
        Some(name) => canonical_field(stats, name.as_ref(), ctx),
        None => Ok(None),
    }
}

pub(super) fn canonical_field(
    stats: &StructArray,
    name: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    stats
        .unmasked_field_by_name_opt(name)
        .map(|c| {
            c.clone()
                .execute::<Canonical>(ctx)
                .map(IntoArray::into_array)
        })
        .transpose()
}

pub(super) fn scalar_to_u64(s: &Scalar) -> Option<u64> {
    match s.as_primitive_opt()?.pvalue()? {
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
