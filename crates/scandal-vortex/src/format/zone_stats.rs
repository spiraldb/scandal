//! Per-zone statistics decoded from a column's `ZonedLayout` stats table, and the evidence source
//! that serves them for one window of a file.

use std::cmp::Ordering;
use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::plan::{
    AggRequest, AggregateFnRef, EvidenceSource, Field, FieldId, FieldMaskOps, IoCx, ZoneBounds,
    ZoneMask,
};
use vortex_array::aggregate_fn::AggregateFnVTableExt as _;
use vortex_array::aggregate_fn::fns::bounded_max::BOUNDED_MAX_BOUND;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, PValue, Scalar};
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

/// One zone's statistics for one column.
#[derive(Clone, Debug)]
pub struct VortexZoneStatEntry {
    /// Non-truncated zone minimum (`None` if truncated or all-null).
    pub min: Option<Scalar>,
    /// Non-truncated zone maximum (`None` if truncated or all-null).
    pub max: Option<Scalar>,
    /// Exact zone sum (`None` if absent or null).
    pub sum: Option<Scalar>,
    /// Exact zone null count (`None` if absent).
    pub null_count: Option<u64>,
    /// The zone may contain `NaN` values (`nan_count != Some(0)` on floats).
    pub has_nan: bool,
    /// The zone's bounds, including truncated and byte-bounded ones, with signed zeros widened
    /// and exactness tracked.
    pub zone_stats: ZoneStats,
    /// Rows inside the zone are proven sorted ascending.
    pub is_sorted: bool,
}

/// Decoded zone statistics per column: `(zone_len, entries)`, or `None` when the column has no
/// usable zone map. Memoized across queries on a cached file.
pub type CachedVortexZoneBounds = FxHashMap<FieldId, Option<(u64, Arc<[VortexZoneStatEntry]>)>>;

impl VortexZoneStatEntry {
    /// A zone nothing is known about.
    #[must_use]
    pub const fn unknown() -> Self {
        Self {
            min: None,
            max: None,
            sum: None,
            null_count: None,
            has_nan: true,
            zone_stats: ZoneStats {
                min: None,
                max: None,
                null_count: None,
                nan_count: None,
                is_exact: false,
            },
            is_sorted: false,
        }
    }

    /// A strict slice retains pruning bounds but cannot reuse a stored whole-zone sum.
    pub(super) fn project_to_subrange(&self, rows: u64, parent_rows: u64) -> Self {
        if rows == parent_rows {
            return self.clone();
        }
        let zone_stats = self.zone_stats.project_to_subrange(rows, parent_rows);
        Self {
            min: self.min.clone(),
            max: self.max.clone(),
            sum: None,
            null_count: zone_stats.null_count,
            has_nan: self.has_nan,
            zone_stats,
            is_sorted: self.is_sorted,
        }
    }

    /// The statistics of the union of `zones`, or `None` when `zones` is empty.
    ///
    /// A bound survives only when every zone has one of a comparable kind; sums do not survive.
    #[must_use]
    pub fn union(zones: &[Self]) -> Option<Self> {
        match zones {
            [] => return None,
            [only] => return Some(only.clone()),
            _ => {}
        }
        let mut any_nan = false;
        let mut null_count = Some(0_u64);
        let mut all_exact = true;
        for zone in zones {
            all_exact &= zone.zone_stats.is_exact;
            any_nan |= zone.has_nan;
            null_count = null_count
                .zip(zone.null_count)
                .map(|(a, b)| a.saturating_add(b));
        }
        let min = union_bound(zones.iter().map(|z| z.min.as_ref()), Ordering::Less);
        let max = union_bound(zones.iter().map(|z| z.max.as_ref()), Ordering::Greater);
        let min_widened = min.as_ref().map(ZoneStats::widen_min_zero);
        let max_widened = max.as_ref().map(ZoneStats::widen_max_zero);
        let float_zero_widened = min_widened != min || max_widened != max;
        let zone_stats = ZoneStats {
            min: min_widened,
            max: max_widened,
            null_count,
            nan_count: (!any_nan).then_some(0),
            is_exact: all_exact && !float_zero_widened && min.is_some() && max.is_some(),
        };
        Some(Self {
            min,
            max,
            sum: None,
            null_count,
            has_nan: any_nan,
            zone_stats,
            is_sorted: false,
        })
    }

    /// Decodes every zone's entry from a column's canonical stats table `stats`.
    pub(crate) fn decode_all(
        stats: &StructArray,
        nzones: usize,
        column_dtype: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Self>> {
        let min_c = canonical_stat(stats, Stat::Min, ctx)?;
        let max_c = canonical_stat(stats, Stat::Max, ctx)?;
        let sum_c = canonical_stat(stats, Stat::Sum, ctx)?;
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
        let min_trunc_c =
            canonical_field(stats, vortex_layout::layouts::zoned::MIN_IS_TRUNCATED, ctx)?;
        let max_trunc_c =
            canonical_field(stats, vortex_layout::layouts::zoned::MAX_IS_TRUNCATED, ctx)?;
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
            let sum = value(at(&sum_c, z));
            let null_count = if is_nullable {
                at(&nc_c, z).and_then(|s| scalar_to_u64(&s))
            } else {
                Some(0)
            };
            let has_nan = is_float && at(&nan_c, z).and_then(|s| scalar_to_u64(&s)) != Some(0);
            let is_sorted = proven_sorted(at(&sorted_c, z)) || proven_sorted(at(&strict_c, z));
            let min_widened = min_bound.as_ref().map(ZoneStats::widen_min_zero);
            let max_widened = max_bound.as_ref().map(ZoneStats::widen_max_zero);
            let float_zero_widened =
                is_float && (min_widened != min_bound || max_widened != max_bound);
            let zone_stats = ZoneStats {
                min: min_widened,
                max: max_widened,
                null_count,
                nan_count: (!has_nan).then_some(0),
                is_exact: !min_trunc
                    && !max_trunc
                    && !bounded_lo
                    && !bounded_hi
                    && !float_zero_widened
                    && lo.is_some()
                    && hi.is_some(),
            };
            out.push(Self {
                min: lo,
                max: hi,
                sum,
                null_count,
                has_nan,
                zone_stats,
                is_sorted,
            });
        }
        Ok(out)
    }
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

/// The extreme of `bounds` in the `keep` direction, or `None` when any bound is missing or of a
/// kind that does not compare.
fn union_bound<'a>(
    bounds: impl Iterator<Item = Option<&'a Scalar>>,
    keep: Ordering,
) -> Option<Scalar> {
    let mut acc: Option<(&Scalar, BoundKey)> = None;
    for bound in bounds {
        let (scalar, key) = bound.and_then(|s| BoundKey::of(s).map(|k| (s, k)))?;
        let replace = match &acc {
            None => true,
            Some((_, cur)) => key.partial_cmp(cur)? == keep,
        };
        if replace {
            acc = Some((scalar, key));
        }
    }
    acc.map(|(s, _)| s.clone())
}

/// A zone bound reduced to a comparable key by its physical type, so every zone of one column
/// yields keys of one kind. Kinds that do not reduce (booleans, structs, `NaN`) have no key, and
/// keys of different kinds do not compare.
#[derive(Clone, Debug, PartialEq)]
enum BoundKey {
    I64(i64),
    I128(i128),
    U64(u64),
    F64(f64),
    Utf8(Arc<str>),
    Bytes(Arc<[u8]>),
}

impl PartialOrd for BoundKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => a.partial_cmp(b),
            (Self::I128(a), Self::I128(b)) => a.partial_cmp(b),
            (Self::U64(a), Self::U64(b)) => a.partial_cmp(b),
            (Self::F64(a), Self::F64(b)) => a.partial_cmp(b),
            (Self::Utf8(a), Self::Utf8(b)) => a.partial_cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.partial_cmp(b),
            _ => None,
        }
    }
}

impl BoundKey {
    fn of(s: &Scalar) -> Option<Self> {
        if let Some(ext) = s.as_extension_opt() {
            return Self::of(&ext.to_storage_scalar());
        }
        if let Some(p) = s.as_primitive_opt() {
            return match p.pvalue()? {
                PValue::I8(v) => Some(Self::I64(i64::from(v))),
                PValue::I16(v) => Some(Self::I64(i64::from(v))),
                PValue::I32(v) => Some(Self::I64(i64::from(v))),
                PValue::I64(v) => Some(Self::I64(v)),
                PValue::U8(v) => Some(Self::U64(u64::from(v))),
                PValue::U16(v) => Some(Self::U64(u64::from(v))),
                PValue::U32(v) => Some(Self::U64(u64::from(v))),
                PValue::U64(v) => Some(Self::U64(v)),
                PValue::F16(v) => Some(f64::from(v)).filter(|v| !v.is_nan()).map(Self::F64),
                PValue::F32(v) => Some(f64::from(v)).filter(|v| !v.is_nan()).map(Self::F64),
                PValue::F64(v) => (!v.is_nan()).then_some(Self::F64(v)),
            };
        }
        if let Some(d) = s.as_decimal_opt() {
            let v = match d.decimal_value()? {
                DecimalValue::I8(x) => i128::from(x),
                DecimalValue::I16(x) => i128::from(x),
                DecimalValue::I32(x) => i128::from(x),
                DecimalValue::I64(x) => i128::from(x),
                DecimalValue::I128(x) => x,
                DecimalValue::I256(_) => return None,
            };
            return Some(Self::I128(v));
        }
        if let Some(u) = s.as_utf8_opt() {
            return u.value().map(|v| Self::Utf8(Arc::from(v.as_str())));
        }
        if let Some(b) = s.as_binary_opt() {
            return b.value().map(|v| Self::Bytes(Arc::from(v.as_slice())));
        }
        None
    }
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

/// Zone statistics for one window of a file: zone `z` of the window is zone `zone_offset + z` of
/// each column's entries.
#[derive(Clone, Debug)]
pub(crate) struct VortexWindowZoneStats {
    pub(crate) bounds: ZoneBounds,
    pub(crate) zone_offset: usize,
    pub(crate) struct_dtype: DType,
    pub(crate) cols: Arc<FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>>,
}

impl VortexWindowZoneStats {
    fn entry(&self, col: FieldId, zone: usize) -> Option<&VortexZoneStatEntry> {
        self.cols.get(&col)?.get(self.zone_offset + zone)
    }
}

impl EvidenceSource for VortexWindowZoneStats {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let col_idx = FieldMaskOps::pure_field_path(input).and_then(|fp| match fp.parts() {
            [Field::Name(name)] => self
                .struct_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name)),
            [] if !self.struct_dtype.is_struct() => Some(0),
            _ => None,
        });
        let Some(col) = col_idx.map(FieldId).filter(|c| self.cols.contains_key(c)) else {
            return Box::pin(async { Ok(None) });
        };
        let zones: Vec<Option<ZoneStats>> = (0..self.bounds.len())
            .map(|z| self.entry(col, z).map(|e| e.zone_stats.clone()))
            .collect();
        let res = ZoneStats::bind_stat_array(&zones, &self.bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let col = req.top_field_id();
        let col_dt = req.input.as_ref().map(BoundExpression::dtype);
        let out = (0..self.bounds.len())
            .map(|z| {
                if !live_zones.live.get(z).copied().unwrap_or(false) {
                    return None;
                }
                let zone_rows = self
                    .bounds
                    .range(z)
                    .map_or(0, |r| r.end.saturating_sub(r.start));
                if req.is_row_count() {
                    return req.try_satisfy_from_zone_stats(None, zone_rows, None);
                }
                let e = self.entry(col?, z)?;
                let from_stats =
                    || req.try_satisfy_from_zone_stats(Some(&e.zone_stats), zone_rows, col_dt);
                match &e.sum {
                    Some(s) if !e.has_nan && e.null_count != Some(zone_rows) => {
                        if req.func.is::<Sum>() {
                            Some(s.clone())
                        } else if req.func.is::<SumV2>()
                            && (e.null_count.is_some_and(|nc| nc < zone_rows) || e.min.is_some())
                        {
                            SumV2::partial_from_sum(s.clone(), false).ok()
                        } else {
                            from_stats()
                        }
                    }
                    _ => from_stats(),
                }
            })
            .collect();
        Box::pin(async move { Ok(out) })
    }
}
