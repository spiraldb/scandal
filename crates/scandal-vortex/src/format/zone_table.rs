//! A Vortex column's zone map as a zone table: the stats columns of its zone map, one row per
//! zone, kept canonical so per-zone questions are answered a whole column at a time.

use scandal::compile::ZoneStats;
#[cfg(any(feature = "probe", feature = "merge"))]
use scandal::plan::MetadataRequest;
use std::sync::{Arc, OnceLock};
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::Canonical;
use vortex_array::aggregate_fn::AggregateFnRef;
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::AggregateFnVTableExt as _;
use vortex_array::aggregate_fn::fns::bounded_max::{BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN};
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::fns::max::Max;
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::fns::min::Min;
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::expr::BoundExpression;
use vortex_array::match_each_float_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, Buffer};
use vortex_error::VortexResult;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use crate::stats::extract::{
    align_stat_dtype, canonical_bounded_col, canonical_field_col, canonical_stat_col,
};

/// One column's zone map, canonical and cut to the zones that cover the file's rows.
#[derive(Clone, Debug)]
pub(crate) struct VortexZoneTable {
    /// Rows in each zone; the last zone is cut to the file's end.
    rows: Buffer<u64>,
    /// Sanitized proof arrays are shared by every aligned view. The
    /// original counts remain available for exact aggregate answers.
    proofs: [OnceLock<Option<ArrayRef>>; 4],
    aggregates: Arc<[AggregateFnRef]>,
    /// The column's type in the file.
    dtype: DType,
    /// Stored `Min` / `Max`, possibly truncated.
    min: Option<ArrayRef>,
    max: Option<ArrayRef>,
    /// Byte-bounded `BoundedMin` / `BoundedMax` bounds, never exact.
    bounded_min: Option<ArrayRef>,
    bounded_max: Option<ArrayRef>,
    /// The zone's `min` / `max` is a true extreme: stored, non-null and not truncated.
    exact_min: BitBuffer,
    exact_max: BitBuffer,
    /// Null and `NaN` counts with their validity; zeros where the type admits none.
    null_count: Option<Counts>,
    nan_count: Option<Counts>,
    /// Rows inside the zone are proven sorted ascending, by the zone map or the whole file.
    #[cfg(any(feature = "probe", feature = "merge"))]
    sorted: BitBuffer,
    /// Rows inside the zone are proven strictly sorted ascending.
    #[cfg(any(feature = "probe", feature = "merge"))]
    strict_sorted: BitBuffer,
}

/// A count per zone, `valid` where known.
#[derive(Clone, Debug)]
struct Counts {
    values: Buffer<u64>,
    valid: BitBuffer,
}

impl Counts {
    fn zeros(zones: usize) -> Self {
        Self {
            values: Buffer::zeroed(zones),
            valid: BitBuffer::new_set(zones),
        }
    }

    fn read(column: Option<ArrayRef>, ctx: &mut ExecutionCtx) -> VortexResult<Option<Self>> {
        let Some(column) = column else {
            return Ok(None);
        };
        let column =
            align_stat_dtype(column, &DType::Primitive(PType::U64, Nullability::Nullable))?;
        let valid = validity_bits(&column, ctx)?;
        let values = column.execute::<PrimitiveArray>(ctx)?.into_buffer::<u64>();
        Ok(Some(Self { values, valid }))
    }

    fn known(&self, zone: usize) -> Option<u64> {
        self.valid.value(zone).then(|| self.values[zone])
    }
}

impl VortexZoneTable {
    /// The table of a column of type `dtype` and `file_rows` rows, zoned every `zone_len` rows,
    /// from the decoded physical zone-map columns.
    pub(crate) fn new(
        stats: &StructArray,
        zone_len: u64,
        file_rows: u64,
        dtype: DType,
        aggregates: Arc<[AggregateFnRef]>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let covering = usize::try_from(file_rows.div_ceil(zone_len)).unwrap_or(usize::MAX);
        let zones = stats.len().min(covering);
        let rows: Buffer<u64> = (0..zones)
            .map(|z| {
                let start = u64::try_from(z)
                    .unwrap_or(u64::MAX)
                    .saturating_mul(zone_len);
                zone_len.min(file_rows.saturating_sub(start))
            })
            .collect();
        let cut = |column: Option<ArrayRef>| -> VortexResult<Option<ArrayRef>> {
            column
                .map(|c| {
                    if c.len() == zones {
                        Ok(c)
                    } else {
                        c.slice(0..zones)
                    }
                })
                .transpose()
        };
        let min = cut(canonical_stat_col(stats, &aggregates, Stat::Min, ctx)?)?;
        let max = cut(canonical_stat_col(stats, &aggregates, Stat::Max, ctx)?)?;
        let bounded_min = cut(canonical_bounded_col(stats, &aggregates, Stat::Min, ctx)?)?;
        let bounded_max = match cut(canonical_bounded_col(stats, &aggregates, Stat::Max, ctx)?)? {
            Some(partial)
                if partial
                    .dtype()
                    .as_struct_fields_opt()
                    .is_some_and(|fields| {
                        fields.find(BOUNDED_MAX_UNKNOWN).is_some()
                            && fields.find(BOUNDED_MAX_BOUND).is_some()
                    }) =>
            {
                let unknown = partial.get_item(BOUNDED_MAX_UNKNOWN)?;
                let valid = validity_bits(&unknown, ctx)?;
                let unknown = unknown.execute::<BoolArray>(ctx)?.to_bit_buffer();
                let present = validity_bits(&partial, ctx)?;
                let known = BitBuffer::collect_bool(zones, |z| {
                    present.value(z) && valid.value(z) && !unknown.value(z)
                });
                Some(mask(partial.get_item(BOUNDED_MAX_BOUND)?, known)?)
            }
            _ => None,
        };
        let min_truncated = truncation(
            cut(canonical_field_col(stats, MIN_IS_TRUNCATED, ctx)?)?,
            zones,
            ctx,
        )?;
        let max_truncated = truncation(
            cut(canonical_field_col(stats, MAX_IS_TRUNCATED, ctx)?)?,
            zones,
            ctx,
        )?;
        let exact_min = present_and_not(min.as_ref(), &min_truncated, zones, ctx)?;
        let exact_max = present_and_not(max.as_ref(), &max_truncated, zones, ctx)?;
        let null_count = if dtype.is_nullable() {
            Counts::read(
                cut(canonical_stat_col(
                    stats,
                    &aggregates,
                    Stat::NullCount,
                    ctx,
                )?)?,
                ctx,
            )?
        } else {
            Some(Counts::zeros(zones))
        };
        let nan_count = if dtype.is_float() {
            Counts::read(
                cut(canonical_stat_col(stats, &aggregates, Stat::NaNCount, ctx)?)?,
                ctx,
            )?
        } else {
            Some(Counts::zeros(zones))
        };
        #[cfg(any(feature = "probe", feature = "merge"))]
        let (sorted, strict_sorted) = {
            let mut sorted = BitBuffer::new_unset(zones);
            let mut strict_sorted = BitBuffer::new_unset(zones);
            for strict in [false, true] {
                let name = IsSorted.bind(IsSortedOptions { strict }).to_string();
                let column = match canonical_field_col(stats, &name, ctx)? {
                    Some(column) => Some(column),
                    None if strict => canonical_field_col(stats, Stat::IsStrictSorted.name(), ctx)?,
                    None => canonical_field_col(stats, Stat::IsSorted.name(), ctx)?,
                };
                let proven = sorted_flags(cut(column)?, zones, ctx)?;
                if strict {
                    strict_sorted = &strict_sorted | &proven;
                }
                sorted = &sorted | &proven;
            }
            (sorted, strict_sorted)
        };
        Ok(Self {
            rows,
            proofs: Default::default(),
            aggregates,
            dtype,
            min,
            max,
            bounded_min,
            bounded_max,
            exact_min,
            exact_max,
            null_count,
            nan_count,
            #[cfg(any(feature = "probe", feature = "merge"))]
            sorted,
            #[cfg(any(feature = "probe", feature = "merge"))]
            strict_sorted,
        })
    }

    pub(crate) fn matches(
        &self,
        dtype: &DType,
        zone_len: u64,
        rows: u64,
        aggregates: &[AggregateFnRef],
    ) -> bool {
        self.aggregates.as_ref() == aggregates
            && &self.dtype == dtype
            && zone_len != 0
            && self.zones() as u64 == rows.div_ceil(zone_len)
            && self.rows.first().copied().unwrap_or(0) == zone_len.min(rows)
            && self.rows.last().copied().unwrap_or(0)
                == rows.saturating_sub(
                    (self.zones().saturating_sub(1) as u64).saturating_mul(zone_len),
                )
    }

    fn proof_index(agg: &AggregateFnRef) -> Option<usize> {
        // A skip-NaN extremum cannot prove a NaN-including aggregate.
        match Stat::from_aggregate_fn(agg)? {
            Stat::Min => Some(0),
            Stat::Max => Some(1),
            Stat::NullCount => Some(2),
            Stat::NaNCount => Some(3),
            _ => None,
        }
    }

    pub(crate) fn cached_proof(&self, agg: &AggregateFnRef) -> Option<&ArrayRef> {
        self.proofs[Self::proof_index(agg)?].get()?.as_ref()
    }

    /// Pruning uses directional bounds. Exact aggregate states stay in the
    /// original table, including the unknown flag on bounded maxima.
    pub(crate) fn proof_column(
        &self,
        agg: &AggregateFnRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(index) = Self::proof_index(agg) else {
            return Ok(None);
        };
        let slot = &self.proofs[index];
        if let Some(hit) = slot.get() {
            return Ok(hit.clone());
        }
        let column = match index {
            0 | 1 => self.bound(index == 1, ctx)?,
            2 => Some(self.counts(self.null_count.as_ref(), |_| true)),
            _ => Some(self.counts(self.nan_count.as_ref(), |_| true)),
        }
        .map(|col| {
            if col.dtype().is_nullable() {
                Ok(col)
            } else {
                col.cast(col.dtype().as_nullable())
            }
        })
        .transpose()?;
        Ok(slot.get_or_init(|| column).clone())
    }

    /// Materialize the full set of scalar facts only for whole-table consumers.
    pub(crate) fn stats(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        (0..self.zones())
            .map(|z| self.stat_at(z, ctx).map(Some))
            .collect()
    }

    pub(crate) fn stat_at(&self, z: usize, ctx: &mut ExecutionCtx) -> VortexResult<ZoneStats> {
        let min = self.min.as_ref().or(self.bounded_min.as_ref());
        let max = self.max.as_ref().or(self.bounded_max.as_ref());
        let count = |counts: Option<&Counts>| {
            counts
                .and_then(|c| c.known(z))
                .filter(|n| *n <= self.rows[z])
        };
        let min_sc = min.map(|c| c.execute_scalar(z, ctx)).transpose()?;
        let max_sc = max.map(|c| c.execute_scalar(z, ctx)).transpose()?;
        let exact = (self.exact_min.value(z) && self.exact_max.value(z))
            || (self.min.is_none()
                && self.max.is_none()
                && self.bounded_min.is_some()
                && self.bounded_max.is_some()
                && matches!((&min_sc, &max_sc), (Some(a), Some(b)) if !a.is_null() && !b.is_null() && a == b));
        Ok(ZoneStats::from_raw_bounds(
            min_sc,
            max_sc,
            count(self.null_count.as_ref()),
            count(self.nan_count.as_ref()),
            exact,
            &self.dtype,
        ))
    }

    /// Rows in each zone.
    #[cfg(any(feature = "probe", feature = "merge"))]
    pub(crate) fn rows(&self) -> &Buffer<u64> {
        &self.rows
    }

    fn zones(&self) -> usize {
        self.rows.len()
    }

    /// Answers `request` for every zone at once, typed as its return type made nullable; `None`
    /// when the request is not one the table answers column-wise.
    #[cfg(any(feature = "probe", feature = "merge"))]
    pub(crate) fn answer(
        &self,
        request: &MetadataRequest,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        // A request with no result over this input (such as `NanCount` over integers) proves
        // nothing: an all-null flag column, as `FileZones::answer` gives.
        let Some(return_dtype) = request.return_dtype() else {
            return Ok(Some(
                ConstantArray::new(
                    Scalar::null(DType::Bool(Nullability::Nullable)),
                    self.zones(),
                )
                .into_array(),
            ));
        };
        let return_dtype = return_dtype.as_nullable();
        // Only a plain column of the zoned column's own type reads its stats as is.
        if !request
            .input()
            .map(BoundExpression::dtype)
            .is_some_and(|dt| dt.eq_ignore_nullability(&self.dtype))
        {
            return Ok(None);
        }
        let column = if let MetadataRequest::Bound(opts) = request {
            self.bound(opts.upper, ctx)?
        } else if request.is::<NullCount>() {
            Some(self.counts(self.null_count.as_ref(), |_| true))
        } else if request.is::<NanCount>() {
            // Zone maps prove `NaN`-free zones; a positive count is not trusted as exact.
            Some(self.counts(self.nan_count.as_ref(), |count| count == 0))
        } else if let Some(opts) = request.as_opt::<IsSorted>() {
            Some(self.sorted(false, opts.strict))
        } else if let Some(opts) = request.as_opt::<Min>() {
            Some(self.extremum(false, opts.skip_nans, ctx)?)
        } else if let Some(opts) = request.as_opt::<Max>() {
            Some(self.extremum(true, opts.skip_nans, ctx)?)
        } else {
            None
        };
        column
            .map(|column| {
                let column = align_stat_dtype(column, &return_dtype)?;
                Ok(column.execute::<Canonical>(ctx)?.into_array())
            })
            .transpose()
    }

    /// A valid lower (`upper == false`) or upper bound per zone: the stored `Min` / `Max`, or the
    /// byte-bounded one where there is none, with float zeros widened. `None` when a column keeps
    /// both kinds, which the scalar path picks between zone by zone.
    fn bound(&self, upper: bool, ctx: &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
        let Some(lower) = self.raw_bound(false)? else {
            return Ok(None);
        };
        let lower = widen_float_zeros(lower, false, ctx)?;
        if !upper {
            return Ok(Some(lower));
        }
        let Some(bound) = self.raw_bound(true)? else {
            return Ok(None);
        };
        let bound = widen_float_zeros(bound, true, ctx)?;
        // BoundedMax explicitly marks unknown bounds. A known bound equal to the
        // lower bound is valid (e.g. a constant leading key). Legacy truncated
        // maxima lack this guarantee and may be unincremented prefixes.
        if self.bounded_max.is_some() {
            return Ok(Some(bound));
        }
        if matches!(self.dtype, DType::Utf8(_) | DType::Binary(_)) {
            let equal =
                lower.compare(bound.clone(), CompareOperator::Eq, CompareMode::TOTAL_ORDER)?;
            let equal_valid = validity_bits(&equal, ctx)?;
            let equal = equal.execute::<BoolArray>(ctx)?.to_bit_buffer();
            let keep = BitBuffer::collect_bool(self.zones(), |z| {
                (self.exact_min.value(z) && self.exact_max.value(z))
                    || !(equal_valid.value(z) && equal.value(z))
            });
            return Ok(Some(mask(bound, keep)?));
        }
        Ok(Some(bound))
    }

    /// The stored bound on one side: `Min` / `Max` else `BoundedMin` / `BoundedMax`, all-null when
    /// neither is kept, `None` when both are.
    fn raw_bound(&self, upper: bool) -> VortexResult<Option<ArrayRef>> {
        let (stored, bounded) = if upper {
            (&self.max, &self.bounded_max)
        } else {
            (&self.min, &self.bounded_min)
        };
        Ok(match (stored, bounded) {
            (Some(column), None) | (None, Some(column)) => Some(column.clone()),
            (None, None) => Some(
                ConstantArray::new(Scalar::null(self.dtype.as_nullable()), self.zones())
                    .into_array(),
            ),
            (Some(_), Some(_)) => None,
        })
    }

    /// The exact `Min` / `Max` per zone, null unless both stored extremes are exact, the zone's
    /// `NaN`s are ruled out where they would count, and a float extreme is not a zero (whose sign
    /// the stats can't tell).
    #[cfg(any(feature = "probe", feature = "merge"))]
    fn extremum(
        &self,
        is_max: bool,
        skip_nans: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let stored = if is_max { &self.max } else { &self.min };
        let Some(stored) = stored.clone() else {
            return Ok(
                ConstantArray::new(Scalar::null(self.dtype.as_nullable()), self.zones())
                    .into_array(),
            );
        };
        let is_float = self.dtype.is_float();
        let zero = if is_float {
            float_zeros(&stored, ctx)?
        } else {
            BitBuffer::new_unset(self.zones())
        };
        let keep = BitBuffer::collect_bool(self.zones(), |z| {
            let all_null = self.null_count.as_ref().and_then(|c| c.known(z)) == Some(self.rows[z]);
            let nan_free = !is_float
                || skip_nans
                || self.nan_count.as_ref().and_then(|c| c.known(z)) == Some(0);
            self.exact_min.value(z)
                && self.exact_max.value(z)
                && !all_null
                && nan_free
                && !zero.value(z)
        });
        mask(stored, keep)
    }

    /// `true` per zone proven sorted in the asked order, null elsewhere. Zone maps prove only
    /// ascending order (non-strict or strict), and an order says nothing about where nulls sit
    /// while `IsSorted` places them first and `IsSortedDescending` last: a zone qualifies only
    /// when none or all of its rows are null.
    #[cfg(any(feature = "probe", feature = "merge"))]
    fn sorted(&self, descending: bool, strict: bool) -> ArrayRef {
        let zones = self.zones();
        if descending {
            return ConstantArray::new(Scalar::null(DType::Bool(Nullability::Nullable)), zones)
                .into_array();
        }
        let proven = if strict {
            &self.strict_sorted
        } else {
            &self.sorted
        };
        let null_count = self.null_count.as_ref();
        let keep = BitBuffer::collect_bool(zones, |z| {
            proven.value(z)
                && null_count.and_then(|c| c.known(z)).is_some_and(|nulls| {
                    nulls == 0 || (nulls == self.rows[z] && (!strict || self.rows[z] <= 1))
                })
        });
        BoolArray::new(
            BitBuffer::new_set(zones),
            Validity::from_bit_buffer(keep, Nullability::Nullable),
        )
        .into_array()
    }

    /// The `counts` that `admit` and that fit their zone, null elsewhere.
    fn counts(&self, counts: Option<&Counts>, admit: impl Fn(u64) -> bool) -> ArrayRef {
        let zones = self.zones();
        let Some(counts) = counts else {
            return ConstantArray::new(
                Scalar::null(DType::Primitive(PType::U64, Nullability::Nullable)),
                zones,
            )
            .into_array();
        };
        let valid = BitBuffer::collect_bool(zones, |z| {
            counts
                .known(z)
                .is_some_and(|count| count <= self.rows[z] && admit(count))
        });
        PrimitiveArray::new(
            counts.values.clone(),
            Validity::from_bit_buffer(valid, Nullability::Nullable),
        )
        .into_array()
    }
}

/// `column` with every zone outside `keep` nulled.
fn mask(column: ArrayRef, keep: BitBuffer) -> VortexResult<ArrayRef> {
    if keep.true_count() == keep.len() {
        return Ok(column);
    }
    column.mask(BoolArray::new(keep, Validity::NonNullable).into_array())
}

/// Each row of `column` is non-null.
fn validity_bits(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<BitBuffer> {
    let mask = column.validity()?.execute_mask(column.len(), ctx)?;
    Ok(BitBuffer::collect_bool(column.len(), |i| mask.value(i)))
}

// Missing legacy flags mean untruncated. Null flags carry no proof.
fn truncation(
    column: Option<ArrayRef>,
    zones: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<BitBuffer> {
    let Some(column) = column else {
        return Ok(BitBuffer::new_unset(zones));
    };
    let valid = validity_bits(&column, ctx)?;
    let bits = column.execute::<BoolArray>(ctx)?.to_bit_buffer();
    Ok(BitBuffer::collect_bool(zones, |z| {
        !valid.value(z) || bits.value(z)
    }))
}

/// Each row of bool `column` is true; all false when there is no column.
#[cfg(any(feature = "probe", feature = "merge"))]
fn flags(
    column: Option<ArrayRef>,
    zones: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<BitBuffer> {
    let Some(column) = column else {
        return Ok(BitBuffer::new_unset(zones));
    };
    let valid = validity_bits(&column, ctx)?;
    let bits = column.execute::<BoolArray>(ctx)?.to_bit_buffer();
    Ok(&bits & &valid)
}

/// Each zone an `is_sorted` statistic proves sorted. Zone maps store the aggregate's partial, a
/// struct whose `is_sorted` field holds the answer; a plain bool is read as is, and any other
/// type proves nothing.
#[cfg(any(feature = "probe", feature = "merge"))]
fn sorted_flags(
    column: Option<ArrayRef>,
    zones: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<BitBuffer> {
    let Some(column) = column else {
        return Ok(BitBuffer::new_unset(zones));
    };
    match column.dtype() {
        DType::Bool(_) => flags(Some(column), zones, ctx),
        DType::Struct(fields, _) if fields.find("is_sorted").is_some() => {
            let present = validity_bits(&column, ctx)?;
            let field = column
                .get_item("is_sorted")?
                .execute::<Canonical>(ctx)?
                .into_array();
            if !matches!(field.dtype(), DType::Bool(_)) {
                return Ok(BitBuffer::new_unset(zones));
            }
            Ok(&flags(Some(field), zones, ctx)? & &present)
        }
        _ => Ok(BitBuffer::new_unset(zones)),
    }
}

/// Each zone of `column` is non-null and not flagged in `truncated`.
fn present_and_not(
    column: Option<&ArrayRef>,
    truncated: &BitBuffer,
    zones: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<BitBuffer> {
    let Some(column) = column else {
        return Ok(BitBuffer::new_unset(zones));
    };
    let valid = validity_bits(column, ctx)?;
    Ok(BitBuffer::collect_bool(zones, |z| {
        valid.value(z) && !truncated.value(z)
    }))
}

/// Float bounds with signed zeros widened: a lower bound's `±0.0` reads `-0.0`, an upper bound's
/// `+0.0`, since either zero may stand for both. Other types pass through.
fn widen_float_zeros(
    column: ArrayRef,
    upper: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let DType::Primitive(ptype, _) = column.dtype() else {
        return Ok(column);
    };
    if !ptype.is_float() {
        return Ok(column);
    }
    let ptype = *ptype;
    let validity = column.validity()?;
    let values = column.execute::<PrimitiveArray>(ctx)?;
    match_each_float_ptype!(ptype, |T| {
        let zero = T::default();
        let widened = if upper { zero } else { -zero };
        let buffer: Buffer<T> = values
            .as_slice::<T>()
            .iter()
            .map(|&v| if v == zero { widened } else { v })
            .collect();
        let known = BitBuffer::collect_bool(buffer.len(), |i| !buffer[i].is_nan());
        mask(PrimitiveArray::new(buffer, validity).into_array(), known)
    })
}

/// Each row of float `column` is `±0.0`.
#[cfg(any(feature = "probe", feature = "merge"))]
fn float_zeros(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<BitBuffer> {
    let values = column.clone().execute::<PrimitiveArray>(ctx)?;
    Ok(match_each_float_ptype!(values.ptype(), |T| {
        let zero = T::default();
        let slice = values.as_slice::<T>();
        BitBuffer::collect_bool(slice.len(), |i| slice[i] == zero || slice[i].is_nan())
    }))
}
