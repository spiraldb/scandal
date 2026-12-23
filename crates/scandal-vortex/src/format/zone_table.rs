//! A Vortex column's zone map as a zone table: the stats columns of its zone map, one row per
//! zone, kept canonical so per-zone questions are answered a whole column at a time.

use scandal::compile::ZoneStats;
#[cfg(any(feature = "probe", feature = "merge"))]
use scandal::plan::MetadataRequest;
use std::sync::{Arc, OnceLock};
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
use vortex_array::arrays::{
    BoolArray, ConstantArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, NativePType, Nullability, PType};
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::expr::BoundExpression;
use vortex_array::match_each_float_ptype;
use vortex_array::match_each_native_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, Buffer};
use vortex_error::VortexResult;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use crate::stats::extract::{
    align_stat_dtype, canonical_bounded_col, canonical_field_col, canonical_stat_col,
};

/// One column's zone map, canonicalized lazily per requested stat and cut to the zones that cover
/// the file's rows.
#[derive(Clone, Debug)]
pub(crate) struct VortexZoneTable {
    /// Decoded physical zone-map struct; individual stat columns are canonicalized on first use.
    raw: StructArray,
    /// Rows in each zone; the last zone is cut to the file's end.
    rows: Buffer<u64>,
    /// Sanitized proof arrays are shared by every aligned view. The
    /// original counts remain available for exact aggregate answers.
    proofs: [OnceLock<Option<ArrayRef>>; 4],
    aggregates: Arc<[AggregateFnRef]>,
    /// The column's type in the file.
    dtype: DType,
    /// Stored `Min` / `Max`, possibly truncated (lazily canonicalized).
    min: OnceLock<Option<ArrayRef>>,
    max: OnceLock<Option<ArrayRef>>,
    /// Byte-bounded `BoundedMin` / `BoundedMax` bounds, never exact (lazily canonicalized).
    bounded_min: OnceLock<Option<ArrayRef>>,
    bounded_max: OnceLock<Option<ArrayRef>>,
    /// The zone's `min` / `max` is a true extreme: stored, non-null and not truncated.
    exact_min: OnceLock<BitBuffer>,
    exact_max: OnceLock<BitBuffer>,
    /// Null and `NaN` counts with their validity; zeros where the type admits none.
    null_count: OnceLock<Option<Counts>>,
    nan_count: OnceLock<Option<Counts>>,
    /// Rows inside the zone are proven sorted (and strictly sorted) ascending, by the zone map.
    #[cfg(any(feature = "probe", feature = "merge"))]
    sorted: OnceLock<(BitBuffer, BitBuffer)>,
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
    /// from the decoded physical zone-map columns. Individual stat columns are canonicalized
    /// lazily on first demand.
    pub(crate) fn new(
        stats: &StructArray,
        zone_len: u64,
        file_rows: u64,
        dtype: DType,
        aggregates: Arc<[AggregateFnRef]>,
    ) -> Self {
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
        Self {
            raw: stats.clone(),
            rows,
            proofs: Default::default(),
            aggregates,
            dtype,
            min: OnceLock::new(),
            max: OnceLock::new(),
            bounded_min: OnceLock::new(),
            bounded_max: OnceLock::new(),
            exact_min: OnceLock::new(),
            exact_max: OnceLock::new(),
            null_count: OnceLock::new(),
            nan_count: OnceLock::new(),
            #[cfg(any(feature = "probe", feature = "merge"))]
            sorted: OnceLock::new(),
        }
    }

    fn cut(&self, column: Option<ArrayRef>) -> VortexResult<Option<ArrayRef>> {
        let zones = self.zones();
        column
            .map(|c| {
                if c.len() == zones {
                    Ok(c)
                } else {
                    c.slice(0..zones)
                }
            })
            .transpose()
    }

    fn min_col(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<&ArrayRef>> {
        if let Some(hit) = self.min.get() {
            return Ok(hit.as_ref());
        }
        let col = self.cut(canonical_stat_col(
            &self.raw,
            &self.aggregates,
            Stat::Min,
            ctx,
        )?)?;
        Ok(self.min.get_or_init(|| col).as_ref())
    }

    fn max_col(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<&ArrayRef>> {
        if let Some(hit) = self.max.get() {
            return Ok(hit.as_ref());
        }
        let col = self.cut(canonical_stat_col(
            &self.raw,
            &self.aggregates,
            Stat::Max,
            ctx,
        )?)?;
        Ok(self.max.get_or_init(|| col).as_ref())
    }

    fn bounded_min_col(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<&ArrayRef>> {
        if let Some(hit) = self.bounded_min.get() {
            return Ok(hit.as_ref());
        }
        let col = self.cut(canonical_bounded_col(
            &self.raw,
            &self.aggregates,
            Stat::Min,
            ctx,
        )?)?;
        Ok(self.bounded_min.get_or_init(|| col).as_ref())
    }

    fn bounded_max_col(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<&ArrayRef>> {
        if let Some(hit) = self.bounded_max.get() {
            return Ok(hit.as_ref());
        }
        let zones = self.zones();
        let col = match self.cut(canonical_bounded_col(
            &self.raw,
            &self.aggregates,
            Stat::Max,
            ctx,
        )?)? {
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
        Ok(self.bounded_max.get_or_init(|| col).as_ref())
    }

    fn exact_min_bits(&self, ctx: &mut ExecutionCtx) -> VortexResult<&BitBuffer> {
        if let Some(hit) = self.exact_min.get() {
            return Ok(hit);
        }
        let zones = self.zones();
        let min = self.min_col(ctx)?;
        let truncated = truncation(
            self.cut(canonical_field_col(&self.raw, MIN_IS_TRUNCATED, ctx)?)?,
            zones,
            ctx,
        )?;
        let bits = present_and_not(min, &truncated, zones, ctx)?;
        Ok(self.exact_min.get_or_init(|| bits))
    }

    fn exact_max_bits(&self, ctx: &mut ExecutionCtx) -> VortexResult<&BitBuffer> {
        if let Some(hit) = self.exact_max.get() {
            return Ok(hit);
        }
        let zones = self.zones();
        let max = self.max_col(ctx)?;
        let truncated = truncation(
            self.cut(canonical_field_col(&self.raw, MAX_IS_TRUNCATED, ctx)?)?,
            zones,
            ctx,
        )?;
        let bits = present_and_not(max, &truncated, zones, ctx)?;
        Ok(self.exact_max.get_or_init(|| bits))
    }

    fn null_counts(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<&Counts>> {
        if let Some(hit) = self.null_count.get() {
            return Ok(hit.as_ref());
        }
        let counts = if self.dtype.is_nullable() {
            Counts::read(
                self.cut(canonical_stat_col(
                    &self.raw,
                    &self.aggregates,
                    Stat::NullCount,
                    ctx,
                )?)?,
                ctx,
            )?
        } else {
            Some(Counts::zeros(self.zones()))
        };
        Ok(self.null_count.get_or_init(|| counts).as_ref())
    }

    fn nan_counts(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<&Counts>> {
        if let Some(hit) = self.nan_count.get() {
            return Ok(hit.as_ref());
        }
        let counts = if self.dtype.is_float() {
            Counts::read(
                self.cut(canonical_stat_col(
                    &self.raw,
                    &self.aggregates,
                    Stat::NaNCount,
                    ctx,
                )?)?,
                ctx,
            )?
        } else {
            Some(Counts::zeros(self.zones()))
        };
        Ok(self.nan_count.get_or_init(|| counts).as_ref())
    }

    #[cfg(any(feature = "probe", feature = "merge"))]
    fn sorted_bits(&self, ctx: &mut ExecutionCtx) -> VortexResult<&(BitBuffer, BitBuffer)> {
        if let Some(hit) = self.sorted.get() {
            return Ok(hit);
        }
        let zones = self.zones();
        let mut sorted = BitBuffer::new_unset(zones);
        let mut strict_sorted = BitBuffer::new_unset(zones);
        for strict in [false, true] {
            let name = IsSorted.bind(IsSortedOptions { strict }).to_string();
            let column = match canonical_field_col(&self.raw, &name, ctx)? {
                Some(column) => Some(column),
                None if strict => canonical_field_col(&self.raw, Stat::IsStrictSorted.name(), ctx)?,
                None => canonical_field_col(&self.raw, Stat::IsSorted.name(), ctx)?,
            };
            let proven = sorted_flags(self.cut(column)?, zones, ctx)?;
            if strict {
                strict_sorted = &strict_sorted | &proven;
            }
            sorted = &sorted | &proven;
        }
        Ok(self.sorted.get_or_init(|| (sorted, strict_sorted)))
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
            2 => Some(self.counts(self.null_counts(ctx)?, |_| true)),
            _ => Some(self.counts(self.nan_counts(ctx)?, |_| true)),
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

    /// Columnar ranking-bound array for `upper` (`false` = `Min`, `true` = `Max`), cached in
    /// `self.proofs` without materializing per-zone `ZoneStats`.
    pub(crate) fn ranking_bound_column(
        &self,
        upper: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let index = usize::from(upper);
        let slot = &self.proofs[index];
        if let Some(hit) = slot.get() {
            return Ok(hit.clone());
        }
        let column = self
            .bound(upper, ctx)?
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

    /// Returns `true` when at least half of `zones` have a known bound strictly worse than the
    /// leading (best) bound across `zones`, evaluated directly on the columnar bound array with
    /// zero per-zone heap `Scalar` allocations for primitive and UTF-8/Binary columns.
    pub(crate) fn has_distinct_ranking_bounds(
        &self,
        upper: bool,
        zones: &[usize],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let total = zones.len();
        if total < 2 {
            return Ok(false);
        }
        let Some(column) = self.ranking_bound_column(upper, ctx)? else {
            // Column has both stored and bounded stats; fall back to scalar comparison.
            return self.has_distinct_ranking_bounds_scalar(upper, zones, ctx);
        };
        if column.as_opt::<vortex_array::arrays::Constant>().is_some() {
            return Ok(false);
        }
        let valid = validity_bits(&column, ctx)?;
        let canon = column.execute::<Canonical>(ctx)?;
        let prunable = match canon {
            Canonical::Primitive(prim) => {
                match_each_native_ptype!(prim.ptype(), |T| {
                    let slice = prim.as_slice::<T>();
                    let mut best: Option<T> = None;
                    for &z in zones {
                        if z >= slice.len() || !valid.value(z) {
                            continue;
                        }
                        let v = slice[z];
                        let is_better = match best {
                            None => true,
                            Some(b) => {
                                let ord = v.total_compare(b);
                                if upper { ord.is_gt() } else { ord.is_lt() }
                            }
                        };
                        if is_better {
                            best = Some(v);
                        }
                    }
                    let Some(best) = best else {
                        return Ok(false);
                    };
                    zones
                        .iter()
                        .filter(|&&z| {
                            z < slice.len()
                                && valid.value(z)
                                && !slice[z].total_compare(best).is_eq()
                        })
                        .count()
                })
            }
            Canonical::VarBinView(vbv) => count_prunable_bytes(&vbv, &valid, zones, upper),
            other => {
                let arr = other.into_array();
                let mut best: Option<Scalar> = None;
                let mut vals = Vec::with_capacity(zones.len());
                for &z in zones {
                    if z >= arr.len() || !valid.value(z) {
                        vals.push(None);
                        continue;
                    }
                    let s = arr.execute_scalar(z, ctx)?;
                    if s.is_null() {
                        vals.push(None);
                        continue;
                    }
                    let is_better = match &best {
                        None => true,
                        Some(b) => {
                            let ord = s.partial_cmp(b);
                            if upper {
                                ord == Some(std::cmp::Ordering::Greater)
                            } else {
                                ord == Some(std::cmp::Ordering::Less)
                            }
                        }
                    };
                    if is_better {
                        best = Some(s.clone());
                    }
                    vals.push(Some(s));
                }
                let Some(best) = best else {
                    return Ok(false);
                };
                vals.iter()
                    .filter(|v| v.as_ref().is_some_and(|s| s != &best))
                    .count()
            }
        };
        Ok(prunable.saturating_mul(2) >= total)
    }

    fn has_distinct_ranking_bounds_scalar(
        &self,
        upper: bool,
        zones: &[usize],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let total = zones.len();
        let mut best: Option<Scalar> = None;
        let mut vals = Vec::with_capacity(total);
        for &z in zones {
            let st = self.stat_at(z, ctx)?;
            let val = if upper { st.max } else { st.min }.filter(|s| !s.is_null());
            if let Some(ref v) = val {
                let is_better = match &best {
                    None => true,
                    Some(b) => {
                        let ord = v.partial_cmp(b);
                        if upper {
                            ord == Some(std::cmp::Ordering::Greater)
                        } else {
                            ord == Some(std::cmp::Ordering::Less)
                        }
                    }
                };
                if is_better {
                    best = Some(v.clone());
                }
            }
            vals.push(val);
        }
        let Some(best) = best else {
            return Ok(false);
        };
        let prunable = vals
            .iter()
            .filter(|v| v.as_ref().is_some_and(|s| s != &best))
            .count();
        Ok(prunable.saturating_mul(2) >= total)
    }

    /// Materialize the full set of scalar facts only for whole-table consumers.
    pub(crate) fn stats(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        (0..self.zones())
            .map(|z| self.stat_at(z, ctx).map(Some))
            .collect()
    }

    pub(crate) fn stat_at(&self, z: usize, ctx: &mut ExecutionCtx) -> VortexResult<ZoneStats> {
        let stored_min = self.min_col(ctx)?;
        let stored_max = self.max_col(ctx)?;
        let bounded_min = self.bounded_min_col(ctx)?;
        let bounded_max = self.bounded_max_col(ctx)?;
        let min = stored_min.or(bounded_min);
        let max = stored_max.or(bounded_max);
        let null_counts = self.null_counts(ctx)?;
        let nan_counts = self.nan_counts(ctx)?;
        let count = |counts: Option<&Counts>| {
            counts
                .and_then(|c| c.known(z))
                .filter(|n| *n <= self.rows[z])
        };
        let min_sc = min.map(|c| c.execute_scalar(z, ctx)).transpose()?;
        let max_sc = max.map(|c| c.execute_scalar(z, ctx)).transpose()?;
        let exact = (self.exact_min_bits(ctx)?.value(z) && self.exact_max_bits(ctx)?.value(z))
            || (stored_min.is_none()
                && stored_max.is_none()
                && bounded_min.is_some()
                && bounded_max.is_some()
                && matches!((&min_sc, &max_sc), (Some(a), Some(b)) if !a.is_null() && !b.is_null() && a == b));
        Ok(ZoneStats::from_raw_bounds(
            min_sc,
            max_sc,
            count(null_counts),
            count(nan_counts),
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
            Some(self.counts(self.null_counts(ctx)?, |_| true))
        } else if request.is::<NanCount>() {
            // Zone maps prove `NaN`-free zones; a positive count is not trusted as exact.
            Some(self.counts(self.nan_counts(ctx)?, |count| count == 0))
        } else if let Some(opts) = request.as_opt::<IsSorted>() {
            Some(self.sorted(false, opts.strict, ctx)?)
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
        if !upper {
            let Some(lower) = self.raw_bound(false, ctx)? else {
                return Ok(None);
            };
            return widen_float_zeros(lower, false, ctx).map(Some);
        }
        let Some(bound) = self.raw_bound(true, ctx)? else {
            return Ok(None);
        };
        let bound = widen_float_zeros(bound, true, ctx)?;
        // BoundedMax explicitly marks unknown bounds. A known bound equal to the
        // lower bound is valid (e.g. a constant leading key). Legacy truncated
        // maxima lack this guarantee and may be unincremented prefixes.
        if self.bounded_max_col(ctx)?.is_some() {
            return Ok(Some(bound));
        }
        if matches!(self.dtype, DType::Utf8(_) | DType::Binary(_)) {
            let Some(lower) = self.raw_bound(false, ctx)? else {
                return Ok(None);
            };
            let equal =
                lower.compare(bound.clone(), CompareOperator::Eq, CompareMode::TOTAL_ORDER)?;
            let equal_valid = validity_bits(&equal, ctx)?;
            let equal = equal.execute::<BoolArray>(ctx)?.to_bit_buffer();
            let exact_min = self.exact_min_bits(ctx)?;
            let exact_max = self.exact_max_bits(ctx)?;
            let keep = BitBuffer::collect_bool(self.zones(), |z| {
                (exact_min.value(z) && exact_max.value(z))
                    || !(equal_valid.value(z) && equal.value(z))
            });
            return Ok(Some(mask(bound, keep)?));
        }
        Ok(Some(bound))
    }

    /// The stored bound on one side: `Min` / `Max` else `BoundedMin` / `BoundedMax`, all-null when
    /// neither is kept, `None` when both are.
    fn raw_bound(&self, upper: bool, ctx: &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
        let (stored, bounded) = if upper {
            (self.max_col(ctx)?, self.bounded_max_col(ctx)?)
        } else {
            (self.min_col(ctx)?, self.bounded_min_col(ctx)?)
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
        let stored = if is_max {
            self.max_col(ctx)?
        } else {
            self.min_col(ctx)?
        };
        let Some(stored) = stored.cloned() else {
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
        let null_counts = self.null_counts(ctx)?;
        let nan_counts = if is_float && !skip_nans {
            self.nan_counts(ctx)?
        } else {
            None
        };
        let exact_min = self.exact_min_bits(ctx)?;
        let exact_max = self.exact_max_bits(ctx)?;
        let keep = BitBuffer::collect_bool(self.zones(), |z| {
            let all_null = null_counts.and_then(|c| c.known(z)) == Some(self.rows[z]);
            let nan_free = !is_float || skip_nans || nan_counts.and_then(|c| c.known(z)) == Some(0);
            exact_min.value(z) && exact_max.value(z) && !all_null && nan_free && !zero.value(z)
        });
        mask(stored, keep)
    }

    /// `true` per zone proven sorted in the asked order, null elsewhere. Zone maps prove only
    /// ascending order (non-strict or strict), and an order says nothing about where nulls sit
    /// while `IsSorted` places them first and `IsSortedDescending` last: a zone qualifies only
    /// when none or all of its rows are null.
    #[cfg(any(feature = "probe", feature = "merge"))]
    fn sorted(
        &self,
        descending: bool,
        strict: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let zones = self.zones();
        if descending {
            return Ok(
                ConstantArray::new(Scalar::null(DType::Bool(Nullability::Nullable)), zones)
                    .into_array(),
            );
        }
        let (sorted, strict_sorted) = self.sorted_bits(ctx)?;
        let proven = if strict { strict_sorted } else { sorted };
        let null_count = self.null_counts(ctx)?;
        let keep = BitBuffer::collect_bool(zones, |z| {
            proven.value(z)
                && null_count.and_then(|c| c.known(z)).is_some_and(|nulls| {
                    nulls == 0 || (nulls == self.rows[z] && (!strict || self.rows[z] <= 1))
                })
        });
        Ok(BoolArray::new(
            BitBuffer::new_set(zones),
            Validity::from_bit_buffer(keep, Nullability::Nullable),
        )
        .into_array())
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

fn count_prunable_bytes(
    vbv: &VarBinViewArray,
    valid: &BitBuffer,
    zones: &[usize],
    upper: bool,
) -> usize {
    let len = vbv.len();
    let mut best: Option<vortex_buffer::ByteBuffer> = None;
    for &z in zones {
        if z >= len || !valid.value(z) {
            continue;
        }
        let bytes = vbv.bytes_at(z);
        let is_better = match &best {
            None => true,
            Some(b) => {
                if upper {
                    bytes.as_slice() > b.as_slice()
                } else {
                    bytes.as_slice() < b.as_slice()
                }
            }
        };
        if is_better {
            best = Some(bytes);
        }
    }
    let Some(best) = best else {
        return 0;
    };
    let best_slice = best.as_slice();
    zones
        .iter()
        .filter(|&&z| z < len && valid.value(z) && vbv.bytes_at(z).as_slice() != best_slice)
        .count()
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
