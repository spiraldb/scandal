//! Validated per-zone claims and optional exact aggregate answers.
use std::sync::Arc;

use scandal::operator::scan::ColumnFacts;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_float_ptype};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure};

use crate::aggregate::ExactI64;

/// Statistics of one field for many consecutive zones. Unsafe bounds are removed when the table is
/// built, so binding a bound to a proof is a pointer copy.
#[derive(Clone, Debug)]
pub struct ZoneTable {
    dtype: DType,
    row_ends: Arc<[u64]>,
    exact_bounds: bool,
    exact: Option<Arc<[ExactI64]>>,
    answers: Option<Arc<[Exact]>>,
    min: Option<ArrayRef>,
    max: Option<ArrayRef>,
    null_count: Option<Arc<[Option<u64>]>>,
    nan_count: Option<Arc<[Option<u64>]>>,
}

/// Every non-null, non-NaN value in the zone is <= this bound in column order.
/// A reader must round a truncated maximum up or omit it. For arrays this
/// guarantee applies separately to each non-null entry.
#[derive(Clone, Debug)]
pub struct InclusiveUpper<T>(pub T);

/// One array entry per zone. A null entry or a missing array is unknown. Counts are `u64`.
#[derive(Clone, Debug)]
pub struct ZoneColumns {
    /// A lower bound, possibly rounded down.
    pub min: Option<ArrayRef>,
    pub upper: Option<InclusiveUpper<ArrayRef>>,
    pub null_count: Option<ArrayRef>,
    /// Without it no float comparison is proven true. Ignored for other types.
    pub nan_count: Option<ArrayRef>,
}

/// Statistics of one zone, for formats that hold scalars.
#[derive(Clone, Debug, Default)]
pub struct Zone {
    /// A lower bound, possibly rounded down.
    pub min: Option<Scalar>,
    pub upper: Option<InclusiveUpper<Scalar>>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
}

/// Attainment and aggregate facts for one zone. Kept separate from
/// directional bounds so existing readers need not supply any of them.
#[derive(Clone,Debug,Default)]
pub struct Exact {
    pub min_exact: bool,
    pub max_exact: bool,
    pub sum: Option<Scalar>,
    /// Number of distinct non-null values, not dictionary capacity.
    pub distinct_count: Option<u64>,
}

impl ZoneTable {
    pub fn with_answers(mut self, answers: Vec<Exact>) -> VortexResult<Self> {
        vortex_ensure!(answers.len() == self.row_ends.len(),"one answer per zone");
        for (i,(a,n)) in answers.iter().zip(self.lengths()).enumerate() {
            if let Some(sum) = &a.sum {
                let compatible = match (&self.dtype,sum.dtype()) {
                    (DType::Decimal(d,_),DType::Decimal(total,_)) => d.scale() == total.scale(),
                    (DType::Primitive(p,_),DType::Decimal(total,_)) => p.is_int() && total.scale() == 0,
                    (DType::Primitive(p,_),DType::Primitive(q,_)) => p.is_int() && q.is_int(),
                    (DType::Bool(_),DType::Primitive(q,_)) => q.is_int(),
                    _ => false,
                };
                vortex_ensure!(compatible,"invalid sum for {}",self.dtype);
            }
            let nulls = self.null_counts().and_then(|v| v[i]).unwrap_or(0);
            vortex_ensure!(a.distinct_count.is_none_or(|d| d <= n-nulls),"invalid distinct count");
        }
        self.answers = Some(answers.into());
        Ok(self)
    }

    /// Temporary aggregate view until the format claims include attainment,
    /// sums and cardinalities. Pruning continues to see directional bounds.
    pub(crate) fn certified(&self, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<(Zone,Exact)> {
        let mut zone = self.claim(i,ctx)?;
        let mut answer = self.answers.as_ref().map(|a| a[i].clone()).unwrap_or_default();
        answer.min_exact |= self.exact_bounds;
        answer.max_exact |= self.exact_bounds;
        if let Some((_,ints)) = self.i64_stats(i) {
            if let Some(v) = ints.sum.and_then(|n| i64::try_from(n).ok()) { answer.sum = Some(v.into()); }
            if let Some(v) = ints.min { zone.min = Some(v.into()); answer.min_exact = true; }
            if let Some(v) = ints.max { zone.upper = Some(InclusiveUpper(v.into())); answer.max_exact = true; }
        }
        Ok((zone,answer))
    }

    /// Retained column and range storage, excluding shared row ends.
    pub fn weight(&self) -> usize {
        self.min.iter().chain(&self.max).map(|a| a.nbytes() as usize).sum::<usize>()
            + self.null_count.iter().chain(&self.nan_count).map(|v| size_of_val(&**v)).sum::<usize>()
            + self.answers.as_ref().map_or(0, |v| size_of_val(&**v))
            + self.exact.as_ref().map_or(0, |v| size_of_val(&**v))
    }

    /// Summarize directional bounds for planning. Extrema need not occur in the data.
    pub fn column_facts(&self, dtype: &DType, ctx: &mut ExecutionCtx) -> ColumnFacts {
        if !self.dtype.eq_ignore_nullability(dtype) {
            return ColumnFacts::default();
        }
        let nulls = self.null_counts().and_then(|counts| {
            counts.iter().try_fold(0_u64, |sum, &n| sum.checked_add(n?))
        });
        let zones = self.lengths().enumerate().filter_map(|(i, n)| {
            (self.null_counts().and_then(|counts| counts[i]) != Some(n)).then_some(i)
        });
        ColumnFacts::from_zones(dtype, nulls, zones.map(|i| Some((
            self.min.as_ref()?.execute_scalar(i, ctx).ok()?,
            self.max.as_ref()?.execute_scalar(i, ctx).ok()?,
        ))))
    }

    pub(crate) fn claim(&self, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<Zone> {
        let mut bound = |a: &Option<ArrayRef>| -> VortexResult<Option<Scalar>> {
            Ok(a.as_ref().map(|a| a.execute_scalar(i, ctx)).transpose()?.filter(|s| !s.is_null()))
        };
        Ok(Zone {
            min: bound(&self.min)?,
            upper: bound(&self.max)?.map(InclusiveUpper),
            null_count: self.null_count.as_ref().and_then(|c| c[i]),
            nan_count: self.nan_count.as_ref().and_then(|c| c[i]),
        })
    }

    pub(crate) fn dtype(&self) -> &DType { &self.dtype }

    /// `row_ends` are exclusive and ascending. The first zone starts at row zero.
    pub fn try_new(dtype: DType, row_ends: Arc<[u64]>, columns: ZoneColumns, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        vortex_ensure!(row_ends.is_sorted(), "zone row ends must ascend");
        let ZoneColumns { min, upper, null_count, nan_count } = columns;
        let max = upper.map(|InclusiveUpper(value)| value);
        for column in [&min, &max, &null_count, &nan_count].into_iter().flatten() {
            vortex_ensure!(column.len() == row_ends.len(), "one statistic per zone");
        }
        let mut bound = |a: Option<ArrayRef>, lower| a.map(|b| clean_bound(b, &dtype, lower, ctx)).transpose();
        let min = bound(min, true)?;
        let max = bound(max, false)?;
        let null_count = null_count.map(|c| read_counts(c, ctx)).transpose()?;
        let nan_count = nan_count.map(|c| read_counts(c, ctx)).transpose()?;
        let table = Self { dtype, row_ends, min, max, null_count, nan_count, exact_bounds: false, exact: None, answers: None };
        for (i, n) in table.lengths().enumerate() {
            #[cfg(test)]
            crate::tests::work::COUNTS.set(crate::tests::work::COUNTS.get() + 1);
            let count = |a: &Option<Arc<[Option<u64>]>>| a.as_ref().and_then(|c| c[i]).unwrap_or(0);
            let total = count(&table.null_count).checked_add(count(&table.nan_count));
            vortex_ensure!(total.is_some_and(|k| k <= n), "invalid counts in zone {i}");
        }
        Ok(table)
    }

    pub(super) fn lengths(&self) -> impl Iterator<Item = u64> {
        let starts = std::iter::once(0).chain(self.row_ends.iter().copied());
        self.row_ends.iter().zip(starts).map(|(end, start)| end - start)
    }

    pub fn from_zones(dtype: DType, row_ends: Arc<[u64]>, zones: &[Zone], ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let target = dtype.as_nullable();
        let bounds = |get: fn(&Zone) -> Option<&Scalar>| -> VortexResult<ArrayRef> {
            let mut out = builder_with_capacity_in(&target, zones.len(), BufferAllocatorRef::static_ref());
            for zone in zones {
                match get(zone) {
                    Some(value) if !value.is_null() => out.append_scalar(&value.cast(&target)?)?,
                    _ => out.append_null(),
                }
            }
            Ok(out.finish())
        };
        let counts = |get: fn(&Zone) -> Option<u64>| Some(PrimitiveArray::from_option_iter(zones.iter().map(get)).into_array());
        let columns = ZoneColumns {
            min: Some(bounds(|z| z.min.as_ref())?),
            upper: Some(InclusiveUpper(bounds(|z| z.upper.as_ref().map(|b| &b.0))?)),
            null_count: counts(|z| z.null_count),
            nan_count: counts(|z| z.nan_count),
        };
        Self::try_new(dtype, row_ends, columns, ctx)
    }

    /// Exact SQL results for these same zones, independent of the pruning bounds.
    pub fn with_exact_i64(mut self, exact: Vec<ExactI64>) -> VortexResult<Self> {
        vortex_ensure!(matches!(self.dtype, DType::Primitive(PType::I64, _)), "expected i64 zones");
        vortex_ensure!(exact.len() == self.row_ends.len(), "one set of answers per zone");
        self.exact = Some(exact.into());
        Ok(self)
    }

    pub(crate) fn i64_stats(&self, zone: usize) -> Option<(Option<u64>, ExactI64)> {
        if !matches!(self.dtype, DType::Primitive(PType::I64, _)) { return None }
        let nulls = self.null_counts().and_then(|counts| counts[zone]);
        let exact = self.exact.as_ref().map(|answers| answers[zone]).unwrap_or_default();
        Some((nulls, exact))
    }

    /// A table is usable only over the complete local row range it describes.
    pub fn covers(&self, rows: u64) -> bool { self.row_ends.last().copied().unwrap_or(0) == rows }

    pub fn row_ends(&self) -> &Arc<[u64]> { &self.row_ends }

    /// The format certifies that both bounds, wherever present, are attained.
    /// This is stronger than the upper-bound guarantee needed for pruning.
    pub fn with_exact_bounds(mut self, exact: bool) -> Self {
        self.exact_bounds = exact;
        self
    }

    /// One count per zone, with missing entries for unknown counts.
    pub fn null_counts(&self) -> Option<&[Option<u64>]> { self.null_count.as_deref() }

    /// Bounds certified by the format, with missing entries for unknown values.
    /// Float bounds require proof of no NaNs. Zero has a normalized sign.
    pub fn exact_bounds(&self) -> Option<(&ArrayRef, &ArrayRef)> {
        if !self.exact_bounds || self.dtype.is_float() && self.nan_count.as_ref()?.iter().any(|n| *n != Some(0)) { return None }
        Some((self.min.as_ref()?, self.max.as_ref()?))
    }

}

fn read_counts(counts: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<u64>]>> {
    vortex_ensure!(matches!(counts.dtype(), DType::Primitive(PType::U64, _)), "counts must be u64");
    let counts = counts.execute::<PrimitiveArray>(ctx)?;
    let valid = counts.validity()?.execute_mask(counts.len(), ctx)?;
    Ok(counts.as_slice::<u64>().iter().zip(valid.iter()).map(|(&n, valid)| valid.then_some(n)).collect())
}

/// Drops NaN and widens signed zeros.
fn clean_bound(bound: ArrayRef, dtype: &DType, lower: bool, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    vortex_ensure!(bound.dtype().eq_ignore_nullability(dtype), "bounds of {} for a field of {dtype}", bound.dtype());
    if !dtype.is_float() { return Ok(bound.execute::<Canonical>(ctx)?.into_array()) }
    let values = bound.execute::<PrimitiveArray>(ctx)?;
    let valid = values.validity()?.execute_mask(values.len(), ctx)?;
    Ok(match_each_float_ptype!(values.ptype(), |T| {
        let zero = if lower { -T::default() } else { T::default() };
        let clean = values.as_slice::<T>().iter().zip(valid.iter()).map(|(&v, ok)| {
            (ok && !v.is_nan()).then_some(if v == zero { zero } else { v })
        });
        PrimitiveArray::from_option_iter(clean).into_array()
    }))
}
