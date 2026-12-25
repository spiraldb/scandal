//! Validated per-zone claims and optional exact aggregate answers.
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::DType;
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

impl ZoneTable {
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
    pub fn try_new(
        dtype: DType,
        row_ends: Arc<[u64]>,
        columns: ZoneColumns,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let zones = row_ends.len();
        vortex_ensure!(row_ends.is_sorted(), "zone row ends must ascend");
        let ZoneColumns { min, upper, null_count, nan_count } = columns;
        let max = upper.map(|InclusiveUpper(value)| value);
        for column in [&min, &max, &null_count, &nan_count].into_iter().flatten() {
            vortex_ensure!(column.len() == zones, "one statistic per zone");
        }
        for bound in [&min, &max].into_iter().flatten() {
            vortex_ensure!(
                bound.dtype().eq_ignore_nullability(&dtype),
                "bounds of {} for a field of {dtype}",
                bound.dtype()
            );
        }
        let min = min.map(|min| clean_bound(min, true, ctx)).transpose()?;
        let max = max.map(|max| clean_bound(max, false, ctx)).transpose()?;
        let null_count = null_count.map(|c| read_counts(c, ctx)).transpose()?;
        let nan_count = nan_count.map(|c| read_counts(c, ctx)).transpose()?;
        let mut start = 0;
        for (i, &end) in row_ends.iter().enumerate() {
            let nulls = null_count.as_ref().and_then(|c| c[i]);
            #[cfg(test)]
            crate::tests::work::COUNTS.set(crate::tests::work::COUNTS.get() + 1);
            let nan = nan_count.as_ref().and_then(|c| c[i]).unwrap_or(0);
            let total = nulls.unwrap_or(0).checked_add(nan);
            vortex_ensure!(total.is_some_and(|n| n <= end - start), "invalid counts in zone {i}");
            start = end;
        }
        Ok(Self {
            dtype, row_ends, min, max, null_count, nan_count,
            exact_bounds: false, exact: None,
        })
    }

    pub fn from_zones(
        dtype: DType,
        row_ends: Arc<[u64]>,
        zones: &[Zone],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let target = dtype.as_nullable();
        let bounds = |get: fn(&Zone) -> Option<&Scalar>| -> VortexResult<ArrayRef> {
            let mut out =
                builder_with_capacity_in(&target, zones.len(), BufferAllocatorRef::static_ref());
            for zone in zones {
                match get(zone) {
                    Some(value) if !value.is_null() => out.append_scalar(&value.cast(&target)?)?,
                    _ => out.append_null(),
                }
            }
            Ok(out.finish())
        };
        let counts = |get: fn(&Zone) -> Option<u64>| {
            PrimitiveArray::from_option_iter(zones.iter().map(get)).into_array()
        };
        let columns = ZoneColumns {
            min: Some(bounds(|z| z.min.as_ref())?),
            upper: Some(InclusiveUpper(bounds(|z| z.upper.as_ref().map(|b| &b.0))?)),
            null_count: Some(counts(|z| z.null_count)),
            nan_count: Some(counts(|z| z.nan_count)),
        };
        Self::try_new(dtype, row_ends, columns, ctx)
    }

    /// Exact SQL results for these same zones, independent of the pruning bounds.
    pub fn with_exact_i64(mut self, exact: Vec<ExactI64>) -> VortexResult<Self> {
        vortex_ensure!(matches!(self.dtype, DType::Primitive(vortex_array::dtype::PType::I64, _)), "expected i64 zones");
        vortex_ensure!(exact.len() == self.row_ends.len(), "one set of answers per zone");
        self.exact = Some(exact.into());
        Ok(self)
    }

    pub(crate) fn i64_stats(&self, zone: usize) -> Option<(Option<u64>, ExactI64)> {
        if !matches!(self.dtype, DType::Primitive(vortex_array::dtype::PType::I64, _)) {
            return None;
        }
        let nulls = self.null_count.as_ref().and_then(|counts| counts[zone]);
        let exact = self.exact.as_ref().map(|answers| answers[zone]).unwrap_or_default();
        Some((nulls, exact))
    }

    /// A table is usable only over the complete local row range it describes.
    pub fn covers(&self, rows: u64) -> bool { self.row_ends.last().copied().unwrap_or(0) == rows }

    pub fn row_ends(&self) -> &Arc<[u64]> {
        &self.row_ends
    }

    /// The format certifies that both bounds, wherever present, are attained.
    /// This is stronger than the upper-bound guarantee needed for pruning.
    pub fn with_exact_bounds(mut self, exact: bool) -> Self {
        self.exact_bounds = exact;
        self
    }

    /// One count per zone, with missing entries for unknown counts.
    pub fn null_counts(&self) -> Option<&[Option<u64>]> {
        self.null_count.as_deref()
    }

    /// Bounds certified by the format, with missing entries for unknown values.
    /// Float bounds require proof of no NaNs. Zero has a normalized sign.
    pub fn exact_bounds(&self) -> Option<(&ArrayRef, &ArrayRef)> {
        if !self.exact_bounds {
            return None;
        }
        if self.dtype.is_float() && !self.nan_count.as_ref()?.iter().all(|n| *n == Some(0)) {
            return None;
        }
        Some((self.min.as_ref()?, self.max.as_ref()?))
    }

}

fn read_counts(counts: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<u64>]>> {
    vortex_ensure!(matches!(counts.dtype(), DType::Primitive(vortex_array::dtype::PType::U64, _)), "counts must be u64");
    let counts = counts.execute::<PrimitiveArray>(ctx)?;
    let valid = counts.validity()?.execute_mask(counts.len(), ctx)?;
    Ok(counts.as_slice::<u64>().iter().zip(valid.iter()).map(|(&n, valid)| valid.then_some(n)).collect())
}

/// Drops NaN and widens signed zeros.
fn clean_bound(bound: ArrayRef, is_min: bool, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    Ok(if bound.dtype().is_float() {
        let values = bound.execute::<PrimitiveArray>(ctx)?;
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        match_each_float_ptype!(values.ptype(), |T| {
            let zero = if is_min { -T::default() } else { T::default() };
            let source = values.as_slice::<T>();
            let clean = |value: T| if value == zero { zero } else { value };
            PrimitiveArray::from_option_iter(
                source
                    .iter()
                    .zip(valid.iter())
                    .map(|(&value, valid)| (valid && !value.is_nan()).then(|| clean(value))),
            )
            .into_array()
        })
    } else {
        bound.execute::<Canonical>(ctx)?.into_array()
    })
}
