//! Validated per-zone claims and optional exact aggregate answers.
use crate::condition::MembershipClause;
use std::sync::Arc;

/// A negative answer rules out the entire domain. A possible hit proves nothing.
pub trait Membership: std::fmt::Debug + Send + Sync {
    fn excludes(&self, clause: &MembershipClause) -> bool;
    /// Rows relative to the start of this index.
    fn excludes_range(&self, clause: &MembershipClause, _rows: std::ops::Range<u64>) -> bool {
        self.excludes(clause)
    }
}

use crate::operator::scan::ColumnFacts;
use scandal_vortex_kernels::output;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, extension::ExtensionArrayExt};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_float_ptype};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

/// Statistics of one field for many consecutive zones. Unsafe bounds are removed when the table is
/// built, so binding a bound to a proof is a pointer copy.
#[derive(Clone, Debug)]
pub struct ZoneTable {
    pub(crate) includes_parent_nulls: bool,
    pub(super) membership: Option<Arc<dyn Membership>>,
    dtype: DType,
    row_ends: Arc<[u64]>,
    min_exact: Mask,
    max_exact: Mask,
    sum: Option<ArrayRef>,
    sum_skips_nans: bool,
    distinct_count: Option<Arc<[Option<u64>]>>,
    /// Estimated non-null domain, for planning only.
    estimated_distinct: Option<Arc<[Option<u64>]>>,
    pub(super) min: Option<ArrayRef>,
    pub(super) max: Option<ArrayRef>,
    null_count: Option<Arc<[Option<u64>]>>,
    pub(super) nan_count: Option<Arc<[Option<u64>]>>,
}

/// Every non-null, non-NaN value in the zone is <= this bound in column order.
/// A reader must round a truncated maximum up or omit it. For arrays this
/// guarantee applies separately to each non-null entry.
#[derive(Clone, Debug)]
pub struct InclusiveUpper<T>(pub T);

/// One array entry per zone. A null entry or a missing array is unknown. Counts are `u64`.
#[derive(Clone, Debug, Default)]
pub struct ZoneColumns {
    /// A lower bound, possibly rounded down.
    pub min: Option<ArrayRef>,
    pub upper: Option<InclusiveUpper<ArrayRef>>,
    pub null_count: Option<ArrayRef>,
    /// Without it no float comparison is proven true. Ignored for other types.
    pub nan_count: Option<ArrayRef>,
    /// Set bits certify attainment of the corresponding non-null bound.
    pub min_exact: Option<Mask>,
    pub max_exact: Option<Mask>,
    /// Complete totals in the accumulator type. Ordinary f64 rounding is allowed.
    /// Use null for approximate statistics, overflow or unavailable totals.
    pub sum: Option<ArrayRef>,
    /// A published floating-point sum propagates NaNs by default. Set this
    /// when it skips them. Omit the sum if the writer's semantics are unknown.
    pub sum_skips_nans: bool,
    pub distinct_count: Option<ArrayRef>,
    /// Estimated non-null domain, for planning only.
    pub estimated_distinct: Option<ArrayRef>,
}

/// Statistics of one zone, for formats that hold scalars.
#[derive(Clone, Debug, Default)]
pub struct Zone {
    /// A lower bound, possibly rounded down.
    pub min: Option<Scalar>,
    pub upper: Option<InclusiveUpper<Scalar>>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    pub min_exact: bool,
    pub max_exact: bool,
    /// Complete total in the accumulator type. Ordinary f64 rounding is allowed.
    /// Omit approximate statistics and overflowed totals.
    pub sum: Option<Scalar>,
    /// A published floating-point sum propagates NaNs by default. Set this
    /// when it skips them. Omit the sum if the writer's semantics are unknown.
    pub sum_skips_nans: bool,
    pub distinct_count: Option<u64>,
    /// Estimated non-null domain, for planning only.
    pub estimated_distinct: Option<u64>,
}

#[derive(Debug)]
struct PhysicalKeys(DType, Arc<dyn Membership>);

impl PhysicalKeys {
    fn probe(&self, clause: &MembershipClause) -> Option<MembershipClause> {
        let mut physical = clause.clone();
        for literal in &mut physical.literals {
            let key = literal.cast(&self.0).ok()?;
            if key.cast(literal.dtype()).ok()? != *literal {
                return None;
            }
            *literal = key;
        }
        Some(physical)
    }
}

impl Membership for PhysicalKeys {
    fn excludes(&self, clause: &MembershipClause) -> bool {
        self.probe(clause).is_some_and(|c| self.1.excludes(&c))
    }
    fn excludes_range(&self, clause: &MembershipClause, rows: std::ops::Range<u64>) -> bool {
        self.probe(clause)
            .is_some_and(|c| self.1.excludes_range(&c, rows))
    }
}

impl Zone {
    pub fn from_constant(value: &Scalar, rows: u64) -> Self {
        let known = (!value.is_null()).then(|| value.clone());
        let nan = super::domain::nan(value);
        Self {
            upper: known.clone().map(InclusiveUpper),
            min: known,
            min_exact: true,
            max_exact: true,
            null_count: Some(if value.is_null() { rows } else { 0 }),
            nan_count: Some(if nan { rows } else { 0 }),
            ..Self::default()
        }
    }
}

impl ZoneTable {
    /// The format computes every statistic on the logical field. An
    /// absent enclosing struct contributes a null and hides its child.
    #[must_use]
    pub fn including_parent_nulls(mut self) -> Self {
        self.includes_parent_nulls = true;
        self
    }

    /// A safe numeric widening is injective and preserves order. Sums may
    /// have a different accumulator type and membership tests use physical keys.
    pub(crate) fn widen(&self, target: &DType, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let to = target.as_nullable();
        let zones = (0..self.row_ends.len())
            .map(|i| {
                let mut zone = self.claim(i, ctx)?;
                zone.min = zone.min.and_then(|v| v.cast(&to).ok());
                zone.upper = zone
                    .upper
                    .and_then(|v| v.0.cast(&to).ok().map(InclusiveUpper));
                zone.min_exact &= zone.min.is_some();
                zone.max_exact &= zone.upper.is_some();
                if !self.dtype.eq_ignore_nullability(target)
                    && !(self.dtype.is_float() && target.is_float())
                {
                    zone.sum = None;
                }
                Ok(zone)
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut widened =
            Self::from_zones(target.clone(), Arc::clone(&self.row_ends), &zones, ctx)?;
        widened.includes_parent_nulls = self.includes_parent_nulls;
        widened.membership = self.membership.as_ref().map(|index| {
            Arc::new(PhysicalKeys(self.dtype.clone(), index.clone())) as Arc<dyn Membership>
        });
        Ok(widened)
    }

    /// Retained column and range storage, excluding shared row ends.
    pub fn weight(&self) -> usize {
        self.min
            .iter()
            .chain(&self.max)
            .chain(&self.sum)
            .map(|a| a.nbytes() as usize)
            .sum::<usize>()
            + self
                .null_count
                .iter()
                .chain(&self.nan_count)
                .chain(&self.distinct_count)
                .chain(&self.estimated_distinct)
                .map(|v| size_of_val(&**v))
                .sum::<usize>()
            + [&self.min_exact, &self.max_exact]
                .into_iter()
                .filter(|m| !m.all_true() && !m.all_false())
                .map(|m| m.len().div_ceil(8))
                .sum::<usize>()
    }

    /// Resolve each column's encoding once for a walk over consecutive regions.
    /// A predicate needs neither sums nor exactness flags.
    pub(super) fn regions<'a>(
        &'a self,
        indices: std::ops::Range<usize>,
        ctx: &'a mut ExecutionCtx,
    ) -> impl Iterator<Item = VortexResult<Zone>> + 'a {
        let mut min = self.min.as_ref().map(|a| a.repeated_probe());
        let mut max = self.max.as_ref().map(|a| a.repeated_probe());
        indices.map(move |i| {
            #[cfg(test)]
            crate::tests::work::ZONES.set(crate::tests::work::ZONES.get() + 1);
            let counts = Zone {
                null_count: self.null_count.as_ref().and_then(|c| c[i]),
                nan_count: self.nan_count.as_ref().and_then(|c| c[i]),
                ..Zone::default()
            };
            // A zone with no values has no extrema to materialize.
            if counts.null_count == Some(self.zone_len(i)) {
                return Ok(counts);
            }
            Ok(Zone {
                min: min
                    .as_mut()
                    .map(|p| p.execute_scalar(i, ctx))
                    .transpose()?
                    .filter(|s| !s.is_null()),
                upper: max
                    .as_mut()
                    .map(|p| p.execute_scalar(i, ctx))
                    .transpose()?
                    .filter(|s| !s.is_null())
                    .map(InclusiveUpper),
                ..counts
            })
        })
    }

    /// Read the facts for one zone. Unknown facts never certify an answer.
    pub fn claim(&self, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<Zone> {
        let mut zone = self.stored_claim(i, ctx)?;
        // Normalizing a zero for pruning can invent its sign. Float order
        // also differs across hosts in the presence of NaNs.
        if super::is_float(&self.dtype) {
            let usable = |s: &Scalar| zone.nan_count == Some(0) && s.is_zero() == Some(false);
            zone.min_exact &= zone.min.as_ref().is_some_and(usable);
            zone.max_exact &= zone.upper.as_ref().is_some_and(|hi| usable(&hi.0));
        }
        Ok(zone)
    }

    // The reader promises attainment even when host float order prevents using it.
    pub(crate) fn stored_claim(&self, i: usize, ctx: &mut ExecutionCtx) -> VortexResult<Zone> {
        #[cfg(test)]
        crate::tests::work::ZONES.set(crate::tests::work::ZONES.get() + 1);
        vortex_ensure!(i < self.row_ends.len(), "no zone {i}");
        let mut bound = |a: &Option<ArrayRef>| -> VortexResult<Option<Scalar>> {
            Ok(a.as_ref()
                .map(|a| a.execute_scalar(i, ctx))
                .transpose()?
                .filter(|s| !s.is_null()))
        };
        let min = bound(&self.min)?;
        let max = bound(&self.max)?;
        let nan_count = self.nan_count.as_ref().and_then(|c| c[i]);
        Ok(Zone {
            min_exact: self.min_exact.value(i) && min.is_some(),
            max_exact: self.max_exact.value(i) && max.is_some(),
            min,
            upper: max.map(InclusiveUpper),
            sum: bound(&self.sum)?,
            sum_skips_nans: self.sum_skips_nans,
            distinct_count: self.distinct_count.as_ref().and_then(|c| c[i]),
            estimated_distinct: self.estimated_distinct.as_ref().and_then(|c| c[i]),
            null_count: self.null_count.as_ref().and_then(|c| c[i]),
            nan_count,
        })
    }

    /// The index covers all the rows of this field, including every zone.
    pub fn with_membership(mut self, index: impl Membership + 'static) -> Self {
        self.membership = Some(Arc::new(index));
        self
    }

    pub fn dtype(&self) -> &DType {
        &self.dtype
    }

    /// `row_ends` are exclusive and ascending. The first zone starts at row zero.
    pub fn try_new(
        dtype: DType,
        row_ends: Arc<[u64]>,
        columns: ZoneColumns,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let zones = row_ends.len();
        vortex_ensure!(row_ends.is_sorted(), "zone row ends must ascend");
        let ZoneColumns {
            min,
            upper,
            null_count,
            nan_count,
            min_exact,
            max_exact,
            sum,
            sum_skips_nans,
            distinct_count,
            estimated_distinct,
        } = columns;
        let mut min_exact = min_exact.unwrap_or_else(|| Mask::new_false(zones));
        let mut max_exact = max_exact.unwrap_or_else(|| Mask::new_false(zones));
        vortex_ensure!(
            min_exact.len() == zones && max_exact.len() == zones,
            "one precision bit per bound"
        );
        let max = upper.map(|InclusiveUpper(value)| value);
        for column in [
            &min,
            &max,
            &null_count,
            &nan_count,
            &sum,
            &distinct_count,
            &estimated_distinct,
        ]
        .into_iter()
        .flatten()
        {
            vortex_ensure!(column.len() == zones, "one statistic per zone");
        }
        for bound in [&min, &max].into_iter().flatten() {
            vortex_ensure!(
                bound.dtype().eq_ignore_nullability(&dtype),
                "bounds of {} for a field of {dtype}",
                bound.dtype()
            );
        }
        let min = min
            .map(|min| clean_bound(min, true, &mut min_exact, ctx))
            .transpose()?;
        let max = max
            .map(|max| clean_bound(max, false, &mut max_exact, ctx))
            .transpose()?;
        let null_count = null_count.map(|c| read_counts(c, ctx)).transpose()?;
        if let Some(sum) = &sum {
            let compatible = match (&dtype, sum.dtype()) {
                (DType::Decimal(d, _), DType::Decimal(total, _)) => d.scale() == total.scale(),
                (DType::Primitive(p, _), DType::Decimal(total, _)) => {
                    p.is_int() && total.scale() == 0
                }
                (DType::Primitive(p, _), DType::Primitive(q, _)) => {
                    p.is_int() && q.is_int() || p.is_float() && *q == PType::F64
                }
                (DType::Bool(_), DType::Primitive(q, _)) => q.is_int(),
                _ => false,
            };
            vortex_ensure!(compatible, "invalid sum of {} for {dtype}", sum.dtype());
        }
        let distinct_count = distinct_count.map(|c| read_counts(c, ctx)).transpose()?;
        let estimated_distinct = estimated_distinct
            .map(|c| read_counts(c, ctx))
            .transpose()?;
        let nan_count = nan_count.map(|c| read_counts(c, ctx)).transpose()?;
        let mut start = 0;
        for (i, &end) in row_ends.iter().enumerate() {
            let nulls = null_count.as_ref().and_then(|c| c[i]);
            #[cfg(test)]
            crate::tests::work::COUNTS.set(crate::tests::work::COUNTS.get() + 1);
            let nan = nan_count.as_ref().and_then(|c| c[i]).unwrap_or(0);
            let total = nulls.unwrap_or(0).checked_add(nan);
            vortex_ensure!(
                total.is_some_and(|n| n <= end - start),
                "invalid counts in zone {i}"
            );
            vortex_ensure!(
                distinct_count
                    .as_ref()
                    .and_then(|c| c[i])
                    .is_none_or(|d| d <= end - start - nulls.unwrap_or(0)),
                "invalid distinct count"
            );
            start = end;
        }
        Ok(Self {
            includes_parent_nulls: false,
            membership: None,
            dtype,
            row_ends,
            min,
            max,
            null_count,
            nan_count,
            min_exact,
            max_exact,
            sum,
            sum_skips_nans,
            distinct_count,
            estimated_distinct,
        })
    }

    /// View one validated zone with row addresses starting at zero. Membership
    /// indexes use the original row coordinates and are omitted from the view.
    pub fn single_zone(&self, i: usize) -> VortexResult<Self> {
        vortex_ensure!(i < self.row_ends.len(), "no zone {i}");
        let slice = |a: &ArrayRef| a.slice(i..i + 1);
        let count = |c: &Arc<[Option<u64>]>| Arc::<[Option<u64>]>::from([c[i]]);
        // clean_bound already normalized signed zeros and cleared their
        // precision bits. bounds and claim still check this zone's NaN count.
        Ok(Self {
            includes_parent_nulls: self.includes_parent_nulls,
            membership: None,
            dtype: self.dtype.clone(),
            row_ends: [self.zone_len(i)].into(),
            min: self.min.as_ref().map(slice).transpose()?,
            max: self.max.as_ref().map(slice).transpose()?,
            min_exact: self.min_exact.slice(i..i + 1),
            max_exact: self.max_exact.slice(i..i + 1),
            sum: self.sum.as_ref().map(slice).transpose()?,
            sum_skips_nans: self.sum_skips_nans,
            null_count: self.null_count.as_ref().map(count),
            nan_count: self.nan_count.as_ref().map(count),
            distinct_count: self.distinct_count.as_ref().map(count),
            estimated_distinct: self.estimated_distinct.as_ref().map(count),
        })
    }

    pub(crate) fn zone_len(&self, i: usize) -> u64 {
        self.row_ends[i] - i.checked_sub(1).map_or(0, |prev| self.row_ends[prev])
    }

    pub fn from_zones(
        dtype: DType,
        row_ends: Arc<[u64]>,
        zones: &[Zone],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let target = dtype.as_nullable();
        let scalars = |target: &DType,
                       get: fn(&Zone) -> Option<&Scalar>|
         -> VortexResult<ArrayRef> {
            let mut out = builder_with_capacity_in(target, zones.len(), ctx.allocator());
            for zone in zones {
                match get(zone) {
                    Some(value) if !value.is_null() => out.append_scalar(&value.cast(target)?)?,
                    _ => out.append_null(),
                }
            }
            Ok(out.finish())
        };
        let counts = |get: fn(&Zone) -> Option<u64>| {
            output::nullable(ctx.allocator(), zones.iter().map(get)).into_array()
        };
        let mut policies = zones
            .iter()
            .filter(|z| z.sum.is_some())
            .map(|z| z.sum_skips_nans);
        let sum_skips_nans = policies.next().unwrap_or_default();
        vortex_ensure!(
            policies.all(|skip| skip == sum_skips_nans),
            "inconsistent sum NaN policies"
        );
        let mut sums = zones.iter().filter_map(|z| z.sum.as_ref());
        let sum = if let Some(first) = sums.next() {
            let ty = first.dtype().as_nullable();
            vortex_ensure!(
                sums.all(|v| v.dtype().eq_ignore_nullability(&ty)),
                "inconsistent sum types"
            );
            Some(scalars(&ty, |z| z.sum.as_ref())?)
        } else {
            None
        };
        let columns = ZoneColumns {
            min: Some(scalars(&target, |z| z.min.as_ref())?),
            upper: Some(InclusiveUpper(scalars(&target, |z| {
                z.upper.as_ref().map(|b| &b.0)
            })?)),
            null_count: Some(counts(|z| z.null_count)),
            nan_count: Some(counts(|z| z.nan_count)),
            min_exact: Some(zones.iter().map(|z| z.min_exact).collect()),
            max_exact: Some(zones.iter().map(|z| z.max_exact).collect()),
            estimated_distinct: zones
                .iter()
                .any(|z| z.estimated_distinct.is_some())
                .then(|| counts(|z| z.estimated_distinct)),
            distinct_count: zones
                .iter()
                .any(|z| z.distinct_count.is_some())
                .then(|| counts(|z| z.distinct_count)),
            sum,
            sum_skips_nans,
        };
        Self::try_new(dtype, row_ends, columns, ctx)
    }

    /// A table is usable only over the complete local row range it describes.
    pub fn covers(&self, rows: u64) -> bool {
        self.row_ends.last().copied().unwrap_or(0) == rows
    }

    /// Sum the nonnegative sizes of the disjoint parts of one delete mask.
    pub(crate) fn mask_sum(&self, ctx: &mut ExecutionCtx) -> Option<u64> {
        let sums = self.sum.as_ref()?;
        (0..sums.len()).try_fold(0, |total, i| {
            let value = sums.execute_scalar(i, ctx).ok()?;
            let n = value.as_primitive_opt()?.as_opt::<u64>()??;
            (n <= self.zone_len(i)).then_some(total + n)
        })
    }

    pub fn row_ends(&self) -> &Arc<[u64]> {
        &self.row_ends
    }

    pub(crate) fn records(&self, files: &[crate::plan::Count]) -> Option<Self> {
        if files.len() != self.row_ends.len() {
            return None;
        }
        let compact = |counts: &Arc<[Option<u64>]>| {
            counts
                .iter()
                .zip(files)
                .enumerate()
                .map(|(i, (&n, c))| match n {
                    Some(n) if n == self.zone_len(i) => Some(c.physical),
                    _ => n.filter(|&n| n <= c.physical),
                })
                .collect()
        };
        let mut end = 0;
        Some(Self {
            row_ends: files
                .iter()
                .map(|c| {
                    end += c.physical;
                    end
                })
                .collect(),
            null_count: self.null_count.as_ref().map(compact),
            nan_count: self.nan_count.as_ref().map(compact),
            ..self.clone()
        })
    }

    /// One count per zone, with missing entries for unknown counts.
    pub fn null_counts(&self) -> Option<&[Option<u64>]> {
        self.null_count.as_deref()
    }

    /// Summarize directional bounds for planning. Extrema need not occur in the data.
    pub fn column_facts(&self, dtype: &DType, ctx: &mut ExecutionCtx) -> ColumnFacts {
        if !self.dtype.eq_ignore_nullability(dtype) {
            return ColumnFacts::default();
        }
        let mut total = None;
        for (i, zone) in self.regions(0..self.row_ends.len(), ctx).enumerate() {
            let rows = self.zone_len(i);
            if rows == 0 {
                continue;
            }
            let mut zone = zone.unwrap_or_default();
            if !dtype.is_nullable() {
                zone.null_count = Some(0);
            }
            if !super::is_float(dtype) {
                zone.nan_count = Some(0);
            }
            zone.distinct_count = self.distinct_count.as_ref().and_then(|c| c[i]);
            zone.estimated_distinct = self.estimated_distinct.as_ref().and_then(|c| c[i]);
            let part = ColumnFacts::zone(zone, rows);
            total = Some(match total {
                None => part,
                Some(facts) => ColumnFacts::concat(facts, part),
            });
        }
        total.unwrap_or_default()
    }

    /// Bounds certified by the format, with missing entries for unknown values.
    /// Float bounds require proof of no NaNs. Zero has a normalized sign.
    pub fn exact_bounds(&self) -> Option<(&ArrayRef, &ArrayRef)> {
        if !self.min_exact.all_true() || !self.max_exact.all_true() {
            return None;
        }
        self.bounds()
    }

    /// Directional bounds, which may be rounded outwards or truncated.
    pub fn bounds(&self) -> Option<(&ArrayRef, &ArrayRef)> {
        if super::is_float(&self.dtype) && !self.nan_count.as_ref()?.iter().all(|n| *n == Some(0)) {
            return None;
        }
        Some((self.min.as_ref()?, self.max.as_ref()?))
    }
}

fn read_counts(counts: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<u64>]>> {
    vortex_ensure!(
        matches!(
            counts.dtype(),
            DType::Primitive(vortex_array::dtype::PType::U64, _)
        ),
        "counts must be u64"
    );
    let counts = counts.execute::<PrimitiveArray>(ctx)?;
    let valid = counts.validity()?.execute_mask(counts.len(), ctx)?;
    Ok(counts
        .as_slice::<u64>()
        .iter()
        .zip(valid.iter())
        .map(|(&n, valid)| valid.then_some(n))
        .collect())
}

/// Drops NaN and widens signed zeros.
fn clean_bound(
    bound: ArrayRef,
    is_min: bool,
    exact: &mut Mask,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = bound.dtype()
        && super::is_float(ext.storage_dtype())
    {
        let array = bound.clone().execute::<ExtensionArray>(ctx)?;
        let clean = clean_bound(array.storage_array().clone(), is_min, exact, ctx)?;
        return Ok(ExtensionArray::try_new(
            ext.with_nullability(clean.dtype().nullability()),
            clean,
        )?
        .into_array());
    }
    Ok(if bound.dtype().is_float() {
        let values = bound.execute::<PrimitiveArray>(ctx)?;
        let valid = values.validity()?.execute_mask(values.len(), ctx)?;
        match_each_float_ptype!(values.ptype(), |T| {
            let zero = if is_min { -T::default() } else { T::default() };
            let source = values.as_slice::<T>();
            if exact.true_count() > 0 {
                *exact = source
                    .iter()
                    .enumerate()
                    .map(|(i, &x)| exact.value(i) && valid.value(i) && x != zero && !x.is_nan())
                    .collect();
            }
            let clean = |value: T| if value == zero { zero } else { value };
            output::nullable(
                ctx.allocator(),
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
