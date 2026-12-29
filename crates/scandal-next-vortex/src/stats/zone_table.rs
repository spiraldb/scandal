//! A Vortex column's zone map as a zone table: the stats columns of its zone map, one row per
//! zone, kept canonical so per-zone questions are answered a whole column at a time.

use std::sync::{Arc, OnceLock};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::bounded_max::{BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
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

/// One column's zone map, canonicalized lazily per requested stat and cut to the zones that cover
/// the file's rows.
#[derive(Clone, Debug)]
pub struct VortexZoneTable {
    /// Decoded physical zone-map struct; individual stat columns are canonicalized on first use.
    raw: StructArray,
    /// Rows in each zone; the last zone is cut to the file's end.
    rows: Buffer<u64>,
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
    pub fn new(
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

    /// Per-zone attainment of the stored minimum, excluding bounded aggregates.
    pub fn exact_min_bits(&self, ctx: &mut ExecutionCtx) -> VortexResult<&BitBuffer> {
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

    /// Per-zone attainment of the stored maximum, excluding bounded aggregates.
    pub fn exact_max_bits(&self, ctx: &mut ExecutionCtx) -> VortexResult<&BitBuffer> {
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
    /// Pruning uses directional bounds. Exact aggregate states stay in the
    /// original table, including the unknown flag on bounded maxima.
    pub fn proof_column(
        &self,
        stat: Stat,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let column = match stat {
            Stat::Min => self.bound(false, ctx)?,
            Stat::Max => self.bound(true, ctx)?,
            Stat::NullCount => Some(self.counts(self.null_counts(ctx)?, |_| true)),
            Stat::NaNCount => Some(self.counts(self.nan_counts(ctx)?, |_| true)),
            _ => return Ok(None),
        };
        column
            .map(|col| {
                if col.dtype().is_nullable() {
                    Ok(col)
                } else {
                    col.cast(col.dtype().as_nullable())
                }
            })
            .transpose()
    }
    fn zones(&self) -> usize {
        self.rows.len()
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
fn mask(column: ArrayRef, keep: BitBuffer) -> VortexResult<ArrayRef> {
    if keep.true_count() == keep.len() {
        return Ok(column);
    }
    column.mask(BoolArray::new(keep, Validity::NonNullable).into_array())
}

/// Each row of `column` is non-null.
fn validity_bits(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<BitBuffer> {
    let mask = column.validity()?.execute_mask(column.len(), ctx)?;
    Ok(mask.to_bit_buffer())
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
