//! Decode Vortex aggregate states into directional bounds and attainment bits.
use scandal::condition::{InclusiveUpper, ZoneColumns, ZoneTable};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::bounded_max::{BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::VortexResult;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use crate::stats::extract::{
    Count, NANS, NULLS, align_stat_dtype, canonical_bounded_col, canonical_field_col,
    canonical_stat_col, exact_column, flagged_count,
};

/// The caller checks that the physical map covers exactly the file.
pub(super) fn decode(
    stats: &StructArray,
    len: u64,
    rows: u64,
    dtype: DType,
    aggregates: &[AggregateFnRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ZoneTable> {
    let zones = stats.len();
    let mut side = |stat, flag| {
        let stored = canonical_stat_col(stats, aggregates, stat, ctx)?;
        let truncated = truncation(canonical_field_col(stats, flag, ctx)?, zones, ctx)?;
        let exact = present_and_not(stored.as_ref(), &truncated, zones, ctx)?;
        let bounded = if stored.is_none() {
            canonical_bounded_col(stats, aggregates, stat, ctx)?
        } else {
            None
        };
        Ok::<_, vortex_error::VortexError>((stored, bounded, exact))
    };
    let (min, lower, min_exact) = side(Stat::Min, MIN_IS_TRUNCATED)?;
    let (max, upper, max_exact) = side(Stat::Max, MAX_IS_TRUNCATED)?;
    let min = min.or(lower);
    let max = match (max, upper) {
        (_, Some(partial)) => bounded_max(partial, ctx)?,
        // An equal pair of truncated prefixes need not bound the stored strings.
        (Some(bound), _) if matches!(dtype, DType::Utf8(_) | DType::Binary(_)) => {
            if let Some(lower) = &min {
                let equal =
                    lower.compare(bound.clone(), CompareOperator::Eq, CompareMode::TOTAL_ORDER)?;
                let valid = validity_bits(&equal, ctx)?;
                let equal = equal.execute::<BoolArray>(ctx)?.to_bit_buffer();
                let keep = BitBuffer::collect_bool(zones, |i| {
                    min_exact.value(i) && max_exact.value(i) || !(valid.value(i) && equal.value(i))
                });
                Some(mask(bound, keep)?)
            } else {
                Some(mask(bound, max_exact.clone())?)
            }
        }
        (max, _) => max,
    };
    let (sum, sum_skips_nans) = super::sums(stats, aggregates, &dtype, ctx)?;
    let mut count = |kind: &Count, possible: bool| -> VortexResult<Option<ArrayRef>> {
        if !possible {
            return Ok(Some(ConstantArray::new(0u64, zones).into_array()));
        }
        let counts = canonical_stat_col(stats, aggregates, kind.stat, ctx)?
            .map(|c| align_stat_dtype(c, &DType::Primitive(PType::U64, Nullability::Nullable)))
            .transpose()?;
        if let Some(c) = &counts
            && c.all_valid(ctx)?
        {
            return Ok(counts);
        }
        let mut flag = |f| {
            exact_column(stats, aggregates, f)
                .map(|c| {
                    c.clone()
                        .execute::<BoolArray>(ctx)?
                        .to_mask_fill_null_false(ctx)
                })
                .transpose()
        };
        let all = flag(&kind.all)?;
        let none = flag(&kind.none)?;
        if all.is_none() && none.is_none() {
            return Ok(counts);
        }
        let counts = counts
            .map(|c| c.execute::<PrimitiveArray>(ctx))
            .transpose()?;
        let valid = counts
            .as_ref()
            .map(|c| c.validity()?.execute_mask(zones, ctx))
            .transpose()?;
        let counts = PrimitiveArray::from_option_iter((0..zones).map(|i| {
            if let Some(c) = &counts
                && valid.as_ref().is_some_and(|v| v.value(i))
            {
                return Some(c.as_slice::<u64>()[i]);
            }
            flagged_count(
                len.min(rows - i as u64 * len),
                all.as_ref().is_some_and(|m| m.value(i)),
                none.as_ref().is_some_and(|m| m.value(i)),
            )
        }));
        Ok(Some(counts.into_array()))
    };
    let columns = ZoneColumns {
        min,
        upper: max.map(InclusiveUpper),
        null_count: count(&NULLS, dtype.is_nullable())?,
        nan_count: count(&NANS, dtype.is_float())?,
        min_exact: Some(min_exact.into()),
        max_exact: Some(max_exact.into()),
        sum,
        sum_skips_nans,
        ..ZoneColumns::default()
    };
    let row_ends = (1..=zones as u64)
        .map(|zone| zone.saturating_mul(len).min(rows))
        .collect();
    ZoneTable::try_new(dtype, row_ends, columns, ctx)
}

fn bounded_max(partial: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
    if !partial
        .dtype()
        .as_struct_fields_opt()
        .is_some_and(|fields| {
            fields.find(BOUNDED_MAX_UNKNOWN).is_some() && fields.find(BOUNDED_MAX_BOUND).is_some()
        })
    {
        return Ok(None);
    }
    let unknown = partial.get_item(BOUNDED_MAX_UNKNOWN)?;
    let valid = validity_bits(&unknown, ctx)?;
    let unknown = unknown.execute::<BoolArray>(ctx)?.to_bit_buffer();
    let present = validity_bits(&partial, ctx)?;
    let known = BitBuffer::collect_bool(partial.len(), |z| {
        present.value(z) && valid.value(z) && !unknown.value(z)
    });
    Ok(Some(mask(partial.get_item(BOUNDED_MAX_BOUND)?, known)?))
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
