//! One decimal SUM in output order. No permutation, active IDs or scatter.
//! A singleton evaluates the same bounded expression, but never adds.
use super::*;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DecimalDType, i256};

pub(in crate::kernel::group_by) fn ordered_sum(
    batch: &ArrayRef,
    aggs: &[AggRequest],
    runs: Option<(&[u64], &mut Vec<i64>)>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let [req] = aggs else { return Ok(None) };
    let Some(expr) = req.input() else {
        return Ok(None);
    };
    if !expr.dtype().is_decimal()
        || !matches!(
            SlotSum::classify(req, expr.dtype()),
            Some(SlotSum::SumV2 { .. } | SlotSum::Nullable { .. })
        )
    {
        return Ok(None);
    }
    if runs.is_some() && !expr.is_root() && expr.pure_field_path().is_none() {
        return Ok(None);
    }
    let plain = output_dtype(req)?.is_decimal();
    let dt = sums::decimal_sum_out_dtype(&output_dtype(req)?)?;
    if dt.precision() < 19 {
        return Ok(None);
    }
    let mut inputs = Inputs::<i64>::default();
    let Some(index) = inputs.bind(batch, expr, ctx)? else {
        return Ok(None);
    };
    let column = &inputs.columns[index];
    let n = batch.len();
    let sum = if let Some((first, sums)) = runs {
        let len = |i: usize| first.get(i + 1).copied().unwrap_or(n as u64) - first[i];
        let longest = i128::from((0..first.len()).map(len).max().unwrap_or_default());
        if i128::from(column.lo) * longest < i128::from(i64::MIN)
            || i128::from(column.hi) * longest > i128::from(i64::MAX)
        {
            return Ok(None);
        }
        sums.clear();
        sums.reserve(first.len());
        let ends = first.iter().skip(1).copied().chain([n as u64]);
        let mut start = 0;
        match &column.source {
            Source::Values => {
                for end in ends {
                    let end = end as usize;
                    sums.push(column.values[start..end].iter().sum());
                    start = end;
                }
            }
            Source::Codes(codes) => match_each_integer_ptype!(codes.ptype(), |T| {
                let codes = codes.as_slice::<T>();
                for end in ends {
                    let end = end as usize;
                    let mut sum = 0;
                    for &code in &codes[start..end] {
                        sum += column
                            .values
                            .get(usize::try_from(i128::from(code))?)
                            .ok_or_else(|| vortex_err!("dictionary code outside values"))?;
                    }
                    sums.push(sum);
                    start = end;
                }
            }),
            _ => return Ok(None),
        }
        populated(sums, dt, plain)?
    } else if matches!(column.source, Source::Values) {
        populated(&column.values, dt, plain)?
    } else {
        let mut values = Vec::with_capacity(n);
        let mut buffers = vec![[0; BLOCK]; inputs.columns.len()];
        for start in (0..n).step_by(BLOCK) {
            let size = BLOCK.min(n - start);
            for (i, col) in inputs.columns.iter().enumerate() {
                let (prev, dest) = buffers.split_at_mut(i);
                col.fill(start, &mut dest[0][..size], prev)?;
            }
            values.extend_from_slice(&buffers[index][..size]);
        }
        populated(&values, dt, plain)?
    };
    Ok(Some(sum))
}

/// The input consists entirely of i64 values and precision is at least
/// 19. Widen once into the declared storage, with no per-row precision test.
fn populated(values: &[i64], dt: DecimalDType, plain: bool) -> VortexResult<ArrayRef> {
    let width = dt.canonical_values_type();
    let bytes = match width {
        DecimalType::I128 => values
            .iter()
            .copied()
            .map(i128::from)
            .collect::<Buffer<_>>()
            .into_byte_buffer(),
        DecimalType::I256 => values
            .iter()
            .map(|&v| i256::from_i128(i128::from(v)))
            .collect::<Buffer<_>>()
            .into_byte_buffer(),
        _ => vortex_bail!("expected wide decimal partial"),
    };
    let sum = DecimalArray::try_new_handle_from_trusted_values(
        BufferHandle::new_host(bytes),
        width,
        dt,
        if plain {
            Validity::AllValid
        } else {
            Validity::NonNullable
        },
    )?;
    if plain {
        return Ok(sum.into_array());
    }
    let no = ConstantArray::new(Scalar::from(false), values.len()).into_array();
    Ok(StructArray::try_new(
        FieldNames::from(["sum", "is_overflow", "is_empty"]),
        vec![sum.into_array(), no.clone(), no],
        values.len(),
        Validity::AllValid,
    )?
    .into_array())
}
