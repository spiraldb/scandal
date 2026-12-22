use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::{Chunked, DecimalArray, PrimitiveArray};
use vortex_array::dtype::{DecimalDType, NativeDecimalType, i256};
use vortex_array::match_each_decimal_value_type;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, BufferMut};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::PayloadCombineMode;
use super::recipe::{MergeRecipe, Step};
use super::validity::{OutputValidity, append_chunks};

#[cfg(test)]
mod tests;

fn flatten_numeric<T: Copy>(
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
    decode: &impl Fn(&ArrayRef, &mut ExecutionCtx) -> VortexResult<Buffer<T>>,
) -> VortexResult<(Buffer<T>, Mask)> {
    if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
        let arr = &chunks[0];
        let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
        return Ok((decode(arr, ctx)?, mask));
    }

    let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
    let mut buf = BufferMut::<T>::with_capacity(total_len);

    let mask = append_chunks(chunks, total_len, |leaf| {
        let mask = leaf.validity()?.execute_mask(leaf.len(), ctx)?;
        buf.extend_from_slice(&decode(leaf, ctx)?);
        Ok(mask)
    })?;
    Ok((buf.freeze(), mask))
}

pub(super) fn assemble_prim<T>(
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    nullable: bool,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
    add_fn: fn(T, T) -> T,
) -> VortexResult<ArrayRef>
where
    T: vortex_array::dtype::NativePType + Copy + Default,
{
    let (values, validity) = assemble_numeric(
        per_stream_chunks,
        recipe,
        out_len,
        nullable,
        mode,
        ctx,
        add_fn,
        |array, ctx| {
            Ok(array
                .clone()
                .execute::<PrimitiveArray>(ctx)?
                .into_buffer::<T>())
        },
    )?;
    Ok(PrimitiveArray::new(values, validity).into_array())
}

/// Traverse the same span and duplicate recipe for primitive and decimal
/// payloads. The caller supplies physical decoding and type-specific addition.
#[allow(clippy::too_many_arguments)]
fn assemble_numeric<T: Copy + Default>(
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    nullable: bool,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
    add_fn: fn(T, T) -> T,
    decode: impl Fn(&ArrayRef, &mut ExecutionCtx) -> VortexResult<Buffer<T>>,
) -> VortexResult<(Buffer<T>, Validity)> {
    let num_streams = per_stream_chunks.len();
    let mut streams = Vec::with_capacity(num_streams);
    let mut all_valid = true;
    for &chunks in per_stream_chunks {
        let (values, mask) = flatten_numeric(chunks, ctx, &decode)?;
        all_valid &= mask.all_true();
        streams.push((values, mask));
    }
    if all_valid {
        let mut out = BufferMut::<T>::with_capacity(out_len);
        let mut cursors = vec![0usize; num_streams];

        recipe.visit(&mut cursors, |step| match step {
            Step::Span { stream, start, len } => {
                out.extend_from_slice(&streams[stream].0[start..start + len])
            }
            Step::Combined(group) => {
                let read = |(s, p): (usize, usize)| Some(streams[s].0[p]);
                let value = match mode {
                    PayloadCombineMode::SumNumeric => group.reduce(read, add_fn),
                    PayloadCombineMode::LatestNonNull => group.rows().rev().find_map(read),
                };
                if let Some(value) = value {
                    out.push(value);
                }
            }
        });
        let validity = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        return Ok((out.freeze(), validity));
    }

    let mut out = BufferMut::<T>::zeroed(out_len);
    let dst = out.as_mut_slice();
    let mut cursors = vec![0usize; num_streams];
    let mut write_pos = 0usize;

    let mut bits = OutputValidity::new(nullable, out_len);
    recipe.visit(&mut cursors, |step| match step {
        Step::Span { stream, start, len } => {
            let (src, mask) = &streams[stream];
            let target = &mut dst[write_pos..write_pos + len];
            if mask.all_true() {
                target.copy_from_slice(&src[start..start + len]);
                bits.repeat(true, len);
            } else {
                for (row, slot) in (start..start + len).zip(target) {
                    let valid = mask.value(row);
                    if valid {
                        *slot = src[row];
                    }
                    bits.push(valid);
                }
            }
            write_pos += len;
        }
        Step::Combined(group) => {
            let read = |(s, p): (usize, usize)| {
                let (src, mask) = &streams[s];
                mask.value(p).then(|| src[p])
            };
            let value = match mode {
                PayloadCombineMode::SumNumeric => group.reduce(read, add_fn),
                PayloadCombineMode::LatestNonNull => group.rows().rev().find_map(read),
            };
            if let Some(value) = value {
                dst[write_pos] = value;
            }
            bits.push(value.is_some());
            write_pos += 1;
        }
    });
    Ok((out.freeze(), bits.finish()))
}

pub(super) fn assemble_decimal(
    dec_dtype: DecimalDType,
    nullable: bool,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let values_type = dec_dtype.canonical_values_type();
    match_each_decimal_value_type!(values_type, |D| {
        assemble_decimal_typed::<D>(
            dec_dtype,
            nullable,
            per_stream_chunks,
            recipe,
            out_len,
            mode,
            ctx,
            <D as DecimalAddOp>::add_val,
        )
    })
}

trait DecimalAddOp: NativeDecimalType + Copy + Default {
    fn add_val(a: Self, b: Self) -> Self;
}

macro_rules! saturating_decimal {
    ($($ty:ty),*) => {$(
        impl DecimalAddOp for $ty {
            #[inline]
            fn add_val(a:Self,b:Self)->Self {a.saturating_add(b)}
        }
    )*};
}

saturating_decimal!(i8, i16, i32, i64, i128);
impl DecimalAddOp for i256 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.wrapping_add(b)
    }
}

#[allow(clippy::too_many_arguments)]
fn assemble_decimal_typed<D>(
    dec_dtype: DecimalDType,
    nullable: bool,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
    add_fn: fn(D, D) -> D,
) -> VortexResult<ArrayRef>
where
    D: NativeDecimalType + Copy + Default,
{
    let (frozen, validity) = assemble_numeric(
        per_stream_chunks,
        recipe,
        out_len,
        nullable,
        mode,
        ctx,
        add_fn,
        |array, ctx| Ok(array.clone().execute::<DecimalArray>(ctx)?.buffer::<D>()),
    )?;
    // SAFETY: `frozen` has `out_len` elements of canonical width `D`, matching `validity`.
    Ok(unsafe { DecimalArray::new_unchecked(frozen, dec_dtype, validity) }.into_array())
}
