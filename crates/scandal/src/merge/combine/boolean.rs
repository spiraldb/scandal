use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, Chunked};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::recipe::{MergeRecipe, Step};
use super::validity::OutputValidity;

fn flatten_bool_chunks(
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<(BitBuffer, Mask)> {
    if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
        let arr = &chunks[0];
        let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let b = arr.clone().execute::<BoolArray>(ctx)?;
        return Ok((b.to_bit_buffer(), mask));
    }
    let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
    let mut vals = BitBufferMut::with_capacity(total_len);
    let mut valid = BitBufferMut::with_capacity(total_len);
    let mut all_valid = true;
    for ch in chunks {
        let m = ch.validity()?.execute_mask(ch.len(), ctx)?;
        let b = ch.clone().execute::<BoolArray>(ctx)?;
        let bb = b.to_bit_buffer();
        for i in 0..ch.len() {
            vals.append(bb.value(i));
            let v = m.value(i);
            if !v {
                all_valid = false;
            }
            valid.append(v);
        }
    }
    let mask = if all_valid {
        Mask::new_true(total_len)
    } else {
        Mask::from_buffer(valid.freeze())
    };
    Ok((vals.freeze(), mask))
}

pub(super) fn assemble_bool(
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    nullable: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let num_streams = per_stream_chunks.len();
    let mut executed: Vec<Option<(BitBuffer, Mask)>> = Vec::with_capacity(num_streams);
    for &chunks in per_stream_chunks {
        if !chunks.is_empty() {
            executed.push(Some(flatten_bool_chunks(chunks, ctx)?));
        } else {
            executed.push(None);
        }
    }

    let mut cursors = vec![0usize; num_streams];
    let mut vals = BitBufferMut::with_capacity(out_len);

    let mut bits = OutputValidity::new(nullable, out_len);
    let mut append = |value: Option<bool>| {
        vals.append(value.unwrap_or(false));
        bits.push(value.is_some());
    };
    let read = |(s, p): (usize, usize)| {
        let (bb, mask) = executed[s].as_ref()?;
        mask.value(p).then(|| bb.value(p))
    };
    recipe.visit(&mut cursors, |step| match step {
        Step::Span { stream, start, len } => {
            for row in start..start + len {
                append(read((stream, row)));
            }
        }
        Step::Combined(group) => append(group.rows().rev().find_map(read)),
    });
    Ok(BoolArray::new(vals.freeze(), bits.finish()).into_array())
}
