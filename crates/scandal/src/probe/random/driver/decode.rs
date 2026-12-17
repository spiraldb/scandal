//! Output schema for empty point results and key evidence lookup.
use super::{RandomPayloadProjection, RandomProbeBatch};
use crate::morsel::CanonicalSlots;
use crate::probe::projection::{ProbeOutput, ReadyProjection};
use std::sync::Arc;
use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{FieldSource, Plan};

impl RandomProbeBatch {
    pub(super) fn decode_and_scatter(
        output: &ProbeOutput,
        slots: &CanonicalSlots,
        ctx: &mut ExecutionCtx,
        wave_len: usize,
        chunk_specs: &[RandomPayloadProjection],
        wave: &mut ReadyProjection,
    ) -> VortexResult<RandomProbeBatch> {
        if chunk_specs.is_empty() {
            let empty_arr = Canonical::try_empty(&output.dtype)?.into_array();
            return Ok(RandomProbeBatch {
                batch: empty_arr,
                request_indices: Vec::new(),
                found: Mask::new_false(wave_len),
                wave_len,
            });
        }

        let mut chunk_arrays: Vec<ArrayRef> = Vec::with_capacity(chunk_specs.len());
        // Turn match counts into the next free output slot for each request.
        let mut next = vec![0_usize; wave_len];
        for spec in chunk_specs {
            for &(_, request) in &spec.mappings {
                next[request as usize] += 1;
            }
        }
        let mut found_bits = BitBufferMut::with_capacity(wave_len);
        let mut total = 0;
        for slot in &mut next {
            let count = *slot;
            found_bits.append(count != 0);
            *slot = total;
            total += count;
        }
        let found_mask = Mask::from_buffer(found_bits.freeze());

        let mut request_indices = vec![0; total];
        let mut take_indices = ctx.allocator().zeroed::<u64>(total);
        let mut position = 0_u64;
        for spec in chunk_specs {
            let decoded = wave.decode(spec.projection_id, slots, ctx)?;

            // Both producers emit mappings in local row order. Each distinct row
            // advances once, preserving physical order within each request.
            debug_assert!(spec.mappings.is_sorted_by_key(|&(row, _)| row));
            let start = position;
            for group in spec.mappings.chunk_by(|a, b| a.0 == b.0) {
                for &(_, request) in group {
                    let slot = &mut next[request as usize];
                    request_indices[*slot] = request;
                    take_indices[*slot] = position;
                    *slot += 1;
                }
                position += 1;
            }
            debug_assert_eq!(position - start, decoded.len() as u64);
            chunk_arrays.push(decoded);
        }

        let concatenated = if chunk_arrays.len() == 1 {
            chunk_arrays.remove(0)
        } else {
            ChunkedArray::try_new(chunk_arrays, output.dtype.clone())?.into_array()
        };

        let is_identity = take_indices.len() == concatenated.len()
            && take_indices
                .iter()
                .enumerate()
                .all(|(i, &v)| v == (i as u64));

        let final_batch = if is_identity {
            concatenated.execute::<Canonical>(ctx)?.into_array()
        } else {
            concatenated
                .take(take_indices.into_array())?
                .execute::<Canonical>(ctx)?
                .into_array()
        };

        Ok(RandomProbeBatch {
            batch: final_batch,
            request_indices,
            found: found_mask,
            wave_len,
        })
    }
}

pub(super) fn unwrap_top_struct(plan: &Plan) -> Option<&Arc<dyn FieldSource>> {
    match plan {
        Plan::Struct { fields, .. } => Some(fields),
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => unwrap_top_struct(data),
        _ => None,
    }
}
