//! Output schema for empty point results and key evidence lookup.
use super::key_match::expand_row_set_ordinals;
use super::{RandomPayloadProjection, RandomProbeBatch};
use crate::morsel::CanonicalSlots;
use crate::probe::projection::ReadyProjection;
use std::sync::Arc;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{ColumnSelection, FieldMaskOps, FieldSource, Plan};

impl RandomProbeBatch {
    fn build_empty_output(
        root: Option<Arc<Plan>>,
        proj_cols: &ColumnSelection,
    ) -> VortexResult<ArrayRef> {
        let dtype = match root {
            Some(file) => {
                let dtype = file.dtype();
                FieldMaskOps::project_dtype(dtype, &proj_cols.to_field_masks(dtype))
            }
            None => DType::Struct(
                StructFields::new(FieldNames::default(), Vec::new()),
                Nullability::NonNullable,
            ),
        };
        Ok(Canonical::try_empty(&dtype)?.into_array())
    }

    pub(super) fn decode_and_scatter(
        root: Option<Arc<Plan>>,
        proj_cols: &ColumnSelection,
        slots: &CanonicalSlots,
        ctx: &mut ExecutionCtx,
        wave_len: usize,
        chunk_specs: &[RandomPayloadProjection],
        wave: &mut ReadyProjection,
    ) -> VortexResult<RandomProbeBatch> {
        let mut chunk_arrays: Vec<ArrayRef> = Vec::with_capacity(chunk_specs.len());
        let mut scatter_pairs: Vec<(u32, u64)> = Vec::with_capacity(wave_len);
        let mut found_flags = vec![false; wave_len];
        let mut concat_offset = 0_u64;

        for spec in chunk_specs {
            if wave.rows(spec.projection_id).is_empty() {
                continue;
            }
            let decoded = wave.decode(spec.projection_id, slots, ctx)?;
            let decoded_len = u64::try_from(decoded.len()).unwrap_or(0);

            let mappings_sorted = spec.mappings.windows(2).all(|w| w[0].0 <= w[1].0);
            if mappings_sorted {
                let mut cur_local: Option<u64> = None;
                let mut cur_pos: u64 = 0;
                for &(local_r, req_idx) in &spec.mappings {
                    match cur_local {
                        None => {
                            cur_local = Some(local_r);
                            cur_pos = 0;
                        }
                        Some(prev) if prev != local_r => {
                            cur_local = Some(local_r);
                            cur_pos += 1;
                        }
                        Some(_) => {}
                    }
                    let global_pos = concat_offset + cur_pos;
                    scatter_pairs.push((req_idx, global_pos));
                    if let Some(slot) = found_flags.get_mut(req_idx as usize) {
                        *slot = true;
                    }
                }
            } else {
                let unique_ordinals = expand_row_set_ordinals(wave.rows(spec.projection_id));
                for &(local_r, req_idx) in &spec.mappings {
                    if let Ok(pos) = unique_ordinals.binary_search(&local_r) {
                        let global_pos = concat_offset + (pos as u64);
                        scatter_pairs.push((req_idx, global_pos));
                        if let Some(slot) = found_flags.get_mut(req_idx as usize) {
                            *slot = true;
                        }
                    }
                }
            }

            concat_offset = concat_offset.saturating_add(decoded_len);
            chunk_arrays.push(decoded);
        }

        let mut found_bits = BitBufferMut::with_capacity(wave_len);
        for b in found_flags {
            found_bits.append(b);
        }
        let found_mask = Mask::from_buffer(found_bits.freeze());

        if scatter_pairs.is_empty() || chunk_arrays.is_empty() {
            let empty_arr = Self::build_empty_output(root, proj_cols)?;
            return Ok(RandomProbeBatch {
                batch: empty_arr,
                request_indices: Vec::new(),
                found: found_mask,
                wave_len,
            });
        }

        scatter_pairs.sort_unstable();

        let concatenated = if chunk_arrays.len() == 1 {
            chunk_arrays.remove(0)
        } else {
            let dt = chunk_arrays[0].dtype().clone();
            ChunkedArray::try_new(chunk_arrays, dt)?.into_array()
        };

        let request_indices: Vec<u32> = scatter_pairs.iter().map(|&(r, _)| r).collect();
        let take_indices: Vec<u64> = scatter_pairs.iter().map(|&(_, g)| g).collect();

        let is_identity = take_indices.len() == concatenated.len()
            && take_indices
                .iter()
                .enumerate()
                .all(|(i, &v)| v == (i as u64));

        let final_batch = if is_identity {
            concatenated.execute::<Canonical>(ctx)?.into_array()
        } else {
            let idx_arr = PrimitiveArray::from_iter(take_indices).into_array();
            concatenated
                .take(idx_arr)?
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
