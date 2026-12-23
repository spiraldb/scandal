//! Bounded pulls from one decoded aggregate batch.

use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};

use super::{AccumulatorSet, AggregateBatch};

pub(in crate::scan) struct PartialCursor {
    source: Source,
    /// Rank within each slot's own selected rows, independent of physical
    /// positions and of the number of rows answered by metadata.
    offset: usize,
}

enum Source {
    Batch(AggregateBatch),
    Selected(Vec<(usize, ArrayRef)>),
}

impl PartialCursor {
    pub(in crate::scan) fn new(batch: AggregateBatch) -> Self {
        Self {
            source: Source::Batch(batch),
            offset: 0,
        }
    }

    /// Accumulate at most `max_input_rows` residual rows per slot. The caller exports and
    /// resets state after every successful pull, including the last one.
    /// Returns true when another pull is needed.
    pub(in crate::scan) fn advance(
        &mut self,
        state: &mut AccumulatorSet,
        max_input_rows: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if max_input_rows == 0 {
            vortex_bail!("aggregate partial row limit must be positive");
        }
        let start = self.offset;
        let limit = start.saturating_add(max_input_rows);
        let more = match &mut self.source {
            Source::Batch(AggregateBatch::Dense(array)) => {
                if start < array.len() {
                    let slice = array.slice(start..limit.min(array.len()))?;
                    state.accumulate_batch(&slice, ctx)?;
                }
                limit < array.len()
            }
            Source::Batch(AggregateBatch::Projected {
                inputs, batches, ..
            }) => {
                if inputs.remaining.len() != state.slots.len() {
                    vortex_bail!("aggregate input count does not match the request count");
                }
                state.merge_partials(inputs)?;
                // Apply each positional mask once. Retain only slots that
                // need more pulls, dropping metadata and row sets now.
                let mut selected = Vec::new();
                let use_counts = &state.use_counts;
                let slots = &mut state.slots;
                AccumulatorSet::visit_projected(
                    inputs,
                    batches,
                    use_counts,
                    |slot, array, cse| {
                        if array.len() <= limit {
                            slots[slot].accumulate_array(array, cse, ctx)
                        } else {
                            let slice = array.slice(0..limit)?;
                            let mut slice_cse = super::AggregateExprCse::new(use_counts);
                            slots[slot].accumulate_array(&slice, &mut slice_cse, ctx)?;
                            selected.push((slot, array.clone()));
                            Ok(())
                        }
                    },
                )?;
                let more = !selected.is_empty();
                self.source = Source::Selected(selected);
                more
            }
            Source::Selected(slots) => {
                let use_counts = &state.use_counts;
                for (slot, array) in slots.iter() {
                    let slice = array.slice(start..limit.min(array.len()))?;
                    let mut slice_cse = super::AggregateExprCse::new(use_counts);
                    state.slots[*slot].accumulate_array(&slice, &mut slice_cse, ctx)?;
                }
                slots.retain(|(_, array)| array.len() > limit);
                !slots.is_empty()
            }
        };
        self.offset = limit;
        Ok(more)
    }
}
