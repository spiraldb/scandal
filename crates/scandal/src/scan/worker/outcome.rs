//! Apply one compute result, retaining continuations until the next turn.

use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use super::{ScanWorker, WorkerTask};
use crate::plan::RowSet;
use crate::scan::compute::{ComputeOutcome, ComputeOutput, DecodedOutput};
use crate::scan::driver::OrderedBatch;

impl ScanWorker {
    pub(super) fn complete_inner<const INLINE: bool>(
        &mut self,
        result: ComputeOutput,
    ) -> VortexResult<Option<ArrayRef>> {
        match *result.outcome {
            ComputeOutcome::Cache {
                continuation,
                output,
            } => {
                self.complete_cache(continuation, output)?;
                Ok(None)
            }
            ComputeOutcome::Merged(state) => {
                self.accept_partial(state);
                Ok(None)
            }
            ComputeOutcome::Summary {
                subtree,
                guard,
                contribution,
            } => {
                self.complete_summary(subtree, guard, contribution);
                Ok(None)
            }
            ComputeOutcome::Metadata(result) => {
                self.complete_metadata(result)?;
                Ok(None)
            }
            ComputeOutcome::ColumnReady => Ok(None),
            ComputeOutcome::Format(reply) => {
                reply.deliver();
                Ok(None)
            }
            ComputeOutcome::AggregatePartial { batch, next } => {
                if let Some((work, estimated_bytes)) = next {
                    // Retain the continuation locally until the consumer
                    // requests more. Worker handoff transfers the same slot.
                    self.pipeline.push_local(WorkerTask::ReadyCompute {
                        work,
                        estimated_bytes,
                    });
                }
                Ok(Some(batch))
            }
            ComputeOutcome::Pruned {
                delivery_row_range,
                kv_empty_filter,
                result_cache,
            } => {
                if let Some(meta) = kv_empty_filter {
                    self.maybe_enqueue_filter_bitmap_write(meta, RowSet::empty());
                }
                if let Some(rc) = result_cache {
                    self.maybe_enqueue_empty_result_cache(rc);
                }
                self.registration.output.mark_pruned(delivery_row_range);
                Ok(None)
            }
            ComputeOutcome::FilterStep {
                mut execution,
                cursor,
                buffers,
                kv_filter_bitmap,
            } => {
                if let Some(meta) = kv_filter_bitmap {
                    self.maybe_enqueue_filter_bitmap_write(
                        meta,
                        execution.morsel.live_rows.clone(),
                    );
                }
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.advance_filter_step(execution, cursor, &buffers)?;
                }
                Ok(None)
            }
            ComputeOutcome::DictValues {
                mut execution,
                cursor,
                dictionary,
                cached,
                buffers,
            } => {
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.apply_cached_dict_values_step(
                        execution, cursor, dictionary, cached, &buffers,
                    )?;
                }
                Ok(None)
            }
            ComputeOutcome::ParentsFiltered {
                mut execution,
                target,
                buffers,
            } => {
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.start_unnest_offsets_phase(execution, *target, &buffers)?;
                }
                Ok(None)
            }
            ComputeOutcome::BoundFilter {
                execution,
                cursor,
                buffers,
                exact,
            } => {
                self.accept_filter(execution, cursor, buffers, *exact)?;
                Ok(None)
            }
            ComputeOutcome::FilterOffers {
                execution,
                buffers,
                admission,
                offers,
            } => {
                self.admit_filter(execution, buffers, *admission, offers)?;
                Ok(None)
            }
            ComputeOutcome::ProjectPending {
                mut execution,
                dependencies,
                buffers,
            } => {
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.register_projection(execution, dependencies, buffers)?;
                }
                Ok(None)
            }
            ComputeOutcome::UnnestOffsetsResolved {
                execution,
                target,
                offsets_plan,
                buffers,
            } => {
                self.after_unnest_offsets_resolved(execution, target, offsets_plan, &buffers)?;
                Ok(None)
            }
            ComputeOutcome::UnnestElemFilterListsResolved {
                execution,
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
                buffers,
            } => {
                self.finish_unnest_elem_filter_io(
                    execution,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &buffers,
                )?;
                Ok(None)
            }
            ComputeOutcome::UnnestElemFiltered {
                execution,
                target,
                final_plan,
                buffers,
            } => {
                self.start_unnest_project_phase(execution, target, final_plan, &buffers)?;
                Ok(None)
            }
            ComputeOutcome::UnnestPage {
                execution,
                target,
                next_offsets,
                output,
            } => self.complete_unnest_page::<INLINE>(execution, target, next_offsets, output),
            ComputeOutcome::Decoded {
                delivery_row_range,
                output,
                result_cache,
            } => match output {
                DecodedOutput::Empty => {
                    if let Some(rc) = result_cache {
                        self.maybe_enqueue_empty_result_cache(rc);
                    }
                    self.registration.output.mark_pruned(delivery_row_range);
                    Ok(None)
                }
                DecodedOutput::Aggregate(aggregate) => self.complete_reduction(
                    aggregate,
                    delivery_row_range,
                    result_cache,
                    result.expansion_permit,
                ),
                DecodedOutput::AcrossSegments(arr, rows) => {
                    self.scheduling
                        .observe_payload(result.storage_bytes_read, || arr.nbytes());
                    let ob = self
                        .registration
                        .output
                        .order_buffer()
                        .ok_or_else(|| vortex_error::vortex_err!("missing ordered output"))?;
                    ob.guard(delivery_row_range)
                        .emit(arr.len() as u64, OrderedBatch::Selected(arr, rows));
                    if INLINE {
                        self.try_pop_ordered_batch()
                    } else {
                        Ok(None)
                    }
                }
                DecodedOutput::Project(batch, physical) => {
                    self.scheduling
                        .observe_payload(result.storage_bytes_read, || {
                            crate::sync::ByteWeighted::byte_weight(&batch) as u64
                        });
                    if let (Some(rc), Some(array)) = (result_cache, physical) {
                        self.maybe_enqueue_array_result_cache(rc, &array);
                    }
                    self.deliver_project::<INLINE>(delivery_row_range, batch)
                }
            },
        }
    }
}
