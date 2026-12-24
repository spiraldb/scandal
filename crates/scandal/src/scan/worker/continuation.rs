//! Claim completed reads and resume the phase that requested them.

use vortex_error::VortexResult;

use super::{PendingMorselReads, ScanWorker};
use crate::io::read_batch::unclaimed::BatchClaimResult;
use crate::plan::ReadBuffers;
use crate::scan::compute::offers::{FilterContinuation, MorselContinuation};
use crate::scan::compute::{MorselExecution, MorselOperation, ReadyCompute};

impl ScanWorker {
    pub(super) fn complete_pending_morsel_reads(
        &mut self,
        mut pending: PendingMorselReads,
    ) -> VortexResult<()> {
        let (delivered, hints) = match pending.batch.claim(&mut self.io_session)? {
            BatchClaimResult::Ready(delivered, hints) => (delivered, hints),
            BatchClaimResult::Restaged {
                batch,
                retained,
                bytes,
            } => {
                self.io_dirty = true;
                pending.execution.record_storage_bytes_read(bytes);
                pending.batch = batch;
                let estimate = pending
                    .carried_bufs
                    .total_bytes()
                    .saturating_add(retained)
                    .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
                self.push_pending_morsel_reads(pending, estimate);
                return Ok(());
            }
        };
        let mut entries = if pending.carried_bufs.is_empty() {
            delivered
        } else {
            let mut carried = pending.carried_bufs.into_placed_entries();
            carried.extend(delivered);
            carried
        };
        if let Some(ahead) = hints {
            let mut arrived = 0u64;
            for (key, handle) in ahead.ready() {
                arrived = arrived.saturating_add(handle.len() as u64);
                entries.push((key, handle));
            }
            pending.execution.record_storage_bytes_read(arrived);
            // Keep earlier interests live through publication of this
            // batch, even for a stolen continuation on another worker.
            pending.execution.retain_read_ahead(ahead);
        }
        let buffers = ReadBuffers::from_placed_entries(entries);
        self.resume_morsel(pending.execution, pending.resume_point, buffers)
    }

    pub(super) fn resume_morsel(
        &mut self,
        mut execution: MorselExecution,
        resume_point: MorselContinuation,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        match resume_point {
            MorselContinuation::Filter(FilterContinuation::Fields { cursor, binding }) => {
                self.queue_bound_filter(execution, cursor, buffers, *binding)
            }
            MorselContinuation::Filter(FilterContinuation::DictValues {
                cursor,
                dictionary,
                revisit,
            }) => {
                if revisit {
                    self.advance_filter_step(execution, cursor, &buffers)
                } else {
                    self.queue_dict_values_compute(execution, cursor, dictionary, buffers)
                }
            }
            MorselContinuation::Filter(FilterContinuation::DictCodes {
                cursor,
                dictionary,
                cached,
                kv_store_meta,
                revisit,
            }) => {
                if revisit {
                    return self.apply_cached_dict_values_step(
                        execution, cursor, dictionary, cached, &buffers,
                    );
                }
                let estimated_bytes = buffers.total_bytes();
                let work = ReadyCompute::new(
                    self.compute_snapshot(),
                    execution,
                    buffers,
                    MorselOperation::DictCodes {
                        cursor,
                        dictionary,
                        cached,
                        kv_store_meta,
                    },
                );
                self.push_ready_compute(work, estimated_bytes);
                Ok(())
            }
            MorselContinuation::DistinctDictValues {
                values_plan,
                key_dtype,
                revisit,
            } => {
                if revisit {
                    self.start_distinct_dict_values_phase(
                        execution,
                        values_plan,
                        key_dtype,
                        &buffers,
                    )
                } else {
                    self.finish_distinct_dict_values_io(execution, values_plan, key_dtype, &buffers)
                }
            }
            MorselContinuation::UnnestOffsets { target, revisit } => {
                if revisit {
                    self.start_unnest_offsets_phase(execution, target, &buffers)
                } else {
                    self.finish_unnest_offsets_io(execution, target, buffers)
                }
            }
            MorselContinuation::UnnestElemFilter {
                target,
                offsets_plan,
                rem_offsets,
                elem_rows,
            } => self.finish_unnest_elem_filter_io(
                execution,
                target,
                offsets_plan,
                rem_offsets,
                elem_rows,
                &buffers,
            ),
            MorselContinuation::UnnestProject {
                target,
                final_plan,
                revisit,
            } => self.finish_unnest_project_io(execution, target, final_plan, &buffers, revisit),
            MorselContinuation::Project(resume) => self.resume_project(execution, resume, buffers),
        }
    }
}
