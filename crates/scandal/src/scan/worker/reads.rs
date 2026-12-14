//! Prepare morsel read batches, speculative list reads and coalescing hints.

#[cfg(test)]
mod tests;

use super::*;
pub(super) use crate::io::ReadDependencies;
use crate::io::scheduler::ReadAheadLease;
use crate::scan::planner::fields::FieldDemand;

impl ScanWorker {
    pub(super) fn maybe_append_speculative_list_reads(
        &self,
        execution: &MorselExecution,
        needed_cols: &ColMask,
        buffers: &ReadBuffers,
        reads: &mut ReadDependencies,
    ) {
        if self.planner.request.program().is_unnest()
            || self.registration.options.late_mat_gate.mode
                == crate::kernel::LateMaterializationMode::AlwaysLate
        {
            return;
        }
        let headroom_bytes = self.registration.scheduler.prefetch_headroom_bytes() as u64;
        if headroom_bytes == 0 {
            return;
        }
        let mut candidates = Vec::new();
        if execution
            .collect_speculative_list_candidates(
                self.planner.request.program(),
                &execution.morsel.plan,
                &execution.morsel.live_rows,
                needed_cols,
                &mut candidates,
            )
            .is_err()
        {
            return;
        }
        if candidates.is_empty() {
            return;
        }
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();
        let mut used_headroom = 0_u64;
        for cand in candidates {
            let start = reads.requests().len();
            reads.extend_missing(cand.reqs, buffers);
            let added = &reads.requests()[start..];
            let Some(first) = added.first() else {
                continue;
            };
            let elem_bytes = ReadDependencies::bytes(added);
            let obj_id = first.target.object;
            let profile = self
                .registration
                .scheduler
                .latency_profile(obj_id)
                .unwrap_or_else(crate::kernel::ObjectLatencyProfile::in_memory);
            let rem_headroom = headroom_bytes.saturating_sub(used_headroom);
            let decision = self
                .registration
                .options
                .late_mat_gate
                .evaluate_list_elements_prefetch(
                    profile,
                    elem_bytes,
                    cand.live_rows_len,
                    cand.list_row_count,
                    cand.single_segment_elements,
                    rem_headroom,
                    pipelined_morsels,
                );
            if decision.should_fuse() {
                used_headroom = used_headroom.saturating_add(elem_bytes);
            } else {
                reads.truncate(start);
            }
        }
    }

    pub(super) fn submit_io(
        &mut self,
        mut execution: MorselExecution,
        resume_point: MorselResumePoint,
        mut reads: ReadDependencies,
        carried_bufs: ReadBuffers,
    ) -> VortexResult<()> {
        // A sibling can require a stronger alignment for an existing demand.
        // Resolve this before freezing the fetch batch. New siblings remain hints.
        let prefetch = reads.optional().len();
        self.collect_sibling_reads(&execution, &resume_point, &carried_bufs, &mut reads);
        if let Some(observer) = &self.registration.bindings.evidence_observer
            && let MorselResumePoint::Filter { order, step, .. }
            | MorselResumePoint::DictValues { order, step, .. }
            | MorselResumePoint::DictCodes { order, step, .. } = &resume_point
            && let Some((first, rest)) = reads.required().split_first()
        {
            let event = |id, target| crate::scan::EvidenceEvent::FilterRead {
                id,
                conjunct: order[*step],
                physical_start: execution.morsel.physical_row_range().start,
                target,
            };
            let id = observer.start(|id| event(id, first.target));
            for request in rest {
                observer.emit(event(id, request.target));
            }
        }
        let required_bytes = ReadDependencies::bytes(reads.required());
        execution.record_storage_bytes_read(required_bytes);
        if let Some(first) = reads.required().first()
            && let Some(profile) = self
                .registration
                .scheduler
                .latency_profile(first.target.object)
        {
            self.scheduling.rtt_ns = profile.rtt_ns;
        }

        let priority = if self.is_pioneer(execution.morsel.delivery_row_range().start) {
            FetchPriority::Pioneer
        } else {
            FetchPriority::Normal
        };
        let batch = ReadBatch::stage(
            &mut self.io_session,
            priority,
            reads
                .required()
                .iter()
                .map(|req| (req.target, req.placement(), req.scope_retain())),
        );
        if self.registration.steal_pool.metered {
            batch.track();
        }
        let ahead = (!reads.optional().is_empty()).then(|| {
            ReadAheadLease::stage_with_hints(
                &self.registration.scheduler,
                &mut self.io_session,
                reads.optional(),
                prefetch,
            )
        });
        self.io_dirty = true;
        // A hint has no completion slot but still occupies the proposed
        // transfer window until the required batch can advance.
        let proposed = usize::try_from(ReadDependencies::bytes(&reads.optional()[..prefetch]))
            .unwrap_or(usize::MAX);
        let estimated_bytes = carried_bufs
            .total_bytes()
            .saturating_add(usize::try_from(required_bytes).unwrap_or(usize::MAX))
            .saturating_add(proposed);
        self.push_pending_morsel_reads(
            PendingMorselReads {
                execution,
                resume_point,
                batch: batch.with_hints(ahead),
                carried_bufs,
            },
            estimated_bytes,
        );
        Ok(())
    }

    // Announcements retain bytes already spanned by a coalesced read without
    // issuing standalone reads for columns the filter might eliminate.
    fn collect_sibling_reads(
        &self,
        execution: &MorselExecution,
        resume_point: &MorselResumePoint,
        carried_bufs: &ReadBuffers,
        reads: &mut ReadDependencies,
    ) {
        let (MorselResumePoint::Filter {
            order,
            step,
            active_rows,
        }
        | MorselResumePoint::DictValues {
            order,
            step,
            active_rows,
            ..
        }) = resume_point
        else {
            return;
        };
        let Some(selectivity) = order
            .get(*step)
            .and_then(|&idx| self.registration.bindings.ewma.selectivity_ppm(idx, 0))
        else {
            return;
        };
        let program = self.planner.request.program();
        let mut reqs = Vec::new();

        if selectivity > 0
            && let MorselResumePoint::DictValues {
                ancestor_validities,
                codes_plan,
                ..
            } = resume_point
        {
            let scope = self
                .planner
                .residuals(&execution.satisfaction_by_slot)
                .outstanding(order[*step], active_rows);
            ReadDependencies::collect_optional(&mut reqs, |out| {
                execution.collect_reads(program, codes_plan, &scope, out)?;
                for validity in ancestor_validities {
                    execution.collect_reads(program, validity, &scope, out)?;
                }
                Ok(())
            });
        }
        if selectivity > 500_000 {
            ReadDependencies::collect_optional(&mut reqs, |out| {
                execution.collect_reads_masked(
                    program,
                    &execution.morsel.plan,
                    active_rows,
                    &FieldDemand::payload(program, &execution.morsel),
                    out,
                )
            });
        }
        reads.extend_missing(reqs, carried_bufs);
    }
}
