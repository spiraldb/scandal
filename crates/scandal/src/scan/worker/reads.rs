//! Prepare lease read batches, speculative list reads and coalescing hints.

#[cfg(test)]
mod tests;

use super::*;
pub(super) use crate::io::ReadDependencies;
use crate::io::scheduler::ReadAhead;
use crate::scan::planner::fields::FieldDemand;

impl Worker {
    pub(super) fn maybe_append_speculative_list_reads(
        &self,
        state: &LeaseState,
        needed_cols: &ColMask,
        bufs: &ReadBuffers,
        reads: &mut ReadDependencies,
    ) {
        if self.planner.request.blueprint().is_unnest()
            || self.late_mat_gate.mode == crate::kernel::LateMaterializationMode::AlwaysLate
        {
            return;
        }
        let headroom_bytes = self.shared.scheduler.prefetch_headroom_bytes() as u64;
        if headroom_bytes == 0 {
            return;
        }
        let mut candidates = Vec::new();
        if state
            .collect_speculative_list_candidates(
                self.planner.request.blueprint(),
                &state.lease.plan,
                &state.lease.live_rows,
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
            reads.extend_missing(cand.reqs, bufs);
            let added = &reads.requests()[start..];
            let Some(first) = added.first() else {
                continue;
            };
            let elem_bytes = ReadDependencies::bytes(added);
            let obj_id = first.target.object;
            let profile = self
                .shared
                .scheduler
                .latency_profile(obj_id)
                .unwrap_or_else(crate::kernel::ObjectLatencyProfile::in_memory);
            let rem_headroom = headroom_bytes.saturating_sub(used_headroom);
            let decision = self.late_mat_gate.evaluate_list_elements_prefetch(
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
        mut state: LeaseState,
        phase: LeasePhase,
        mut reads: ReadDependencies,
        carried_bufs: ReadBuffers,
    ) -> VortexResult<()> {
        // A sibling can require a stronger alignment for an existing demand.
        // Resolve this before freezing the fetch batch. New siblings remain hints.
        self.announce_sibling_reads(&state, &phase, &carried_bufs, &mut reads);
        let required_bytes = ReadDependencies::bytes(reads.required());
        state.record_storage_bytes_read(required_bytes);
        if let Some(first) = reads.required().first()
            && let Some(spec) = self.shared.scheduler.registration(first.target.object)
        {
            self.scheduling.coalesce_bytes = Some(
                spec.coalesce
                    .map_or(0, |cfg| usize::try_from(cfg.max_size).unwrap_or(usize::MAX)),
            );
            self.scheduling.rtt_ns = spec.latency_profile().rtt_ns;
        }

        let priority = if self.is_pioneer(state.lease.row_range().start) {
            Priority::Pioneer
        } else {
            Priority::Demand
        };
        let batch = ReadBatch::stage(
            &mut self.io_session,
            priority,
            reads
                .required()
                .iter()
                .map(|req| (req.target, req.placement(), req.scope_retain())),
        );
        let ahead = (!reads.optional().is_empty()).then(|| {
            ReadAhead::stage(
                &self.shared.scheduler,
                &mut self.io_session,
                reads.optional(),
            )
        });
        self.io_dirty = true;
        // A hint has no completion slot but still occupies the proposed
        // transfer window until the required batch can advance.
        let proposed =
            usize::try_from(ReadDependencies::bytes(reads.optional())).unwrap_or(usize::MAX);
        let est_bytes = carried_bufs
            .total_bytes()
            .saturating_add(usize::try_from(required_bytes).unwrap_or(usize::MAX))
            .saturating_add(proposed);
        self.push_pending_io(
            PendingIo {
                state,
                phase,
                batch,
                ahead,
                required: reads.into_required(),
                carried_bufs,
            },
            est_bytes,
        );
        Ok(())
    }

    // Announcements retain bytes already spanned by a coalesced read without
    // issuing standalone reads for columns the filter might eliminate.
    fn announce_sibling_reads(
        &mut self,
        state: &LeaseState,
        phase: &LeasePhase,
        carried_bufs: &ReadBuffers,
        reads: &mut ReadDependencies,
    ) {
        let (LeasePhase::Filter {
            order,
            step,
            active_rows,
        }
        | LeasePhase::DictValues {
            order,
            step,
            active_rows,
            ..
        }) = phase
        else {
            return;
        };
        let Some(selectivity) = order
            .get(*step)
            .and_then(|&idx| self.shared.bindings.ewma.selectivity_ppm(idx, 0))
        else {
            return;
        };
        let blueprint = self.planner.request.blueprint();
        let mut reqs = Vec::new();
        let demand_count = reads.requests().len();
        if selectivity > 0
            && let LeasePhase::DictValues {
                ancestor_validities,
                codes_plan,
                ..
            } = phase
        {
            ReadDependencies::collect_optional(&mut reqs, |out| {
                state.collect_reads(blueprint, codes_plan, active_rows, out)?;
                for validity in ancestor_validities {
                    state.collect_reads(blueprint, validity, active_rows, out)?;
                }
                Ok(())
            });
        }
        if selectivity > 500_000 {
            ReadDependencies::collect_optional(&mut reqs, |out| {
                state.collect_reads_masked(
                    blueprint,
                    &state.lease.plan,
                    active_rows,
                    &FieldDemand::payload(blueprint, &state.lease),
                    out,
                )
            });
        }
        reads.extend_missing(reqs, carried_bufs);
        for req in &reads.requests()[demand_count..] {
            let _ = self
                .io_session
                .submit_placed(req.target, IoIntent::Announce, req.placement());
        }
        reads.truncate(demand_count);
    }
}
