//! Prepare lease read batches, speculative list reads and coalescing hints.

mod batch;
#[cfg(test)]
mod tests;

use super::*;
pub(super) use batch::ReadDependencies;

impl Worker {
    pub(super) fn maybe_append_speculative_list_reads(
        &self,
        state: &LeaseState,
        needed_cols: &ColMask,
        bufs: &ReadBuffers,
        missing: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        if self.planner.request.blueprint.is_unnest()
            || self.late_mat_gate.mode == crate::kernel::LateMaterializationMode::AlwaysLate
        {
            return Ok(());
        }
        let headroom_bytes = self.scheduler.prefetch_headroom_bytes() as u64;
        if headroom_bytes == 0 {
            return Ok(());
        }
        let mut candidates = Vec::new();
        state.collect_speculative_list_candidates(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            needed_cols,
            &mut candidates,
        )?;
        if candidates.is_empty() {
            return Ok(());
        }
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();
        let mut used_headroom = 0_u64;
        let mut reads = ReadDependencies::new(missing);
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
        Ok(())
    }

    pub(super) fn submit_io(
        &mut self,
        mut state: LeaseState,
        phase: LeasePhase,
        mut reqs: Vec<IoRequest>,
        carried_bufs: ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let mut reads = ReadDependencies::new(&mut reqs);
        // A sibling can require a stronger alignment for an existing demand.
        // Resolve this before freezing the fetch batch. New siblings remain hints.
        let demand_count = reads.requests().len();
        self.announce_sibling_reads(&state, &phase, &carried_bufs, &mut reads);
        let deduped = &reads.requests()[..demand_count];
        let mut req_bytes = 0usize;
        let mut targets = Vec::with_capacity(deduped.len());
        let mut builder = ReadBatchBuilder::with_capacity(deduped.len());
        for req in deduped {
            let target = req.target;
            let placement = req.placement();
            req_bytes = req_bytes.saturating_add(target.read.len());
            targets.push((target, placement));
            builder.add_fetch_placed_opts(target, placement, req.scope_retain());
        }
        state.record_storage_bytes_read(u64::try_from(req_bytes).unwrap_or(u64::MAX));
        if let Some((first_target, _)) = targets.first()
            && let Some(spec) = self.scheduler.registration(first_target.object)
        {
            self.scheduling.coalesce_bytes = Some(
                spec.coalesce
                    .map_or(0, |cfg| usize::try_from(cfg.max_size).unwrap_or(usize::MAX)),
            );
            self.scheduling.rtt_ns = spec.latency_profile().rtt_ns;
        }

        let priority = if self.is_pioneer(state.lease.row_range.start) {
            Priority::Pioneer
        } else if is_lookahead {
            Priority::Prefetch
        } else {
            Priority::Demand
        };
        let batch = builder.submit_into(&mut self.io_session, priority);
        self.io_dirty = true;
        let est_bytes = carried_bufs.total_bytes().saturating_add(req_bytes);
        self.push_pending_io(
            PendingIo {
                state,
                phase,
                batch,
                targets,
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
        reads: &mut ReadDependencies<'_>,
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
            .and_then(|&idx| self.bindings.ewma.selectivity_ppm(idx, 0))
        else {
            return;
        };
        let blueprint = &self.planner.request.blueprint;
        let mut reqs = Vec::new();
        let demand_count = reads.requests().len();
        if selectivity > 0
            && let LeasePhase::DictValues {
                ancestor_validities,
                codes_plan,
                ..
            } = phase
            && state
                .collect_reads(blueprint, codes_plan, active_rows, &mut reqs)
                .is_ok()
        {
            for validity in ancestor_validities {
                let _ = state.collect_reads(blueprint, validity, active_rows, &mut reqs);
            }
            reads.extend_missing(mem::take(&mut reqs), carried_bufs);
        }
        if selectivity > 500_000
            && state
                .collect_reads_masked(
                    blueprint,
                    &state.lease.plan,
                    active_rows,
                    blueprint.masks.decode_cols(blueprint.is_aggregate()),
                    &mut reqs,
                )
                .is_ok()
        {
            reads.extend_missing(reqs, carried_bufs);
        }
        for req in &reads.requests()[demand_count..] {
            let _ = self
                .io_session
                .submit_placed(req.target, IoIntent::Announce, req.placement());
        }
    }
}
