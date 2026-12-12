//! Prepare lease read batches, speculative list reads and coalescing hints.

use super::*;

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
        let headroom_bytes = self.scheduler.prefetch_headroom_bytes() as u64;
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();
        let mut used_headroom = 0_u64;
        for cand in candidates {
            let mut deduped: Vec<IoRequest> = Vec::new();
            for req in cand.reqs {
                if bufs.satisfies_request(&req) {
                    continue;
                }
                let placement = req.placement();
                if let Some(existing) = missing
                    .iter_mut()
                    .chain(deduped.iter_mut())
                    .find(|r| r.target == req.target && r.placement() == placement)
                {
                    if req.alignment() > existing.alignment() {
                        *existing = existing.with_alignment(req.alignment());
                    }
                    if req.scope_retain() && !existing.scope_retain() {
                        *existing = existing.with_scope_retain(true);
                    }
                    continue;
                }
                deduped.push(req);
            }
            if deduped.is_empty() {
                continue;
            }
            let elem_bytes: u64 = deduped
                .iter()
                .map(|r| r.target.read.len() as u64)
                .fold(0_u64, u64::saturating_add);
            let obj_id = deduped[0].target.object;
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
                missing.extend(deduped);
            }
        }
        Ok(())
    }

    pub(super) fn submit_io(
        &mut self,
        mut state: LeaseState,
        phase: LeasePhase,
        reqs: Vec<IoRequest>,
        carried_bufs: ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let mut deduped: Vec<(ReadTarget, MemoryPlacement, bool)> = Vec::with_capacity(reqs.len());
        for r in reqs {
            let placement = r.placement();
            let retain = r.scope_retain();
            if let Some(existing) = deduped
                .iter_mut()
                .find(|(t, p, _)| *t == r.target && *p == placement)
            {
                if r.alignment() > existing.0.read.alignment() {
                    existing.0 = existing.0.with_alignment(r.alignment());
                }
                existing.2 |= retain;
            } else {
                deduped.push((r.target, placement, retain));
            }
        }
        let mut req_bytes = 0usize;
        let mut targets = Vec::with_capacity(deduped.len());
        let mut builder = ReadBatchBuilder::with_capacity(deduped.len());
        for (target, placement, retain) in deduped {
            req_bytes = req_bytes.saturating_add(target.read.len());
            targets.push((target, placement));
            builder.add_fetch_placed_opts(target, placement, retain);
        }
        state.record_storage_bytes_read(u64::try_from(req_bytes).unwrap_or(u64::MAX));
        if let Some((first_target, _)) = targets.first()
            && let Some(spec) = self.scheduler.registration(first_target.object)
        {
            self.last_coalesce_max_size = Some(
                spec.coalesce
                    .map_or(0, |cfg| usize::try_from(cfg.max_size).unwrap_or(usize::MAX)),
            );
            self.last_object_rtt_ns = spec.latency_profile().rtt_ns;
        }

        self.announce_sibling_reads(&state, &phase, &carried_bufs, &targets);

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
        targets: &[(ReadTarget, MemoryPlacement)],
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
        let mut announce = |req: IoRequest| {
            let placement = req.placement();
            if !carried_bufs.satisfies_request(&req) && !targets.contains(&(req.target, placement))
            {
                let _ = self
                    .io_session
                    .submit_placed(req.target, IoIntent::Announce, placement);
            }
        };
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
            for req in reqs.drain(..) {
                announce(req);
            }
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
            for req in reqs {
                announce(req);
            }
        }
    }
}
