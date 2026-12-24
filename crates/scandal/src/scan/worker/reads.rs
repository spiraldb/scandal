//! Prepare morsel read batches, optional dependencies and coalescing hints.

#[cfg(test)]
mod tests;

use super::*;
pub(super) use crate::io::ReadDependencies;
use crate::io::scheduler::ReadAheadLease;
use crate::kernel::LateMaterializationMode;
use crate::scan::compute::ReadCandidate;

impl ScanWorker {
    pub(super) fn append_candidates(
        &self,
        candidates: Vec<ReadCandidate>,
        buffers: &ReadBuffers,
        reads: &mut ReadDependencies,
        selectivity_ppm: u64,
    ) {
        if candidates.is_empty() {
            return;
        }
        let headroom_bytes = self.registration.scheduler.prefetch_headroom_bytes() as u64;
        if headroom_bytes == 0 {
            return;
        }
        let pipelined_morsels = self.estimate_pipelined_wave_morsels();
        let gate = self.registration.options.late_mat_gate;
        let budget = match gate.mode {
            LateMaterializationMode::AlwaysLate => return,
            LateMaterializationMode::Adaptive => headroom_bytes.min(gate.max_fused_payload_bytes),
            LateMaterializationMode::AlwaysFuseSingleRtt => headroom_bytes,
        };
        let mut admitted = ReadDependencies::bytes(reads.optional());
        for candidate in candidates {
            let start = reads.requests().len();
            let list = match candidate {
                ReadCandidate::Conditional(target) => {
                    reads.extend_missing(
                        [IoRequest::new(
                            target,
                            IoIntent::Fetch(FetchPriority::Normal),
                        )],
                        buffers,
                    );
                    None
                }
                ReadCandidate::List {
                    reqs,
                    live_rows_len,
                    list_row_count,
                    single_segment_elements,
                } => {
                    reads.extend_missing(reqs, buffers);
                    let live = (u128::from(live_rows_len) * u128::from(selectivity_ppm) / 1_000_000)
                        as u64;
                    Some((
                        live.max(1).min(list_row_count.max(1)),
                        list_row_count,
                        single_segment_elements,
                    ))
                }
            };
            let added = &reads.requests()[start..];
            let Some(first) = added.first() else { continue };
            let bytes = ReadDependencies::bytes(added);
            let wave_bytes = admitted.saturating_add(bytes);
            let profile = self
                .registration
                .scheduler
                .latency_profile(first.target.object)
                .unwrap_or_else(ObjectLatencyProfile::in_memory);
            let decision = match list {
                Some((live, rows, single)) => gate.evaluate_list_elements_prefetch(
                    profile,
                    bytes,
                    live,
                    rows,
                    single,
                    budget.saturating_sub(admitted),
                    pipelined_morsels,
                ),
                // All conditional inputs compete for one saved round trip.
                // With no measured probability, charge the full optional wave.
                None => {
                    gate.evaluate_pipelined(profile, wave_bytes, 1, 0, budget, pipelined_morsels)
                }
            };
            if decision.should_fuse() {
                admitted = wave_bytes;
            } else {
                reads.truncate(start);
            }
        }
    }

    pub(super) fn submit_io(
        &mut self,
        execution: MorselExecution,
        resume_point: MorselContinuation,
        reads: ReadDependencies,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        self.submit_with_hints(execution, resume_point, reads, buffers, Vec::new())
    }

    pub(super) fn submit_with_hints(
        &mut self,
        mut execution: MorselExecution,
        mut resume_point: MorselContinuation,
        mut reads: ReadDependencies,
        carried_bufs: ReadBuffers,
        hints: Vec<IoRequest>,
    ) -> VortexResult<()> {
        // Filter inputs can have their own follow-up even on a terminal
        // predicate. Price it against any payload already admitted for this wave.
        if let MorselContinuation::Filter(FilterContinuation::Fields { binding, .. }) =
            &mut resume_point
            && !binding.candidates.is_empty()
        {
            self.append_candidates(
                std::mem::take(&mut binding.candidates),
                &carried_bufs,
                &mut reads,
                1_000_000,
            );
        }
        // A sibling can require a stronger alignment for an existing demand.
        // Resolve this before freezing the fetch batch. New siblings remain hints.
        let prefetch = reads.optional().len();
        reads.extend_missing(hints, &carried_bufs);
        if let Some(observer) = &self.registration.bindings.evidence_observer
            && let MorselContinuation::Filter(filter) = &resume_point
            && let Some((first, rest)) = reads.required().split_first()
        {
            let event = |id, target| crate::scan::EvidenceEvent::FilterRead {
                id,
                conjunct: filter.filter_cursor().current(),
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
        let batch = if let Some(owner_scope) = execution
            .morsel
            .subtree_context
            .resources
            .owner_io_scope
            .clone()
        {
            let mut owner_session = owner_scope.session();
            let batch = ReadBatch::stage(
                &mut owner_session,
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
                    &mut owner_session,
                    reads.optional(),
                    prefetch,
                )
            });
            // Attach hints while `owner_session` still has exclusive access to
            // the staged batch, before `flush()` publishes or settles it.
            let batch = batch.with_hints(ahead);
            owner_scope.flush(&mut owner_session);
            batch
        } else {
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
            batch.with_hints(ahead)
        };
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
                batch,
                carried_bufs,
            },
            estimated_bytes,
        );
        Ok(())
    }
}
