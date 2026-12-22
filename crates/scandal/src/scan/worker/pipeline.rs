//! Local operations and the ready work they share with the stealable deque.

use vortex_error::VortexResult;

use super::{ExpansionStep, PendingMorselReads, PendingNodeTask, ScanWorker, WorkerTask};
use crate::scan::AccumulatorSet;
use crate::scan::compute::{ComputeTask, ReadyCompute};
use crate::scan::driver::WorkerRegistration;
use crate::scan::scheduling::turn::{MIN_PENDING_BYTES, PipelineOccupancy, WorkerScheduler};
use crate::scan::steal::{DequeSummary, StealableTask};

/// Transfer live operations intact, including read batches, delivery cursors,
/// proofs and grants. Their next poll registers the receiving worker's waker.
#[derive(Debug)]
pub(in crate::scan) struct WorkerHandoff {
    slots: Vec<WorkerTask>,
    queued: Vec<StealableTask>,
    retired_accumulators: Option<AccumulatorSet>,
}

pub(super) struct WorkerPipeline {
    slots: Vec<WorkerTask>,
    ready_io_scratch: Vec<PendingMorselReads>,
}

impl WorkerPipeline {
    pub(super) fn new() -> Self {
        Self {
            slots: Vec::with_capacity(4),
            ready_io_scratch: Vec::new(),
        }
    }

    pub(super) fn local(&self) -> &[WorkerTask] {
        &self.slots
    }

    pub(super) fn pending_evidence(&mut self) -> impl Iterator<Item = &mut super::PendingEvidence> {
        self.slots.iter_mut().filter_map(|slot| match slot {
            WorkerTask::PendingEvidence { pending, .. } => Some(pending),
            _ => None,
        })
    }

    #[inline]
    pub(super) fn push_local(&mut self, task: WorkerTask) {
        self.slots.push(task);
    }

    pub(super) fn clear(&mut self) {
        self.slots.clear();
    }

    #[inline]
    pub(super) fn has_ready_compute(&self) -> bool {
        self.slots.iter().any(|slot| !slot.is_pending())
    }

    pub(super) fn occupancy(
        &self,
        tasks: DequeSummary,
        scheduler: &WorkerScheduler,
        ready_bytes: usize,
    ) -> PipelineOccupancy {
        let mut pipeline = PipelineOccupancy {
            tasks,
            ..PipelineOccupancy::default()
        };
        let tasks = &mut pipeline.tasks;
        // Only pending morsel reads represent compressed input. Ready tasks
        // carry the same weight whether local or offered to peers.
        let payload = tasks.pending_bytes;
        for slot in &self.slots {
            if slot.is_pending() {
                pipeline.pending_expansions += usize::from(slot.counts_as_pending_expansion());
                pipeline.pending_metadata_loads += usize::from(matches!(
                    slot,
                    WorkerTask::PendingNodeTask {
                        pending: PendingNodeTask::Lazy {
                            step: ExpansionStep::RequiredMetadata
                                | ExpansionStep::SpeculativeMetadata,
                            ..
                        },
                        ..
                    }
                ));
                tasks.pending_count += 1;
                tasks.pending_bytes = tasks
                    .pending_bytes
                    .saturating_add(slot.estimated_bytes().max(MIN_PENDING_BYTES));
            } else {
                tasks.ready_count += 1;
                tasks.ready_bytes = tasks.ready_bytes.saturating_add(slot.estimated_bytes());
                if slot.is_ready_unlock() {
                    tasks.has_ready_unlock = true;
                } else {
                    tasks.has_ready_emit = true;
                }
            }
        }
        pipeline.decoded_overhead = scheduler
            .decoded_overhead(payload)
            .saturating_add(ready_bytes);
        pipeline
    }

    /// Picks the highest-priority [`ReadyCompute`] across `self.slots` and `registration.deque`:
    /// 1. `unlocks_io == true` first (lowest `delivery_row_start`) so dependent I/O waves launch before
    ///    entering a terminal `Project` decode.
    /// 2. Earliest `EmitBatch` (lowest `delivery_row_start`) so `OrderBuffer` / `Pioneer` advances first.
    fn pick_ready_compute(&mut self, registration: &WorkerRegistration) -> Option<ReadyCompute> {
        let mut best_idx: Option<usize> = None;
        let mut best_key: (u8, u64) = (u8::MAX, u64::MAX);
        for (idx, slot) in self.slots.iter().enumerate() {
            // Format requests stay with their suspended owner through handoff.
            // Its existing slot holds all retained-input and expansion charges.
            if let Some(job) = slot.take_format_job() {
                return Some(ReadyCompute::format(
                    job,
                    registration.request.session().clone(),
                ));
            }
            if let WorkerTask::ReadyCompute { work, .. } = slot {
                // Drain paired states before admitting more terminal partials.
                if matches!(work.task, ComputeTask::Merge(_)) {
                    best_idx = Some(idx);
                    best_key = (0, 0);
                    break;
                }
                let key = (u8::from(!work.unlocks_io()), work.delivery_row_start());
                if best_idx.is_none() || key < best_key {
                    best_idx = Some(idx);
                    best_key = key;
                }
            }
        }
        if let Some(work) = registration
            .deque
            .pop_best_ready_compute(best_idx.map(|_| best_key))
        {
            return Some(work);
        }
        let idx = best_idx?;
        match self.slots.swap_remove(idx) {
            WorkerTask::ReadyCompute { work, .. } => Some(work),
            other => {
                self.slots.push(other);
                None
            }
        }
    }
}

impl ScanWorker {
    pub(super) fn pick_ready_compute(&mut self) -> Option<ReadyCompute> {
        self.pipeline.pick_ready_compute(&self.registration)
    }

    pub(super) fn accept_handoff(&mut self, mut handoff: WorkerHandoff) {
        self.pipeline.slots.append(&mut handoff.slots);
        for task in handoff.queued {
            self.registration.deque.push_back(task);
        }
        if let Some(partial) = handoff.retired_accumulators {
            self.accept_partial(partial);
        }
    }

    pub(super) fn return_pending_work(&mut self) -> bool {
        let slots = std::mem::take(&mut self.pipeline.slots);
        let queued = self.registration.deque.drain_all();
        let retired_accumulators = self.retire_partial();
        if !slots.is_empty() || !queued.is_empty() || retired_accumulators.is_some() {
            self.registration.frontier.return_pending(WorkerHandoff {
                slots,
                queued,
                retired_accumulators,
            });
            return true;
        }
        false
    }

    #[inline]
    pub(super) fn push_ready_compute(&mut self, work: ReadyCompute, estimated_bytes: usize) {
        if self.pipeline.slots.is_empty() {
            self.pipeline.slots.push(WorkerTask::ReadyCompute {
                work,
                estimated_bytes,
            });
        } else {
            self.registration
                .deque
                .push_back(StealableTask::ReadyCompute {
                    work,
                    estimated_bytes,
                });
        }
    }

    #[inline]
    pub(super) fn push_pending_morsel_reads(
        &mut self,
        pending: PendingMorselReads,
        estimated_bytes: usize,
    ) {
        if estimated_bytes > 0 {
            self.scheduling.saw_payload = true;
        }
        self.registration
            .deque
            .push_back(StealableTask::PendingMorselReads {
                pool_wake: None,
                pending: Box::new(pending),
                estimated_bytes,
            });
    }

    #[inline]
    pub(super) fn has_ready_unlock(&self) -> bool {
        self.pipeline.slots.iter().any(WorkerTask::is_ready_unlock)
            || self.registration.deque.summary().has_ready_unlock
    }

    /// Poll local dependencies and claim completed reads from the deque.
    /// Returns `true` if at least one slot transitioned or completed.
    pub(super) fn poll_slots(&mut self) -> VortexResult<bool> {
        let mut progressed = false;
        // Leave surplus successes in their original slots while compute
        // is ready. A thief may consume them, or pressure may reclaim them.
        let claim = !self.registration.steal_pool.metered
            || (!self.pipeline.has_ready_compute()
                && self.registration.deque.summary().ready_count == 0);
        // Preserve the allocation on the common synchronous path. The stealable
        // deque still needs polling even when local compute is already ready.
        let slots = match self.pipeline.slots.as_slice() {
            [] | [WorkerTask::ReadyCompute { .. }] => Vec::new(),
            _ => std::mem::take(&mut self.pipeline.slots),
        };
        let mut iter = slots.into_iter();
        while let Some(slot) = iter.next() {
            match slot {
                WorkerTask::AwaitHead(page) => {
                    if !self
                        .registration
                        .output
                        .order_buffer()
                        .is_some_and(|buffer| {
                            buffer
                                .await_head(page.execution.morsel.delivery_row_range().start, true)
                        })
                    {
                        self.resume_unnest_page(*page)?;
                        progressed = true;
                    } else {
                        self.pipeline.slots.push(WorkerTask::AwaitHead(page));
                    }
                }
                ready @ WorkerTask::ReadyCompute { .. } => {
                    self.pipeline.slots.push(ready);
                }
                WorkerTask::PendingEvidence {
                    pending,
                    estimated_bytes,
                } => match self.poll_pending_evidence_slot(pending, estimated_bytes) {
                    Ok(did_progress) => progressed |= did_progress,
                    Err(e) => {
                        self.pipeline.slots.extend(iter);
                        return Err(e);
                    }
                },
                WorkerTask::PendingNodeTask {
                    pending,
                    estimated_bytes,
                } => match self.poll_pending_node_slot(pending, estimated_bytes) {
                    Ok(did_progress) => progressed |= did_progress,
                    Err(e) => {
                        self.pipeline.slots.extend(iter);
                        return Err(e);
                    }
                },
                WorkerTask::PendingKv {
                    pending,
                    estimated_bytes,
                } => match self.poll_pending_kv_slot(pending, estimated_bytes) {
                    Ok(did_progress) => progressed |= did_progress,
                    Err(e) => {
                        self.pipeline.slots.extend(iter);
                        return Err(e);
                    }
                },
            }
            if self.partial_window().is_some() && !self.ready_batches.is_empty() {
                self.pipeline.slots.extend(iter);
                return Ok(true);
            }
        }

        if claim && !self.registration.deque.is_empty() {
            let mut ready_io = std::mem::take(&mut self.pipeline.ready_io_scratch);
            ready_io.clear();
            self.registration.deque.drain_ready_io(&mut ready_io);
            let res = ready_io.drain(..).try_for_each(|pending| {
                progressed = true;
                self.complete_pending_morsel_reads(pending)
            });
            ready_io.clear();
            if ready_io.capacity() > 64 {
                ready_io = Vec::new();
            }
            self.pipeline.ready_io_scratch = ready_io;
            res?;
        }
        Ok(progressed)
    }
}
