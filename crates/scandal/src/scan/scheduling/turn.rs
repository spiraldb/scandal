//! A turn considers the next contribution from each source. No child is
//! materialized or removed from the frontier until its proposal is admitted.
//! A failed claim leaves other sources eligible. A new completion changes
//! the next decision, without accumulating plans for the undiscovered tail.

#[cfg(test)]
mod tests;

use self::SchedulingPurpose::{Demand, FirstReady, Metadata, Overlap};
use self::WorkSource::{Discovery, OrderedPrefix, Partition, ReadySubtree, SharedRun};
use crate::kernel::ObjectLatencyProfile;
use crate::kernel::admission::{DiscoveryLimit, DiscoveryLimits};
use crate::scan::planner::traversal::{Feedback, SubtreeStep, TraversalConstraints};
use crate::scan::steal::DequeSummary;

pub(in crate::scan) const MIN_PENDING_BYTES: usize = 4096;

// Bound the number of small payloads independently of bytes. Logical reads can
// coalesce, so only the physical scheduler spends object or transport slots.
pub(in crate::scan) const MAX_PIPELINED_TASKS: usize = 128;

// These are per-worker payload counts. A small estimate for the previous
// chunk cannot guarantee that its successor will also be small.
const REMOTE_CHUNK_WINDOW: usize = 8;
const LOCAL_FILTER_WINDOW: usize = 4;

/// Which obligation was advanced by the most recent successful claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkSource {
    OrderedPrefix,
    ReadySubtree,
    Partition,
    Discovery,
    SharedRun,
}

/// Why the scheduler returned control to execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchedulingStopReason {
    NoCandidate,
    /// The worker reached its pending-open target or the scan ran out of expansion permits.
    ExpansionCapacity,
    OrderedHead,
    ReductionOrder,
    ReadyCompute,
    Memory,
    Window,
    FairShare,
    AwaitFeedback,
    PublishReads,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum SchedulingPurpose {
    /// Always leave a path to make progress without an optional update.
    Demand,
    /// Advance a discovered subtree while the other footers are outstanding.
    FirstReady,
    /// Open metadata, but do not commit the subtree to a payload read.
    Metadata,
    /// Start another contribution to overlap I/O and CPU.
    Overlap,
}

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::scan) struct PipelineOccupancy {
    pub tasks: DequeSummary,
    /// Includes cache lookups that can lead to a lazy open.
    pub pending_expansions: usize,
    /// Subset of pending opens for metadata or prefetch.
    pub pending_metadata_loads: usize,
    /// Local output waiting on delivery plus estimated expansion of outstanding payloads.
    pub decoded_overhead: usize,
}

impl PipelineOccupancy {
    pub fn idle(self) -> bool {
        self.tasks.pending_count == 0 && self.tasks.ready_count == 0
    }

    fn waiting_only_for(self, count: usize) -> bool {
        count > 0 && self.tasks.pending_count == count && self.tasks.ready_count == 0
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::scan) struct WorkerCapacity {
    pub headroom_bytes: usize,
    pub fair_share_bytes: usize,
    pub expansion_slots: usize,
    pub max_decoded_lookahead_bytes: Option<usize>,
}

/// A turn grants payload and expansion capacity separately. A rejected
/// payload still leaves a possible metadata offer for the same subtree.
#[derive(Clone, Copy, Debug)]
pub(in crate::scan) struct SchedulingDecision {
    demand: TraversalConstraints,
    pub overlap_chunks: bool,
    payload: Result<SchedulingPurpose, SchedulingStopReason>,
    pub expansion: Result<(), SchedulingStopReason>,
}

impl SchedulingDecision {
    fn demand(demand: TraversalConstraints) -> Self {
        Self {
            demand,
            overlap_chunks: false,
            payload: Ok(Demand),
            expansion: Ok(()),
        }
    }

    pub fn sources(self) -> &'static [WorkSource] {
        if self.demand.prefix {
            &[OrderedPrefix]
        } else {
            match self.payload {
                Ok(Demand) => &[ReadySubtree, Partition, Discovery, SharedRun],
                Ok(FirstReady) => &[ReadySubtree, Partition, Discovery],
                Ok(_) => &[ReadySubtree, Discovery, Partition],
                Err(_) => &[Discovery],
            }
        }
    }

    /// A worker can inherit later pending reads while the earliest
    /// continuation is ready. Only that head may cross a closed window.
    fn pioneer(demand: TraversalConstraints, stop: SchedulingStopReason) -> Self {
        debug_assert!(demand.prefix);
        Self {
            demand,
            overlap_chunks: false,
            payload: Err(stop),
            expansion: Err(stop),
        }
    }

    fn has_open_slot(self) -> bool {
        self.expansion != Err(SchedulingStopReason::ExpansionCapacity)
    }

    pub fn fallback(self) -> SchedulingStopReason {
        self.payload
            .err()
            .unwrap_or(SchedulingStopReason::NoCandidate)
    }

    /// Price feedback only where it can avoid a commitment. An idle
    /// pipeline never waits for a threshold that may never arrive.
    pub fn purpose(self, source: WorkSource) -> Result<SchedulingPurpose, SchedulingStopReason> {
        if source == Discovery
            && (self.payload.is_err()
                || (self.payload != Ok(Demand) && self.demand.feedback != Feedback::None))
        {
            return self
                .expansion
                .map(|()| Metadata)
                .map_err(|reason| self.payload.err().unwrap_or(reason));
        }
        if source == Discovery && !self.has_open_slot() {
            return Err(SchedulingStopReason::ExpansionCapacity);
        }
        self.payload
    }

    /// A ready payload can use the remote chunk window once a bound
    /// can prune it. Keep the usual recheck policy during initial
    /// feedback, while local work remains, and for metadata opens.
    pub fn admits_ready(
        self,
        step: SubtreeStep,
        slots_empty: bool,
    ) -> Result<(), SchedulingStopReason> {
        if step == SubtreeStep::RecheckRows
            && slots_empty
            && self.overlap_chunks
            && self.demand.feedback == Feedback::BoundPredicate
            && self.has_open_slot()
        {
            return self.admits(SubtreeStep::Chunk);
        }
        self.admits(step)
    }

    pub fn admits(self, step: SubtreeStep) -> Result<(), SchedulingStopReason> {
        match self.payload? {
            Demand => Ok(()),
            _ if step == SubtreeStep::RetryOpen => Err(SchedulingStopReason::AwaitFeedback),
            _ if !self.has_open_slot()
                && matches!(step, SubtreeStep::Expand | SubtreeStep::Chunk) =>
            {
                Err(SchedulingStopReason::ExpansionCapacity)
            }
            Overlap
                if self
                    .demand
                    .feedback
                    .wait_for_update(step, self.overlap_chunks) =>
            {
                Err(SchedulingStopReason::AwaitFeedback)
            }
            _ => Ok(()),
        }
    }

    pub fn prefer_local(self, remaining: usize) -> bool {
        self.demand.limited || remaining > 1
    }
}

impl SchedulingPurpose {
    pub fn lookahead(self) -> bool {
        self != Demand
    }
}

#[derive(Default, Debug)]
pub(in crate::scan) struct WorkerScheduler {
    pub last_source: Option<WorkSource>,
    pub stop_reason: Option<SchedulingStopReason>,
    pub rtt_ns: u64,
    pub saw_payload: bool,
    // Extra decoded bytes per input byte in units of 1/256. Zero means no expansion.
    expansion: u64,
}

impl WorkerScheduler {
    // This is a local estimate for scheduling optional work. Actual byte permits
    // stay with their owners. Resident output cannot train a storage ratio.
    pub fn observe_payload(&mut self, stored: u64, decoded: impl FnOnce() -> u64) {
        if stored == 0 {
            return;
        }
        let extra = decoded().saturating_sub(stored);
        let sample = (extra.saturating_mul(256) / stored).min(63 * 256);
        self.expansion = (3 * self.expansion + sample) / 4;
    }

    pub fn decoded_overhead(&self, payload: usize) -> usize {
        let bytes = (payload as u128 * u128::from(self.expansion)).div_ceil(256);
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }

    pub fn begin(&mut self, pipeline: PipelineOccupancy) -> SchedulingTurn {
        self.stop_reason = None;
        SchedulingTurn {
            pending_at_entry: pipeline.tasks.pending_count > 0,
            claims: pipeline
                .tasks
                .pending_count
                .saturating_add(pipeline.tasks.ready_count)
                .saturating_sub(1),
            no_io: 0,
        }
    }

    pub fn offered(
        &mut self,
        turn: &mut SchedulingTurn,
        source: WorkSource,
        before: PipelineOccupancy,
        after: PipelineOccupancy,
    ) {
        self.last_source = Some(source);
        if before.idle() {
            return;
        }
        turn.claims += 1;
        if after.tasks.pending_count <= before.tasks.pending_count {
            turn.no_io += 1;
        }
    }

    /// Missing information is priced only for the action it can affect.
    /// Discovery has a separate, bounded allowance even when a row limit
    /// makes the initial payload target zero.
    pub fn choose(
        &self,
        turn: &SchedulingTurn,
        pipeline: PipelineOccupancy,
        demand: TraversalConstraints,
        capacity: impl FnOnce() -> WorkerCapacity,
        cold_filter: impl FnOnce() -> bool,
    ) -> Result<SchedulingDecision, SchedulingStopReason> {
        if pipeline.idle() {
            return Ok(SchedulingDecision::demand(demand));
        }
        match self.choose_lookahead(turn, pipeline, demand, capacity(), cold_filter) {
            Err(reason @ (SchedulingStopReason::Window | SchedulingStopReason::Memory))
                if demand.prefix && pipeline.tasks.ready_count == 0 =>
            {
                Ok(SchedulingDecision::pioneer(demand, reason))
            }
            result => result,
        }
    }

    fn choose_lookahead(
        &self,
        turn: &SchedulingTurn,
        pipeline: PipelineOccupancy,
        demand: TraversalConstraints,
        capacity: WorkerCapacity,
        cold_filter: impl FnOnce() -> bool,
    ) -> Result<SchedulingDecision, SchedulingStopReason> {
        // A checked prefix must consume the earlier input before a later
        // one can contribute. Positional selectors can retire independently.
        if demand.ordered_reduction && !pipeline.idle() {
            return Err(SchedulingStopReason::ReductionOrder);
        }
        let tasks = pipeline.tasks;
        let retained_bytes = tasks.pending_bytes.saturating_add(tasks.ready_bytes);
        if tasks.has_ready_unlock
            || (tasks.has_ready_emit
                && (turn.pending_at_entry || retained_bytes == 0 || turn.no_io > 0))
        {
            return Err(SchedulingStopReason::ReadyCompute);
        }
        let fair_share_bytes = capacity.fair_share_bytes;
        let expansion = DiscoveryLimits::new(capacity.expansion_slots, fair_share_bytes)
            .check(
                pipeline.pending_expansions,
                retained_bytes,
                MIN_PENDING_BYTES,
            )
            .map_err(|limit| match limit {
                DiscoveryLimit::ExpansionSlots => SchedulingStopReason::ExpansionCapacity,
                DiscoveryLimit::Bytes => SchedulingStopReason::Memory,
            });
        // An open cannot make progress on behalf of an unrelated ready
        // subtree. A expansion permit gates the next open, never that subtree's demand.
        let waiting = if demand.feedback == Feedback::None && capacity.expansion_slots > 1 {
            pipeline.pending_expansions
        } else {
            pipeline.pending_metadata_loads
        };
        if pipeline.waiting_only_for(waiting) {
            return Ok(SchedulingDecision {
                demand,
                overlap_chunks: false,
                expansion,
                payload: Ok(FirstReady),
            });
        }
        let effective_retained = retained_bytes.saturating_add(pipeline.decoded_overhead);
        if fair_share_bytes == 0
            || capacity
                .max_decoded_lookahead_bytes
                .is_some_and(|cap| effective_retained >= cap)
            || (effective_retained >= fair_share_bytes
                && !(tasks.has_ready_emit
                    && tasks.pending_count == 0
                    && effective_retained < capacity.headroom_bytes))
        {
            return Err(SchedulingStopReason::Memory);
        }
        let payload = self.payload_window(pipeline, demand, cold_filter);
        if let Err(stop) = payload
            && (demand.prefix || expansion.is_err() || tasks.ready_count != 0)
        {
            return Err(stop);
        }
        Ok(SchedulingDecision {
            demand,
            // Until the bound arrives, only coalesce tiny remote reads.
            // Once the predicate can filter, overlap adjacent chunks within
            // the same task and byte budgets on both NVMe and remote storage,
            // rechecking at every claim.
            overlap_chunks: !demand.prefix
                && pipeline.pending_expansions == 0
                && (1..REMOTE_CHUNK_WINDOW).contains(&tasks.pending_count)
                && tasks.ready_count == 0
                && match demand.feedback {
                    Feedback::BoundPredicate => true,
                    Feedback::InitialFilter | Feedback::AwaitingInitialBound => {
                        self.rtt_ns >= ObjectLatencyProfile::HIGH_LATENCY_RTT_NS
                            && tasks.pending_bytes
                                == tasks.pending_count.saturating_mul(MIN_PENDING_BYTES)
                    }
                    Feedback::None | Feedback::Revisit => false,
                },
            expansion,
            payload,
        })
    }

    fn payload_window(
        &self,
        pipeline: PipelineOccupancy,
        demand: TraversalConstraints,
        cold_filter: impl FnOnce() -> bool,
    ) -> Result<SchedulingPurpose, SchedulingStopReason> {
        // The shared byte check already covers all retained work. Only
        // constrain the number of payloads here. An unobserved filter
        // gets the current subtree and one successor before feedback.
        // Pending evidence, cache lookups and async leaves may turn into
        // payload without another claim. Metadata opens have a separate allowance.
        debug_assert!(pipeline.pending_expansions <= pipeline.tasks.pending_count);
        let pending = pipeline.tasks.pending_count - pipeline.pending_expansions;
        let task_count = pending.saturating_add(pipeline.tasks.ready_count);
        // A static filter can fragment one input into many speculative reads
        // before the host supplies its first bound. Keep a small local wave
        // for coalescing. Splitting remote waves costs a full round trip.
        let initial_wave_full = demand.feedback == Feedback::InitialFilter
            && (1..ObjectLatencyProfile::HIGH_LATENCY_RTT_NS).contains(&self.rtt_ns)
            && pending >= LOCAL_FILTER_WINDOW;
        if demand.limited
            || initial_wave_full
            || !self.saw_payload
            || task_count >= MAX_PIPELINED_TASKS
            || (task_count >= 2 && cold_filter())
        {
            return Err(SchedulingStopReason::Window);
        }
        Ok(Overlap)
    }
}

pub(in crate::scan) struct SchedulingTurn {
    pending_at_entry: bool,
    pub claims: usize,
    no_io: usize,
}

impl SchedulingTurn {
    /// Share a finite local tail once no independent expansion is available.
    pub fn local_share_used(
        &self,
        ordinal_count: usize,
        workers: usize,
        low_latency: bool,
    ) -> bool {
        if workers <= 1 {
            return false;
        }
        let share = ordinal_count.div_ceil(workers).saturating_sub(1);
        self.claims >= if low_latency { share.min(1) } else { share }
    }
}
