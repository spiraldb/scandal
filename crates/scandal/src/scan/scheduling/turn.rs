//! A turn considers the next contribution from each source. No child is
//! materialized or removed from the frontier until its proposal is admitted.
//! A failed claim leaves other sources eligible. A new completion changes
//! the next decision, without accumulating plans for the undiscovered tail.

#[cfg(test)]
mod tests;

use self::Purpose::{Demand, FirstReady, Metadata, Overlap};
use self::WorkSource::{Discovery, OrderedPrefix, Partition, ReadyRegion, SharedRun};
use crate::kernel::admission::AdmissionWindow;
use crate::scan::planner::regions::{Feedback, RegionDemand, RegionStep};
use crate::scan::steal::DequeSummary;

pub(in crate::scan) const MIN_PENDING_BYTES: usize = 4096;

/// Which obligation was advanced by the most recent successful claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkSource {
    OrderedPrefix,
    ReadyRegion,
    Partition,
    Discovery,
    SharedRun,
}

/// Why the scheduler returned control to execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionStop {
    NoCandidate,
    FileGrant,
    OrderedHead,
    ReductionOrder,
    RetryHead,
    ReadyCompute,
    Memory,
    Window,
    FairShare,
    AwaitFeedback,
    PublishReads,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum Purpose {
    /// Always leave a path to make progress without an optional update.
    Demand,
    /// Advance a discovered region while the other footers are outstanding.
    FirstReady,
    /// Open metadata, but do not commit the region to a payload read.
    Metadata,
    /// Start another contribution to overlap I/O and CPU.
    Overlap,
}

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::scan) struct Pipeline {
    pub work: DequeSummary,
    pub opening: usize,
    pub metadata: usize,
}

impl Pipeline {
    pub fn idle(self) -> bool {
        self.work.pending_count == 0 && self.work.ready_count == 0
    }

    fn waiting_only_for(self, count: usize) -> bool {
        count > 0 && self.work.pending_count == count && self.work.ready_count == 0
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::scan) struct Resources {
    pub headroom: usize,
    pub share: usize,
    pub file_slots: usize,
}

/// A turn grants payload and file capacity separately. A rejected
/// payload still leaves a possible metadata offer for the same visit.
#[derive(Clone, Copy, Debug)]
pub(in crate::scan) struct Admission {
    demand: RegionDemand,
    payload: Result<Purpose, AdmissionStop>,
    pub allow_file: bool,
    lazy_capacity: bool,
}

impl Admission {
    pub fn demand(demand: RegionDemand) -> Self {
        Self {
            demand,
            payload: Ok(Demand),
            allow_file: true,
            lazy_capacity: true,
        }
    }

    pub fn sources(self) -> &'static [WorkSource] {
        if self.demand.prefix {
            &[OrderedPrefix]
        } else {
            match self.payload {
                Ok(Demand) => &[ReadyRegion, Partition, Discovery, SharedRun],
                Ok(FirstReady) => &[ReadyRegion, Partition, Discovery],
                Ok(_) => &[ReadyRegion, Discovery, Partition],
                Err(_) => &[Discovery],
            }
        }
    }

    pub fn fallback(self) -> AdmissionStop {
        self.payload.err().unwrap_or(AdmissionStop::NoCandidate)
    }

    /// Price feedback only where it can avoid a commitment. An idle
    /// pipeline never waits for a threshold that may never arrive.
    pub fn purpose(self, source: WorkSource) -> Result<Purpose, AdmissionStop> {
        if source == Discovery
            && (self.payload.is_err()
                || (self.payload != Ok(Demand) && self.demand.feedback != Feedback::None))
        {
            return if self.allow_file {
                Ok(Metadata)
            } else {
                Err(self.payload.err().unwrap_or(AdmissionStop::FileGrant))
            };
        }
        if source == Discovery && !self.lazy_capacity {
            return Err(AdmissionStop::FileGrant);
        }
        if source == OrderedPrefix
            && self.payload == Ok(Overlap)
            && self.demand.feedback != Feedback::None
        {
            return Err(AdmissionStop::AwaitFeedback);
        }
        self.payload
    }

    pub fn admits(self, step: RegionStep) -> Result<(), AdmissionStop> {
        match self.payload? {
            Demand => Ok(()),
            _ if step == RegionStep::RetryOpen => Err(AdmissionStop::AwaitFeedback),
            _ if !self.lazy_capacity && step == RegionStep::Expand => Err(AdmissionStop::FileGrant),
            Overlap if self.demand.feedback.can_skip(step) => Err(AdmissionStop::AwaitFeedback),
            _ => Ok(()),
        }
    }

    pub fn prefer_local(self, remaining: usize) -> bool {
        self.demand.limited || remaining > 1
    }
}

impl Purpose {
    pub fn lookahead(self) -> bool {
        self != Demand
    }
}

#[derive(Default, Debug)]
pub(in crate::scan) struct RunScheduler {
    pub last_source: Option<WorkSource>,
    pub stopped: Option<AdmissionStop>,
    pub coalesce_bytes: Option<usize>,
    pub rtt_ns: u64,
    pub last_bytes: usize,
    target: Option<usize>,
    background: bool,
}

impl RunScheduler {
    pub fn background(&self) -> bool {
        self.background
    }

    pub fn completed(&mut self, pipeline: Pipeline, resources: Resources, limited: bool) {
        if pipeline.work.pending_count != 0 {
            return;
        }
        self.background = false;
        if pipeline.work.ready_count >= 2
            && let Some(target) = self.target
        {
            let floor = if limited {
                0
            } else {
                self.coalesce_bytes.unwrap_or(0)
            };
            self.target = Some(
                (target / 4 * 3).max(
                    floor
                        .max(self.last_bytes)
                        .max(MIN_PENDING_BYTES)
                        .min(resources.share),
                ),
            );
        }
    }

    pub fn stalled(&mut self, resources: Resources) {
        if self.stopped == Some(AdmissionStop::Window)
            && let Some(target) = self.target
        {
            let growth = if target == 0 {
                self.last_bytes.max(MIN_PENDING_BYTES)
            } else {
                target.saturating_mul(2)
            };
            self.target = Some(growth.min(resources.share));
        }
    }

    pub fn begin(&mut self, pipeline: Pipeline) -> Turn {
        self.stopped = None;
        Turn {
            pending_at_entry: pipeline.work.pending_count > 0,
            claims: pipeline
                .work
                .pending_count
                .saturating_add(pipeline.work.ready_count)
                .saturating_sub(1),
            no_io: 0,
        }
    }

    pub fn offered(
        &mut self,
        turn: &mut Turn,
        source: WorkSource,
        before: Pipeline,
        after: Pipeline,
    ) {
        self.last_source = Some(source);
        if before.idle() {
            return;
        }
        turn.claims += 1;
        if after.work.pending_count <= before.work.pending_count {
            turn.no_io += 1;
        } else if before.work.has_ready_emit && !turn.pending_at_entry {
            self.background = true;
        }
    }

    /// Missing information is priced only for the action it can affect.
    /// Discovery has a separate, bounded allowance even when a row limit
    /// makes the initial payload target zero.
    pub fn choose(
        &mut self,
        turn: &Turn,
        pipeline: Pipeline,
        demand: RegionDemand,
        resources: Resources,
        cold_filter: impl FnOnce() -> bool,
    ) -> Result<Admission, AdmissionStop> {
        // An open claims a visit and republishes it in completion order.
        // Until a claim has a separate retirement position even metadata
        // lookahead can let a later contribution win FIRST.
        if demand.ordered_reduction && !pipeline.idle() {
            return Err(AdmissionStop::ReductionOrder);
        }
        let work = pipeline.work;
        let retained = work.pending_bytes.saturating_add(work.ready_bytes);
        if work.has_ready_unlock
            || (work.has_ready_emit && (turn.pending_at_entry || retained == 0 || turn.no_io > 0))
        {
            return Err(AdmissionStop::ReadyCompute);
        }
        let share = resources.share;
        let allow_file = AdmissionWindow::new(resources.file_slots, share).can_discover(
            pipeline.opening,
            retained,
            MIN_PENDING_BYTES,
        );
        // An open cannot make progress on behalf of an unrelated ready
        // region. A grant gates the next open, never that region's demand.
        let waiting = if demand.feedback == Feedback::None && resources.file_slots > 1 {
            pipeline.opening
        } else {
            pipeline.metadata
        };
        if !demand.prefix && pipeline.waiting_only_for(waiting) {
            return Ok(Admission {
                demand,
                allow_file,
                lazy_capacity: pipeline.opening < resources.file_slots,
                payload: Ok(FirstReady),
            });
        }
        if share == 0
            || (retained >= share
                && !(work.has_ready_emit
                    && work.pending_count == 0
                    && retained < resources.headroom))
        {
            return Err(AdmissionStop::Memory);
        }
        if demand.prefix && (turn.claims != 0 || !allow_file) {
            return Err(AdmissionStop::OrderedHead);
        }
        let payload = self.payload_window(work, demand.limited, share, cold_filter);
        if let Err(stop) = payload
            && (demand.prefix || !allow_file || work.ready_count != 0)
        {
            return Err(stop);
        }
        Ok(Admission {
            demand,
            allow_file,
            lazy_capacity: pipeline.opening < resources.file_slots,
            payload,
        })
    }

    fn payload_window(
        &mut self,
        work: DequeSummary,
        limited: bool,
        share: usize,
        cold_filter: impl FnOnce() -> bool,
    ) -> Result<Purpose, AdmissionStop> {
        let window = self.coalesce_bytes.unwrap_or_default().min(share);
        if window == 0 {
            return Err(AdmissionStop::Window);
        }
        // A footer has no payload coalescing profile. Initialize only on
        // the first payload decision, even after several cold opens.
        let target = match self.target {
            Some(target) => target.min(share),
            None if cold_filter() => self
                .last_bytes
                .max(MIN_PENDING_BYTES)
                .saturating_mul(2)
                .min(window),
            None => *self.target.insert(if limited { 0 } else { window }),
        };
        if work.pending_bytes < target {
            Ok(Overlap)
        } else if target < share {
            Err(AdmissionStop::Window)
        } else {
            Err(AdmissionStop::Memory)
        }
    }
}

pub(in crate::scan) struct Turn {
    pending_at_entry: bool,
    pub claims: usize,
    no_io: usize,
}

impl Turn {
    /// Share a finite local tail once no independent file is available.
    pub fn local_share_used(&self, visits: usize, workers: usize, low_latency: bool) -> bool {
        if workers <= 1 {
            return false;
        }
        let share = visits.div_ceil(workers).saturating_sub(1);
        self.claims >= if low_latency { share.min(1) } else { share }
    }
}
