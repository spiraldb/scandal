//! Bounded, host-driven scheduling of independent scan regions.
//!
//! One owner advances the state machine. I/O and vector kernels execute outside
//! the owner and may complete on any thread in any order. The host owns buffers,
//! indexed by ordinal, and releases them when the region retires.
mod admission;
pub use admission::Window;
use hashbrown::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

/// Descriptors are discovered incrementally. Length counts regions, never rows.
pub trait Layout: Send + Sync {
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn region(&self, ordinal: u64) -> Region;
}

#[derive(Clone, Copy, Debug)]
pub struct Region {
    /// Whether a metadata read is needed before requesting payload.
    pub metadata: bool,
    /// Host grant required through the last consumer of this region.
    pub bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Metadata,
    Payload,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Read {
    pub ordinal: u64,
    pub kind: Kind,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Compute {
    pub ordinal: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Read(Read),
    Compute(Compute),
    /// The host must wake the owner on completion or a new grant.
    Wait,
    /// Includes draining cancelled operations. Inspect the terminal error.
    Done,
}

#[derive(Debug)]
pub enum Completion {
    /// A negative answer must prove the entire region can be skipped.
    Metadata {
        ordinal: u64,
        keep: bool,
    },
    /// Metadata is sufficient for a full decode. A pending optional fact
    /// could prove the payload unnecessary, e.g. a tightening join bound.
    MayPrune(u64),
    Payload(u64),
    Computed(u64),
    ReadFailed(Read),
    ComputeFailed(Compute),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidGrant,
    Oversized(u64),
    UnexpectedCompletion(u64),
    Failed(u64),
}

#[derive(Default, Debug, Clone, Copy)]
pub struct Metrics {
    pub claimed: u64,
    pub metadata: u64,
    pub payloads: u64,
    pub computed: u64,
    pub pruned: u64,
    pub peak_regions: usize,
    pub retained: usize,
    pub peak_bytes: usize,
    pub avoided_payloads: u64,
    pub speculative_payloads: u64,
    pub waits: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Metadata,
    Ready,
    Payload,
    Runnable,
    Computing,
}

struct Active {
    bytes: usize,
    stage: Stage,
}

/// A grant covers both submitted and ready work, including compute.
pub struct Scheduler {
    layout: Arc<dyn Layout>,
    window: Window,
    next: u64,
    pending: Option<Region>,
    active: HashMap<u64, Active>,
    deferred: VecDeque<u64>,
    reads: VecDeque<u64>,
    cpu: VecDeque<u64>,
    cancelled: bool,
    error: Option<Error>,
    metrics: Metrics,
}

impl Scheduler {
    pub fn new(layout: Arc<dyn Layout>, slots: usize, bytes: usize) -> Result<Self, Error> {
        if slots == 0 || bytes == 0 {
            return Err(Error::InvalidGrant);
        }
        Ok(Self {
            layout,
            window: Window::new(slots, bytes),
            next: 0,
            pending: None,
            active: HashMap::new(),
            deferred: VecDeque::new(),
            reads: VecDeque::new(),
            cpu: VecDeque::new(),
            cancelled: false,
            error: None,
            metrics: Metrics::default(),
        })
    }

    /// The host may reclaim unreferenced buffers after completion or cancellation.
    pub fn retains(&self, ordinal: u64) -> bool {
        self.active.contains_key(&ordinal)
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics
    }
    pub fn error(&self) -> Option<Error> {
        self.error
    }

    /// Submitted work still owns its grant until completion or cancellation acknowledgement.
    pub fn cancel(&mut self) {
        self.cancelled = true;
        while let Some(id) = self.deferred.pop_front() {
            self.retire(id);
        }
        while let Some(id) = self.reads.pop_front() {
            self.retire(id);
        }
        while let Some(id) = self.cpu.pop_front() {
            self.retire(id);
        }
    }

    fn retire(&mut self, id: u64) {
        if let Some(region) = self.active.remove(&id) {
            self.metrics.retained -= region.bytes;
        }
    }

    fn fail(&mut self, error: Error) {
        self.error.get_or_insert(error);
        self.cancel();
    }

    /// A sound negative proof can retire a deferred read until it is submitted.
    /// A late proof returns false. The host still owes any issued completion.
    pub fn prove_empty(&mut self, ordinal: u64) -> bool {
        if let Some(index) = self.deferred.iter().position(|id| *id == ordinal) {
            self.deferred.remove(index);
            self.metrics.avoided_payloads += 1;
            self.metrics.pruned += 1;
            self.retire(ordinal);
            true
        } else {
            false
        }
    }

    /// Each call exposes at most one operation and visits at most one new descriptor.
    /// Hand the read to the transport before asking for the next operation.
    pub fn poll(&mut self) -> Action {
        self.poll_with_capacity(1, 1)
    }

    /// Capacity describes the host's available submission slots on this turn.
    /// A host that withholds capacity must wake the scan when it returns.
    pub fn poll_with_capacity(&mut self, read_slots: usize, cpu_slots: usize) -> Action {
        if !self.cancelled {
            if read_slots > 0
                && let Some(ordinal) = self.reads.pop_front()
            {
                self.active
                    .get_mut(&ordinal)
                    .unwrap_or_else(|| unreachable!())
                    .stage = Stage::Payload;
                self.metrics.payloads += 1;
                return Action::Read(Read {
                    ordinal,
                    kind: Kind::Payload,
                });
            }
            if cpu_slots > 0
                && let Some(ordinal) = self.cpu.pop_front()
            {
                self.active
                    .get_mut(&ordinal)
                    .unwrap_or_else(|| unreachable!())
                    .stage = Stage::Computing;
                return Action::Compute(Compute { ordinal });
            }
            // Even immediate prune completions must not move discovery more
            // than one window ahead of the oldest deferred payload.
            let can_defer = self
                .deferred
                .front()
                .is_none_or(|id| self.next - id < self.window.slots as u64);
            if can_defer
                && read_slots > 0
                && self.next < self.layout.len()
                && self.window.has_slot(self.active.len())
            {
                let ordinal = self.next;
                let region = *self
                    .pending
                    .get_or_insert_with(|| self.layout.region(ordinal));
                if region.bytes > self.window.bytes {
                    self.fail(Error::Oversized(ordinal));
                } else if self
                    .window
                    .admits(self.active.len(), self.metrics.retained, region.bytes)
                {
                    self.pending = None;
                    self.next += 1;
                    let (stage, kind) = if region.metadata {
                        self.metrics.metadata += 1;
                        (Stage::Metadata, Kind::Metadata)
                    } else {
                        self.metrics.payloads += 1;
                        (Stage::Payload, Kind::Payload)
                    };
                    self.active.insert(
                        ordinal,
                        Active {
                            bytes: region.bytes,
                            stage,
                        },
                    );
                    self.metrics.claimed += 1;
                    self.metrics.retained += region.bytes;
                    self.metrics.peak_regions = self.metrics.peak_regions.max(self.active.len());
                    self.metrics.peak_bytes = self.metrics.peak_bytes.max(self.metrics.retained);
                    return Action::Read(Read { ordinal, kind });
                }
            }
            // Do not wait for optional pruning when productive reads run out.
            if read_slots > 0
                && let Some(ordinal) = self.deferred.pop_front()
            {
                self.active
                    .get_mut(&ordinal)
                    .unwrap_or_else(|| unreachable!())
                    .stage = Stage::Payload;
                self.metrics.speculative_payloads += 1;
                self.metrics.payloads += 1;
                return Action::Read(Read {
                    ordinal,
                    kind: Kind::Payload,
                });
            }
        }
        if self.active.is_empty() && (self.cancelled || self.next == self.layout.len()) {
            Action::Done
        } else {
            self.metrics.waits += 1;
            Action::Wait
        }
    }

    /// Protocol errors leave the original operation outstanding so it can still drain.
    pub fn complete(&mut self, event: Completion) -> Result<(), Error> {
        let (ordinal, expected) = match event {
            Completion::MayPrune(ordinal) | Completion::Metadata { ordinal, .. } => {
                (ordinal, Stage::Metadata)
            }
            Completion::Payload(i) => (i, Stage::Payload),
            Completion::Computed(i) => (i, Stage::Computing),
            Completion::ReadFailed(Read { ordinal, kind }) => (
                ordinal,
                match kind {
                    Kind::Metadata => Stage::Metadata,
                    Kind::Payload => Stage::Payload,
                },
            ),
            Completion::ComputeFailed(Compute { ordinal }) => (ordinal, Stage::Computing),
        };
        let active = self
            .active
            .get_mut(&ordinal)
            .filter(|a| a.stage == expected)
            .ok_or(Error::UnexpectedCompletion(ordinal))?;
        if self.cancelled {
            self.retire(ordinal);
            return Ok(());
        }
        match event {
            Completion::MayPrune(_) => {
                active.stage = Stage::Ready;
                self.deferred.push_back(ordinal);
            }
            Completion::Metadata { keep: true, .. } => {
                active.stage = Stage::Ready;
                self.reads.push_back(ordinal);
            }
            Completion::Metadata { keep: false, .. } => {
                self.metrics.pruned += 1;
                self.retire(ordinal);
            }
            Completion::Payload(_) => {
                active.stage = Stage::Runnable;
                self.cpu.push_back(ordinal);
            }
            Completion::Computed(_) => {
                self.metrics.computed += 1;
                self.retire(ordinal);
            }
            Completion::ReadFailed(_) | Completion::ComputeFailed(_) => {
                self.retire(ordinal);
                self.fail(Error::Failed(ordinal));
            }
        }
        Ok(())
    }
}
