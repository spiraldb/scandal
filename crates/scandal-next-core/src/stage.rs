//! Packet queues and D61. A sample can be stale. Claim under the input
//! lock, retry a lost claim and recheck eligibility after registering idle.

use crate::{Counted, event::EventCount};
use std::sync::Arc;
use std::{boxed::Box, collections::VecDeque, vec::Vec};
use core::sync::atomic::Ordering::{Acquire,Release,Relaxed};
#[cfg(not(all(loom, feature = "loom")))]
use core::sync::atomic::AtomicU64;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::AtomicU64;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex, MutexGuard};
#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex, MutexGuard};
use std::sync::PoisonError;

/// Give each producer and consumer (including device and host) its own lane.
#[derive(Default)]
#[repr(align(64))]
struct Lane {
    pushed: AtomicU64,
    popped: AtomicU64,
    finished: AtomicU64,
    busy_ns: AtomicU64,
}

pub struct Stage<T> {
    ring: Mutex<VecDeque<Vec<T>>>,
    lanes: Box<[Lane]>,
    events: Option<Arc<EventCount>>,
}

impl<T> Stage<T> {
    pub fn new(lanes: usize) -> Self {
        Self {
            ring: Mutex::default(), events: None,
            lanes: (0..lanes).map(|_| Lane::default()).collect(),
        }
    }

    pub(crate) fn connected(lanes: usize, events: Arc<EventCount>) -> Self {
        Self { events: Some(events), ..Self::new(lanes) }
    }

    fn signal(&self) {
        if let Some(e) = &self.events && e.has_workers() { e.signal(); }
    }

    fn packets(&self) -> MutexGuard<'_, VecDeque<Vec<T>>> {
        self.ring.lock().counted().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn push(&self, worker: usize, packet: Vec<T>) {
        let lane = &self.lanes[worker];
        let mut ring = self.packets();
        ring.push_back(packet);
        lane.pushed.store(lane.pushed.load(Relaxed) + 1, Relaxed);
        drop(ring);
        self.signal();
    }

    pub(crate) fn clear(&self) {
        let packets = std::mem::take(&mut *self.packets());
        drop(packets);
    }

    pub fn pop(&self, worker: usize) -> Option<Vec<T>> {
        let lane = &self.lanes[worker];
        let mut ring = self.packets();
        let packet = ring.pop_front()?;
        lane.popped.store(lane.popped.load(Relaxed) + 1, Relaxed);
        drop(ring);
        self.signal();
        Some(packet)
    }

    /// Call once per processed packet. The caller supplies time spent
    /// servicing it, excluding any wait for input.
    pub fn finish(&self, worker: usize, busy_ns: u64) {
        let lane = &self.lanes[worker];
        lane.busy_ns.fetch_add(busy_ns, Relaxed);
        lane.finished.fetch_add(1, Release);
        // A grant can race this finish. Sampling credit before the
        // registration fence would let both sides miss the other.
        self.signal();
    }

    // Include packets claimed but still executing. Only needed on grants.
    pub(crate) fn unfinished(&self) -> bool {
        let mut started = 0;
        let mut finished = 0;
        for lane in &self.lanes {
            started += lane.pushed.load(Relaxed);
            finished += lane.finished.load(Acquire);
        }
        started > finished
    }

    /// Exact under the ring lock. Use on the last look before sleep.
    pub fn len(&self) -> usize {
        self.packets().len()
    }

    pub fn is_empty(&self) -> bool {
        self.packets().is_empty()
    }

    /// For the CPU queue the low mark is one wave, with no flight time.
    /// The gap cancels, so a legal cut needs only the packet counts.
    pub fn below_low(&self, workers: usize) -> bool {
        self.sample().stock() < workers as u64
    }

    pub fn sample(&self) -> Sample {
        let mut sum = Sample::default();
        for lane in &self.lanes {
            sum.pushed += lane.pushed.load(Relaxed);
            sum.popped += lane.popped.load(Relaxed);
            sum.finished += lane.finished.load(Relaxed);
            sum.busy_ns += lane.busy_ns.load(Relaxed);
        }
        sum
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub struct Sample {
    pub pushed: u64,
    pub popped: u64,
    pub finished: u64,
    pub busy_ns: u64,
}

impl Sample {
    pub fn stock(self) -> u64 {
        self.pushed.saturating_sub(self.popped)
    }

    /// Inverse drain rate at the supplied parallelism, in ns per packet.
    /// Start at a millisecond per worker until a service time is known.
    pub fn gap_ns(self, workers: usize) -> u64 {
        assert!(workers > 0);
        let service = if self.busy_ns == 0 || self.finished == 0 {
            1_000_000
        } else {
            self.busy_ns.div_ceil(self.finished)
        };
        service.div_ceil(workers as u64).max(1)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Marks {
    pub cover_ns: u64,
    pub low_ns: u64,
    pub high_ns: u64,
}

impl Marks {
    /// Stock in packets. For issue include flights and use the host's
    /// latency until a wave has landed, then the mean flight. Else pass zero.
    /// One move costs 0.2% of extra cover.
    pub fn new(stock: u64, workers: usize, gap_ns: u64, flight_ns: u64, move_ns: u64) -> Self {
        let low_ns = gap_ns.saturating_mul(workers as u64).saturating_add(flight_ns);
        Self {
            cover_ns: stock.saturating_mul(gap_ns),
            low_ns,
            high_ns: low_ns.saturating_add(move_ns.saturating_mul(500)),
        }
    }

    pub fn below_low(self) -> bool {
        self.cover_ns < self.low_ns
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role { Explore, Io, Landing, Cpu }

/// Marks of each role's **output**. None means the input is blocked
/// (including no slot or credit). Only deliverable output counts for Cpu.
#[derive(Clone, Copy, Debug, Default)]
pub struct View {
    pub explore: Option<Marks>,
    pub io: Option<Marks>,
    pub landing: Option<Marks>,
    pub cpu: Option<Marks>,
    pub deliverable: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct Decision {
    pub run: Option<Role>,
    pub wake_worker: bool,
    pub wake_host: bool,
}

impl View {
    /// None for a new or idle worker. Use the wake fields on a fresh
    /// view after a claim or publication. Wake one and recheck on claim.
    /// End bypasses scheduling and wakes everyone.
    pub fn next(self, current: Option<Role>) -> Decision {
        let mut keep = None;
        let mut start = None;
        let mut short = 0;
        for (role, marks) in [
            (Role::Io, self.io), (Role::Explore, self.explore),
            (Role::Landing, self.landing), (Role::Cpu, self.cpu),
        ] {
            let Some(m) = marks else { continue };
            if current == Some(role) && m.cover_ns < m.high_ns {
                keep = current;
            }
            let deficit = m.low_ns.saturating_sub(m.cover_ns);
            if deficit > short {
                short = deficit;
                start = Some(role);
            }
        }
        Decision { run: keep.or(start), wake_worker: start.is_some(), wake_host: self.deliverable }
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
