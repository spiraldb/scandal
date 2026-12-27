//! What the experiment of docs/next/duel.md needs to see of the host, for either engine alike.
//! Nothing is kept unless [`start`] was called.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Instant;

use crossbeam_queue::SegQueue;

static ON: AtomicBool = AtomicBool::new(false);
static LANES: SegQueue<Vec<Event>> = SegQueue::new();
static READS: SegQueue<(u64, u64, usize)> = SegQueue::new();
static NOTIFIED: SegQueue<u64> = SegQueue::new();

/// The clock of every scan: nanoseconds since the first look at it.
pub fn now() -> u64 {
    static STARTED: OnceLock<Instant> = OnceLock::new();
    u64::try_from(STARTED.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Did {
    Work,
    Output,
    Look,
    Sleep,
}

#[derive(Clone, Copy, Debug)]
pub struct Event {
    pub did: Did,
    pub from: u64,
    pub to: u64,
    pub why: &'static str,
}

/// The partitions in the order in which they ended, the reads with their bytes, and when somebody
/// was told to look again.
#[derive(Default)]
pub struct Trace {
    pub lanes: Vec<Vec<Event>>,
    pub reads: Vec<(u64, u64, usize)>,
    pub notified: Vec<u64>,
}

pub fn start() {
    drop(finish());
    ON.store(true, Relaxed)
}
pub fn finish() -> Trace {
    ON.store(false, Relaxed);
    Trace {
        lanes: std::iter::from_fn(|| LANES.pop()).collect(),
        reads: std::iter::from_fn(|| READS.pop()).collect(),
        notified: std::iter::from_fn(|| NOTIFIED.pop()).collect(),
    }
}

pub(crate) fn is_on() -> bool {
    ON.load(Relaxed)
}
pub(crate) fn lane(events: Vec<Event>) {
    if !events.is_empty() {
        LANES.push(events)
    }
}
pub(crate) fn notified() {
    if is_on() {
        let at = now();
        NOTIFIED.push(at)
    }
}

/// A read of so many bytes that began `from` has ended.
pub(crate) fn landed(from: u64, len: usize) {
    if is_on() {
        READS.push((from, now(), len))
    }
}

pub(crate) fn read<T>(len: usize, read: impl FnOnce() -> T) -> T {
    let from = if is_on() { now() } else { 0 };
    let value = read();
    landed(from, len);
    value
}

/// Why the engine had nothing for the step that this thread did last, in the engine's words.
pub(crate) fn why() -> &'static str {
    #[cfg(feature = "counts")]
    {
        scandal_next::counters::why()
    }
    #[cfg(not(feature = "counts"))]
    {
        ""
    }
}
