//! What the experiment of docs/next/duel.md needs to see of the host, for either engine alike.
//! Nothing is kept unless [`start`] was called.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use crossbeam_queue::SegQueue;

use crate::device::desk;

static ON: AtomicBool = AtomicBool::new(false);
static DELAY: AtomicU64 = AtomicU64::new(0);
static LANES: SegQueue<Vec<Event>> = SegQueue::new();
static READS: SegQueue<(u64,u64,usize)> = SegQueue::new();
static NOTIFIED: SegQueue<u64> = SegQueue::new();

/// Nanoseconds on the clock of the device.
pub fn now() -> u64 { desk().now() }

/// Every read from a file takes this much longer, and none is answered from the page cache.
pub fn delay_reads(ns: u64) { DELAY.store(ns, Relaxed) }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Did { Work, Output, Look, Read, Sleep }

#[derive(Clone, Copy, Debug)]
pub struct Event { pub did: Did, pub from: u64, pub to: u64, pub why: &'static str }

/// The partitions in the order in which they ended, the reads with their bytes, and when somebody
/// was told to look again.
#[derive(Default)]
pub struct Trace { pub lanes: Vec<Vec<Event>>, pub reads: Vec<(u64, u64, usize)>, pub notified: Vec<u64> }

pub fn start() { drop(finish()); ON.store(true, Relaxed) }
pub fn finish() -> Trace {
    ON.store(false, Relaxed);
    Trace {
        lanes: std::iter::from_fn(|| LANES.pop()).collect(),
        reads: std::iter::from_fn(|| READS.pop()).collect(),
        notified: std::iter::from_fn(|| NOTIFIED.pop()).collect(),
    }
}

pub(crate) fn is_on() -> bool { ON.load(Relaxed) }
pub(crate) fn lane(events: Vec<Event>) { if !events.is_empty() { LANES.push(events) } }
pub(crate) fn notified() { if is_on() { let at = now(); NOTIFIED.push(at) } }

/// Whether the page cache may answer.
pub(crate) fn is_near() -> bool { DELAY.load(Relaxed) == 0 }

pub(crate) fn read<T>(len: usize, read: impl FnOnce() -> T) -> T {
    let (on, delay) = (is_on(), DELAY.load(Relaxed));
    let from = if on { now() } else { 0 };
    if delay > 0 { std::thread::sleep(std::time::Duration::from_nanos(delay)) }
    let value = read();
    if on { let to = now(); READS.push((from, to, len)) }
    value
}

/// Why the engine had nothing for the step that this thread did last, in the engine's words.
pub(crate) fn why() -> &'static str {
    #[cfg(feature = "counts")]
    { scandal_next::counters::why() }
    #[cfg(not(feature = "counts"))]
    { "" }
}
