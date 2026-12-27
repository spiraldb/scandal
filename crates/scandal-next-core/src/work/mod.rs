#![expect(
    clippy::disallowed_types,
    reason = "Preserve poisoning of seats and of the free list."
)]
//! Prefix work. A take may publish immediately or subscribe to a landing.
//! Both the last finisher and the landing stay counted as they publish.
use crate::seam::{Failure, Kinds};
#[cfg(not(all(loom, feature = "loom")))]
use crossbeam_queue::SegQueue;
use std::collections::VecDeque;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
#[cfg(all(loom, feature = "loom"))]
type SegQueue<T> = loom::sync::Mutex<std::collections::VecDeque<T>>;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::AtomicUsize;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::atomic::AtomicUsize;

const DONE: usize = 1;
const CANCELLED: usize = 2;

type Run<T> = (T, usize, usize, AtomicUsize, AtomicUsize);
pub type Push<'a, T> = dyn Fn(T, Range<usize>, usize) + 'a;

/// The right of one caller at a time to work on a seat of a scan.
pub struct Worker<T, S, K: Kinds> {
    id: usize,
    scan: Arc<Cursor<T, S, K>>,
    parked: bool,
}

impl<T, S, K: Kinds> Worker<T, S, K> {
    pub fn id(&self) -> usize {
        self.id
    }
}

impl<T, S, K: Kinds> Drop for Worker<T, S, K> {
    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned seat or free list cannot be reused."
    )]
    fn drop(&mut self) {
        if self.parked && !self.scan.shared {
            let bits = usize::BITS as usize;
            let bit = 1usize << (self.id % bits);
            let old = self.scan.armed[self.id / bits].fetch_and(!bit, AcqRel);
            // A cleared bit means we already took a ring. Pass on even a
            // nudge for unqueued work (admission or output).
            if old & bit == 0 || self.scan.available() {
                self.scan.nudge()
            }
        }
        self.scan.free.lock().unwrap().push_back(self.id);
    }
}

/// Each seat has a stable doorbell. The host must latch a ring until
/// its next poll. A caller may leave between polls, even after Pending.
pub struct Cursor<T, S, K: Kinds> {
    ready: SegQueue<Arc<Run<T>>>,
    seats: Vec<Mutex<Option<S>>>,
    shared: bool,
    waiting: AtomicUsize,
    live: AtomicUsize,
    end: AtomicUsize,
    armed: Vec<AtomicUsize>,
    // Issue every new seat before reusing a departed one. Hosts can start
    // the initial workers while earlier ones are already returning.
    free: Mutex<VecDeque<usize>>,
    partition: Partition,
    cause: OnceLock<Failure<K>>,
    ring: Box<dyn Fn(usize) + Send + Sync>,
}

impl<T, S, K: Kinds> Cursor<T, S, K> {
    pub fn new(
        seats: Vec<S>,
        ring: impl Fn(usize) + Send + Sync + 'static,
        op: T,
        units: Range<usize>,
        floor: usize,
        rows: u64,
    ) -> Self {
        assert!(!seats.is_empty());
        let scan = Self {
            ready: Default::default(),
            armed: (0..seats.len().div_ceil(usize::BITS as usize))
                .map(|_| AtomicUsize::new(0))
                .collect(),
            free: Mutex::new((0..seats.len()).collect()),
            seats: seats.into_iter().map(|s| Mutex::new(Some(s))).collect(),
            shared: false,
            waiting: AtomicUsize::new(0),
            live: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
            partition: Partition::new(rows),
            cause: OnceLock::new(),
            ring: Box::new(ring),
        };
        scan.publish(op, units, floor);
        scan
    }

    /// The host wakes every waiter with one call, regardless of the index.
    /// Share a single registration. A successful poll or a departing seat
    /// cannot withdraw the registration of another sleeper.
    pub fn shared_bell(mut self) -> Self {
        self.shared = true;
        self.armed.truncate(1);
        self
    }

    // Model the FIFO's release/acquire contract. Crossbeam's own
    // atomics are invisible to Loom.
    fn push(&self, run: Arc<Run<T>>) {
        let queue = &self.ready;
        #[cfg(all(loom, feature = "loom"))]
        queue.lock().unwrap().push_back(run);
        #[cfg(not(all(loom, feature = "loom")))]
        queue.push(run);
    }

    fn pop(&self) -> Option<Arc<Run<T>>> {
        #[cfg(all(loom, feature = "loom"))]
        return self.ready.lock().unwrap().pop_front();
        #[cfg(not(all(loom, feature = "loom")))]
        self.ready.pop()
    }

    pub fn stock(&self) -> usize {
        self.waiting.load(Relaxed)
    }

    pub fn available(&self) -> bool {
        #[cfg(all(loom, feature = "loom"))]
        return !self.ready.lock().unwrap().is_empty();
        #[cfg(not(all(loom, feature = "loom")))]
        {
            !self.ready.is_empty()
        }
    }

    fn publish(&self, op: T, units: Range<usize>, floor: usize) {
        assert!(!units.is_empty());
        if self.end.load(Acquire) != 0 {
            return;
        }
        self.live.fetch_add(1, Relaxed);
        self.waiting.fetch_add(units.len(), Relaxed);
        let floor = floor.max(1);
        self.push(Arc::new((
            op,
            units.end,
            floor,
            AtomicUsize::new(units.start),
            AtomicUsize::new(units.len()),
        )));
        // The taker republishes any suffix and rings the next seat.
        self.nudge();
    }

    // Even an empty mask needs an RMW. An arm after it must see the push.
    // Each successful driver brings one more driver into the next wave.
    fn wake(&self, all: bool) {
        for (word, armed) in self.armed.iter().enumerate() {
            let mut left = if all || self.shared {
                armed.swap(0, AcqRel)
            } else {
                let Ok(old) = armed.try_update(AcqRel, Acquire, |m| Some(m & m.wrapping_sub(1)))
                else {
                    unreachable!("the update always supplies a value")
                };
                old & old.wrapping_neg()
            };
            while left != 0 {
                (self.ring)(word * usize::BITS as usize + left.trailing_zeros() as usize);
                if !all {
                    return;
                }
                left &= left - 1;
            }
        }
    }

    /// One seat can do what no operation says, such as fill the room that a read left.
    pub fn nudge(&self) {
        self.wake(false);
    }

    /// The host checks the same first cause before handing over queued output.
    pub fn failure(&self) -> Option<&Failure<K>> {
        // Only the winner of close publishes a result. A concurrent failure
        // may have prepared its cause just before the last take retired.
        if self.end.load(Acquire) == CANCELLED {
            self.cause.get()
        } else {
            None
        }
    }

    pub fn fail(&self, cause: Failure<K>) {
        if self.ended() {
            return;
        }
        let _ = self.cause.set(cause);
        self.close(CANCELLED);
        while self.pop().is_some() {}
    }

    fn retire(&self) {
        if self.live.fetch_sub(1, AcqRel) == 1 {
            let left = self.partition.remaining.load(Acquire);
            if left == 0 {
                self.close(DONE)
            } else {
                self.fail(Failure::Lost(0..left as u64))
            }
        }
    }

    pub fn partition(&self) -> &Partition {
        &self.partition
    }

    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned seat or free list cannot be reused."
    )]
    pub fn seat(self: &Arc<Self>) -> Option<Worker<T, S, K>> {
        let id = self.free.lock().unwrap().pop_front()?;
        Some(Worker {
            id,
            scan: Arc::clone(self),
            parked: false,
        })
    }

    fn close(&self, state: usize) {
        if self.end.compare_exchange(0, state, AcqRel, Acquire).is_ok() {
            self.wake(true);
        }
    }

    /// Whether it finished or was cancelled. Nobody wants a read any more.
    pub fn ended(&self) -> bool {
        self.end.load(Acquire) != 0
    }

    /// Of a scan that has finished there is nothing left to cancel.
    pub fn cancel(&self) {
        self.fail(Failure::Cancelled)
    }

    fn finish(&self, run: &Run<T>, n: usize, last: impl FnOnce(&T, &Push<'_, T>)) {
        if run.4.fetch_sub(n, AcqRel) == n {
            if self.end.load(Acquire) == 0 {
                last(&run.0, &|op, units, floor| self.publish(op, units, floor));
            }
            self.retire();
        }
    }

    /// Ready(true) means poll again, Ready(false) means successful end.
    /// All seat state is returned before the last-finisher callback.
    #[expect(
        clippy::unwrap_used,
        reason = "A poisoned seat or free list cannot be reused."
    )]
    fn run(
        &self,
        seat: usize,
        take: impl FnOnce(&T, Range<usize>, &mut S, &Push<'_, T>) -> Result<(), K::Error>,
        last: impl FnOnce(&T, &Push<'_, T>),
    ) -> Poll<Result<bool, Failure<K>>> {
        let bits = usize::BITS as usize;
        let seat_bit = if self.shared { 0 } else { seat };
        let armed = &self.armed[seat_bit / bits];
        let bit = 1usize << (seat_bit % bits);
        let mut listening = false;
        let run = loop {
            let state = self.end.load(Acquire);
            if state != 0 {
                if !self.shared {
                    armed.fetch_and(!bit, AcqRel);
                }
                return Poll::Ready(if state == DONE {
                    Ok(false)
                } else {
                    Err(self.cause.get().cloned().unwrap_or_else(|| {
                        unreachable!("cancel publishes its cause before the terminal flag")
                    }))
                });
            }
            if let Some(run) = self.pop() {
                break run;
            }
            if listening {
                return Poll::Pending;
            }
            armed.fetch_or(bit, AcqRel);
            listening = true;
        };
        if !self.shared {
            armed.fetch_and(!bit, AcqRel);
        }
        let (op, end, floor, next, _) = &*run;
        // Only the queue entry owns the suffix. Give it back before
        // entering user code so the next prefix can run concurrently.
        let start = next.load(Relaxed);
        let mut size = ((end - start) / (2 * self.seats.len()))
            .max(*floor)
            .min(end - start);
        if end - start - size < *floor {
            size = end - start;
        }
        self.waiting.fetch_sub(size, Relaxed);
        next.store(start + size, Relaxed);
        let result = catch_unwind(AssertUnwindSafe(|| {
            if start + size < *end {
                self.push(Arc::clone(&run));
                self.nudge()
            }
            if self.end.load(Acquire) == 0 {
                // The worker owns this seat until finish. Its callbacks
                // may release credit and wake another scheduler.
                let mut state = self.seats[seat].lock().unwrap().take().unwrap();
                let result = take(
                    op,
                    start..start + size,
                    &mut state,
                    &|op, units, floor| self.publish(op, units, floor),
                );
                *self.seats[seat].lock().unwrap() = Some(state);
                if let Err(e) = result {
                    self.fail(Failure::Format(e))
                }
            }
        }));
        if result.is_err() {
            self.cancel()
        }
        let finished = catch_unwind(AssertUnwindSafe(|| self.finish(&run, size, last)));
        if let (Err(error), _) | (_, Err(error)) = (result, finished) {
            self.cancel();
            resume_unwind(error)
        }
        Poll::Ready(if self.end.load(Acquire) == CANCELLED {
            Err(self.cause.get().cloned().unwrap_or_else(|| {
                unreachable!("cancel publishes its cause before the terminal flag")
            }))
        } else {
            Ok(true)
        })
    }
}

mod coverage;
pub use coverage::{Partition, Slot, Stretch, intersections};

#[cfg(test)]
mod tests;

mod reads;
pub use reads::{Await, Input, Resume};
mod ask;
pub use ask::Ask;
mod memory;
pub use memory::{Charge, Memory, Waiter};
