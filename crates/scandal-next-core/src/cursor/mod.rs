//! Prefix work. A take may publish immediately or subscribe to a landing.
//! Both the last finisher and the landing stay counted as they publish.
use std::ops::Range;
use crate::Worker;
use crate::seam::{Failure, Kinds};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex, OnceLock};
use std::sync::atomic::Ordering::{Acquire, AcqRel, Relaxed};
use std::task::Poll;
#[cfg(not(all(loom,feature="loom")))]
use crossbeam_queue::SegQueue;
#[cfg(all(loom,feature="loom"))]
type SegQueue<T> = loom::sync::Mutex<std::collections::VecDeque<T>>;

#[cfg(all(loom,feature="loom"))]
use loom::sync::atomic::AtomicUsize;
#[cfg(not(all(loom,feature="loom")))]
use std::sync::atomic::AtomicUsize;

const DONE: usize = 1;
const CANCELLED: usize = 2;

type Run<T> = (T, usize, usize, AtomicUsize, AtomicUsize);
pub type Push<'a,T> = dyn Fn(T, Range<usize>, usize) + 'a;

/// Each seat has a stable doorbell. The host must latch a ring until
/// its next poll. A caller may leave between polls, even after Pending.
pub struct Cursor<T,S,K: Kinds> {
    ready: SegQueue<Arc<Run<T>>>,
    spare: SegQueue<Arc<Run<T>>>,
    idle: fn(&T)->bool,
    grain: Box<dyn Fn(&T)->usize + Send + Sync>,
    seats: Vec<Mutex<S>>,
    drivers: AtomicUsize,
    live: AtomicUsize,
    end: AtomicUsize,
    armed: Vec<AtomicUsize>,
    issued: AtomicUsize,
    remaining: AtomicUsize,
    cause: OnceLock<Failure<K>>,
    ring: Box<dyn Fn(usize) + Send + Sync>,
}

impl<T,S,K:Kinds> Cursor<T,S,K> {
    pub fn new(seats: Vec<S>, ring: impl Fn(usize) + Send + Sync + 'static,
               op: T, units: Range<usize>, floor: usize, rows:u64) -> Self {
        assert!(!seats.is_empty());
        let scan = Self {
            ready: Default::default(),
            spare: Default::default(),
            idle: |_| false,
            armed: (0..seats.len().div_ceil(usize::BITS as usize)).map(|_| AtomicUsize::new(0)).collect(),
            grain: Box::new(|_| 1),
            seats: seats.into_iter().map(Mutex::new).collect(),
            drivers: AtomicUsize::new(0),
            live: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
            issued: AtomicUsize::new(0),
            remaining: AtomicUsize::new(rows.try_into().unwrap()),
            cause: OnceLock::new(),
            ring: Box::new(ring),
        };
        scan.publish(op, units, floor);
        scan
    }

    /// Only take these continuations if the ordinary FIFO is empty.
    pub fn with_idle(mut self, idle: fn(&T)->bool) -> Self {
        self.idle = idle;
        self
    }

    /// Reprice the unclaimed suffix as samples arrive.
    pub fn with_grain(mut self, grain:impl Fn(&T)->usize + Send + Sync + 'static) -> Self {
        self.grain = Box::new(grain);
        self
    }

    // Model the FIFO's release/acquire contract. Crossbeam's own
    // atomics are invisible to Loom.
    fn push(&self, run: Arc<Run<T>>) {
        let queue = if (self.idle)(&run.0) { &self.spare } else { &self.ready };
        #[cfg(all(loom,feature="loom"))]
        queue.lock().unwrap().push_back(run);
        #[cfg(not(all(loom,feature="loom")))]
        queue.push(run);
    }

    fn pop(&self, sleeping: bool) -> Option<Arc<Run<T>>> {
        #[cfg(all(loom,feature="loom"))]
        return self.ready.lock().unwrap().pop_front().or_else(|| sleeping.then(|| self.spare.lock().unwrap().pop_front()).flatten());
        #[cfg(not(all(loom,feature="loom")))]
        self.ready.pop().or_else(|| sleeping.then(|| self.spare.pop()).flatten())
    }

    fn available(&self) -> bool {
        #[cfg(all(loom,feature="loom"))]
        return !self.ready.lock().unwrap().is_empty() || !self.spare.lock().unwrap().is_empty();
        #[cfg(not(all(loom,feature="loom")))]
        { !self.ready.is_empty() || !self.spare.is_empty() }
    }

    fn publish(&self, op: T, units: Range<usize>, floor: usize) {
        assert!(!units.is_empty());
        if self.end.load(Acquire) != 0 { return }
        self.live.fetch_add(1, Relaxed);
        self.push(Arc::new((op, units.end, floor.max(1),
            AtomicUsize::new(units.start), AtomicUsize::new(units.len()))));
        self.wake(false);
    }

    // Even an empty mask needs an RMW. An arm after it must see the push.
    // Each successful driver brings one more driver into the next wave.
    fn wake(&self, all: bool) {
        for (word, armed) in self.armed.iter().enumerate() {
            let mut left = if all { armed.swap(0,AcqRel) } else {
                let old = armed.fetch_update(AcqRel,Acquire,|m| Some(m & m.wrapping_sub(1))).unwrap();
                old & old.wrapping_neg()
            };
            while left != 0 {
                (self.ring)(word * usize::BITS as usize + left.trailing_zeros() as usize);
                if !all { return }
                left &= left - 1;
            }
        }
    }

    /// The host checks the same first cause before handing over queued output.
    pub fn failure(&self) -> Option<&Failure<K>> { self.cause.get() }

    pub fn fail(&self, cause:Failure<K>) {
        let _ = self.cause.set(cause);
        self.cancel()
    }

    fn retire(&self) {
        if self.live.fetch_sub(1,AcqRel) == 1 {
            let left = self.remaining.load(Acquire);
            if left == 0 { self.close(DONE) }
            else { self.fail(Failure::Lost(0..left as u64)) }
        }
    }

    /// Account for the entire input interval, including rejected rows.
    pub fn delivered<F,P,W>(&self, strip:&Stretch<F,P,W>) {
        assert!(strip.decided().is_some());
        assert!(strip.delivered.set(()).is_ok());
        let n = (strip.rows.end-strip.rows.start) as usize;
        self.remaining.fetch_update(AcqRel,Acquire,|v| v.checked_sub(n)).expect("extra rows");
    }

    pub fn seat(self:&Arc<Self>) -> Option<Worker<Arc<Self>>> {
        let id = self.issued.fetch_add(1,Relaxed);
        (id < self.seats.len()).then(|| Worker::bound(id,self.clone()))
    }

    fn close(&self, state: usize) {
        if self.end.compare_exchange(0, state, AcqRel, Acquire).is_ok() {
            self.wake(true);
        }
    }

    pub fn cancel(&self) {
        let _ = self.cause.set(Failure::Stuck(0..0,"cursor cancelled"));
        self.close(CANCELLED);
        while self.pop(true).is_some() {}
    }

    fn finish(&self, run: &Run<T>, n: usize, last: impl FnOnce(&T, &Push<'_,T>)) {
        if run.4.fetch_sub(n, AcqRel) == n {
            if self.end.load(Acquire) == 0 {
                last(&run.0, &|op, units, floor| self.publish(op, units, floor));
            }
            self.retire();
        }
    }

    /// Ready(true) means poll again, Ready(false) means successful end.
    /// All seat state is returned before the last-finisher callback.
    fn run(&self, seat: usize,
        take: impl FnOnce(&T, Range<usize>, &mut S, &Push<'_,T>) -> Result<(),K::Error>,
        last: impl FnOnce(&T, &Push<'_,T>),
    ) -> Poll<Result<bool,Failure<K>>> {
        let bits = usize::BITS as usize;
        let armed = &self.armed[seat / bits];
        let bit = 1usize << (seat % bits);
        let mut listening = false;
        let run = loop {
            let state = self.end.load(Acquire);
            if state != 0 {
                armed.fetch_and(!bit, AcqRel);
                return Poll::Ready(if state == DONE { Ok(false) } else { Err(self.cause.get().unwrap().clone()) })
            }
            if let Some(run) = self.pop(listening) { break run }
            if listening { return Poll::Pending }
            armed.fetch_or(bit, AcqRel);
            listening = true;
        };
        armed.fetch_and(!bit, AcqRel);
        self.drivers.fetch_add(1, AcqRel);
        let (op, end, floor, next, _) = &*run;
        // Only the queue entry owns the suffix. Give it back before
        // entering user code so the next prefix can run concurrently.
        let start = next.load(Relaxed);
        let grain = catch_unwind(AssertUnwindSafe(|| (self.grain)(op))).unwrap_or_else(|error| {
            self.cancel();
            resume_unwind(error)
        }).max(*floor);
        let mut size = ((end-start)/(2*self.seats.len())).max(grain).min(end-start);
        if end-start-size < grain { size = end-start; }
        next.store(start+size, Relaxed);
        let result = catch_unwind(AssertUnwindSafe(|| {
            if start+size < *end { self.push(run.clone()) }
            if self.available() { self.wake(false) }
            if self.end.load(Acquire) == 0 {
                let result = take(op, start..start+size, &mut self.seats[seat].lock().unwrap(),
                     &|op, units, floor| self.publish(op, units, floor));
                if let Err(e) = result { self.fail(Failure::Format(e)) }
            }
        }));
        if result.is_err() { self.cancel() }
        let finished = catch_unwind(AssertUnwindSafe(|| self.finish(&run, size, last)));
        if let Err(error) = result.and(finished) {
            self.cancel();
            resume_unwind(error)
        }
        // The departing caller might be the last one still driving.
        if self.drivers.fetch_sub(1, AcqRel) == 1 && self.available() { self.wake(true) }
        Poll::Ready(if self.end.load(Acquire) == CANCELLED { Err(self.cause.get().unwrap().clone()) } else { Ok(true) })
    }

    pub fn into_seats(self) -> impl Iterator<Item=S> {
        assert_eq!(self.end.load(Acquire), DONE);
        self.seats.into_iter().map(|s| s.into_inner().unwrap())
    }
}

impl<T,S,K:Kinds> Worker<Arc<Cursor<T,S,K>>> {
    pub fn run_one(&mut self,
        take:impl FnOnce(&T,Range<usize>,&mut S,&Push<'_,T>) -> Result<(),K::Error>,
        last:impl FnOnce(&T,&Push<'_,T>),
    ) -> Poll<Result<bool,Failure<K>>> {
        let (id,scan) = self.binding();
        scan.run(id,take,last)
    }
}

mod coverage;
pub use coverage::{Slot, Stretch};

#[cfg(test)]
mod tests;

mod reads;
pub use reads::{Await,Input};
