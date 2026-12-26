//! Prefix work. Only run_one can publish children, and the parent stays
//! counted until both the take and its last-finisher continuation return.
use std::ops::Range;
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
pub struct Cursor<T,S> {
    ready: SegQueue<Arc<Run<T>>>,
    spare: SegQueue<Arc<Run<T>>>,
    idle: fn(&T)->bool,
    grain: Box<dyn Fn(&T)->usize + Send + Sync>,
    seats: Vec<Mutex<S>>,
    drivers: AtomicUsize,
    live: AtomicUsize,
    end: AtomicUsize,
    armed: AtomicUsize,
    ring: Box<dyn Fn(usize) + Send + Sync>,
}

impl<T,S> Cursor<T,S> {
    pub fn new(seats: Vec<S>, ring: impl Fn(usize) + Send + Sync + 'static,
               op: T, units: Range<usize>, floor: usize) -> Self {
        assert!((1..=usize::BITS as usize).contains(&seats.len()));
        let scan = Self {
            ready: Default::default(),
            spare: Default::default(),
            idle: |_| false,
            grain: Box::new(|_| 1),
            seats: seats.into_iter().map(Mutex::new).collect(),
            drivers: AtomicUsize::new(0),
            live: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
            armed: AtomicUsize::new(0),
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
        let mask = if all {
            self.armed.swap(0, AcqRel)
        } else {
            let mut old = self.armed.load(Acquire);
            while let Err(m) = self.armed.compare_exchange_weak(old, old & old.wrapping_sub(1), AcqRel, Acquire) {
                old = m;
            }
            old & old.wrapping_neg()
        };
        let mut left = mask;
        while left != 0 {
            (self.ring)(left.trailing_zeros() as usize);
            left &= left - 1;
        }
    }

    fn close(&self, state: usize) {
        if self.end.compare_exchange(0, state, AcqRel, Acquire).is_ok() {
            self.wake(true);
        }
    }

    pub fn cancel(&self) {
        self.close(CANCELLED);
        while self.pop(true).is_some() {}
    }

    fn finish(&self, run: &Run<T>, n: usize, last: impl FnOnce(&T, &Push<'_,T>)) {
        if run.4.fetch_sub(n, AcqRel) == n {
            if self.end.load(Acquire) == 0 {
                last(&run.0, &|op, units, floor| self.publish(op, units, floor));
            }
            if self.live.fetch_sub(1, AcqRel) == 1 { self.close(DONE) }
        }
    }

    /// Ready(true) means poll again, Ready(false) means successful end.
    /// All seat state is returned before the last-finisher callback.
    pub fn run_one(&self, seat: usize,
        take: impl FnOnce(&T, Range<usize>, &mut S, &Push<'_,T>),
        last: impl FnOnce(&T, &Push<'_,T>),
    ) -> Poll<Result<bool,()>> {
        let bit = 1usize << seat;
        let mut listening = false;
        let run = loop {
            let state = self.end.load(Acquire);
            if state != 0 {
                self.armed.fetch_and(!bit, AcqRel);
                return Poll::Ready(if state == DONE { Ok(false) } else { Err(()) })
            }
            if let Some(run) = self.pop(listening) { break run }
            if listening { return Poll::Pending }
            self.armed.fetch_or(bit, AcqRel);
            listening = true;
        };
        self.armed.fetch_and(!bit, AcqRel);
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
                take(op, start..start+size, &mut self.seats[seat].lock().unwrap(),
                     &|op, units, floor| self.publish(op, units, floor));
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
        Poll::Ready(if self.end.load(Acquire) == CANCELLED { Err(()) } else { Ok(true) })
    }

    pub fn into_seats(self) -> impl Iterator<Item=S> {
        assert_eq!(self.end.load(Acquire), DONE);
        self.seats.into_iter().map(|s| s.into_inner().unwrap())
    }
}

/// The decision and column installation each set one bit. The second
/// publisher acquires the first value and alone subtracts the overlap.
pub struct Stretch<F> {
    pub rows: Range<u64>,
    pub decided: OnceLock<F>,
    arrivals: Vec<AtomicUsize>,
}

impl<F> Stretch<F> {
    pub fn new(rows: Range<u64>, columns: usize) -> Self {
        Self { rows, decided: OnceLock::new(),
            arrivals: (0..columns).map(|_| AtomicUsize::new(0)).collect() }
    }

    pub fn settle(&self, facts: F, mut cover: impl FnMut(usize)) {
        assert!(self.decided.set(facts).is_ok());
        for (i, pair) in self.arrivals.iter().enumerate() {
            if pair.fetch_or(1, AcqRel) == 2 { cover(i) }
        }
    }

    pub fn installed(&self, column: usize) -> bool {
        self.arrivals[column].fetch_or(2, AcqRel) == 1
    }
}

/// A page's key and coverage travel with its single assignment.
pub struct Slot<T,W=()> {
    users: Mutex<Vec<W>>,
    pub rows: Range<u64>,
    pub value: OnceLock<T>,
    left: AtomicUsize,
}

impl<T,W> Slot<T,W> {
    pub fn new(rows: Range<u64>) -> Self {
        Self { users: Mutex::default(), left: AtomicUsize::new((rows.end-rows.start).try_into().unwrap()),
               rows, value: OnceLock::new() }
    }

    /// Subscribe or consume. The first subscriber starts the maker.
    pub fn require(&self, user: W, start: impl FnOnce(), ready: impl FnOnce(W)) {
        let mut users = self.users.lock().unwrap();
        if self.value.get().is_some() {
            drop(users);
            return ready(user)
        }
        users.push(user);
        let first = users.len() == 1;
        drop(users);
        if first { start() }
    }

    pub fn land(&self, value: T, ready: impl Fn(W)) {
        let mut users = self.users.lock().unwrap();
        assert!(self.value.set(value).is_ok());
        let detached = std::mem::take(&mut *users);
        drop(users);
        detached.into_iter().for_each(ready);
    }

    pub fn cover(&self, rows: &Range<u64>) -> bool {
        let n = self.rows.end.min(rows.end).saturating_sub(self.rows.start.max(rows.start)) as usize;
        n != 0 && self.left.fetch_sub(n, AcqRel) == n
    }
}

#[cfg(test)]
mod tests;
