//! A bank limits outstanding reads. This queue decides who performs them.
//! Only host threads touch the files. No runtime is needed to make progress.
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[cfg(all(loom, feature = "loom"))]
use loom::{sync::{Condvar, Mutex}, thread};
#[cfg(not(all(loom, feature = "loom")))]
use std::{sync::{Condvar, Mutex}, thread};

pub use scandal_next_core::Estimate;
use scandal_next_core::Link;
use depth::Depth;

#[cfg(test)]
mod tests;
#[cfg(all(test, not(loom)))]
mod sweep;
mod depth;

/// A packet returned by a cache-only attempt goes straight to a blocking
/// reader. It still holds the original bank reservation and its queue age.
pub struct Packet<T> {
    pub job: T,
    pub bytes: u64,
    pub local: bool,
}

impl<T> Packet<T> {
    // A polling host only needs a wake when the transfer dominates
    // latency. The partition checks its own turn budget on arrival.
    fn copy_bound(&self, link: Estimate) -> bool {
        self.local && link.bytes_per_s != 0 && self.bytes >= link.round_trip_bytes()
    }
}

/// Time only the transfer, excluding queueing, settlement and wake callbacks.
pub struct Transfer {
    pub start: u64,
    pub end: u64,
}

struct Queue<T> {
    pending: VecDeque<Packet<T>>,
    bytes: u64,
    threads: Vec<thread::JoinHandle<()>>,
    busy: usize,
    starting: usize,
    closed: bool,
    depth: Depth,
}

impl<T> Queue<T> {
    fn pop(&mut self) -> Option<Packet<T>> {
        let packet = self.pending.pop_front()?;
        self.bytes -= packet.bytes;
        Some(packet)
    }
}

struct Pool<T> {
    queue: Mutex<Queue<T>>,
    ready: Condvar,
    width: Arc<AtomicUsize>,
    link: Link,
    read: Box<dyn Fn(T, bool) -> Result<Option<Transfer>, T> + Send + Sync>,
    work: Box<dyn Fn(bool) + Send + Sync>,
    settled: Box<dyn Fn() + Send + Sync>,
}

/// Owned by the process or query, independently of any one scan. Closing
/// drains submitted work and joins all readers before releasing the host.
pub struct Readers<T>(Arc<Pool<T>>);

impl<T: Send + 'static> Readers<T> {
    /// The second argument to read is true on a helper. Only helpers can
    /// decline a packet. None is a packet that nobody waited for. Work signals a local packet and reports whether
    /// the link would allow a cache attempt. Every settlement (including
    /// a dropped token) dispatches the bank's wakes.
    pub fn new(
        slots: usize,
        read: impl Fn(T, bool) -> Result<Option<Transfer>, T> + Send + Sync + 'static,
        work: impl Fn(bool) + Send + Sync + 'static,
        settled: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        assert_ne!(slots, 0);
        Self(Arc::new(Pool {
            queue: Mutex::new(Queue {
                pending: VecDeque::new(), bytes: 0, threads: Vec::new(),
                depth: Depth::new(1, slots),
                busy: 0, starting: 0, closed: false,
            }),
            ready: Condvar::new(),
            width: Arc::new(AtomicUsize::new(1)),
            link: Link::default(),
            read: Box::new(read),
            work: Box::new(work),
            settled: Box::new(settled),
        }))
    }

    /// Reserve at most this much stack per blocking reader.
    pub const STACK: usize = 2 << 20;

    /// A host whose first reads must run concurrently (e.g. a barrier)
    /// can seed the search. Subsequent waves still measure the depth.
    pub fn starting_at(self, readers: usize) -> Self {
        self.0.queue.lock().unwrap().depth.start_at(readers);
        self.0.width.store(readers, Relaxed);
        self
    }

    /// A planning hint, never a reservation or permission to issue.
    pub fn width(&self) -> Arc<AtomicUsize> { self.0.width.clone() }

    /// A bank can outlive the query and its open files.
    pub fn submitter(&self) -> impl Fn(Vec<Packet<T>>) + Send + Sync + 'static {
        let pool = Arc::downgrade(&self.0);
        move |packets| {
            if let Some(pool) = pool.upgrade() { pool.submit(packets, false); }
        }
    }

    /// After registering for a wake, take at most one local packet. An
    /// asynchronous host supplies the cost of a turn on its runtime. Even
    /// a good prediction never authorizes a blocking syscall on that host.
    pub fn try_read(&self, turn_ns: Option<u64>) -> bool {
        let pool = &self.0;
        let mut queue = pool.queue.lock().unwrap();
        let Some(head) = queue.pending.front() else { return false };
        if !head.local || queue.closed { return false }
        if let Some(turn) = turn_ns {
            let link = pool.link.estimate();
            if !head.copy_bound(link) ||
                u128::from(head.bytes) * 1_000_000_000 >
                u128::from(turn.saturating_sub(link.latency_ns)) * u128::from(link.bytes_per_s)
            {
                return false;
            }
        }
        let packet = queue.pop().unwrap();
        drop(queue);
        pool.perform(packet, true);
        true
    }
}

impl<T> Drop for Readers<T> {
    fn drop(&mut self) { self.shutdown(); }
}

impl<T> Readers<T> {
    pub fn shutdown(&mut self) {
        let mut queue = self.0.queue.lock().unwrap();
        queue.closed = true;
        let threads = std::mem::take(&mut queue.threads);
        drop(queue);
        self.0.ready.notify_all();
        for reader in threads { drop(reader.join()); }
    }
}

impl<T: Send + 'static> Pool<T> {
    fn submit(self: &Arc<Self>, packets: Vec<Packet<T>>, retry: bool) {
        if packets.is_empty() { return }
        let link = self.link.estimate();
        let mut queue = self.queue.lock().unwrap();
        if queue.closed {
            drop(queue);
            drop(packets);
            return self.settle();
        }
        queue.bytes += packets.iter().map(|p| p.bytes).sum::<u64>();
        if retry {
            for packet in packets.into_iter().rev() { queue.pending.push_front(packet); }
        } else {
            queue.pending.extend(packets);
        }
        let head = queue.pending.front().unwrap();
        let local = head.local;
        let copy = head.copy_bound(link);
        self.recruit(&mut queue);
        if queue.threads.is_empty() {
            queue.bytes = 0;
            let lost = std::mem::take(&mut queue.pending);
            drop(queue);
            drop(lost);
            return self.settle();
        }
        drop(queue);
        if local { (self.work)(copy); }
    }

    // Never depend on a helper. A notified partition need not be polled again.
    fn recruit(self: &Arc<Self>, queue: &mut Queue<T>) {
        while queue.starting < queue.pending.len() && queue.busy + queue.starting < queue.depth.readers {
            if queue.threads.len() == queue.busy + queue.starting {
                let pool = self.clone();
                let reader = thread::Builder::new().stack_size(Readers::<T>::STACK).name("scandal-read".into()).spawn(move || pool.run());
                let Ok(reader) = reader else { break };
                queue.threads.push(reader);
            } else {
                self.ready.notify_one();
            }
            queue.starting += 1;
        }
    }

    fn run(self: Arc<Self>) {
        let mut queue = self.queue.lock().unwrap();
        loop {
            while queue.starting == 0 && !queue.closed {
                queue = self.ready.wait(queue).unwrap();
            }
            queue.starting = queue.starting.saturating_sub(1);
            // Keep the role until the queue drains. Dormant threads can
            // resume it without creating another OS thread.
            queue.busy += 1;
            while queue.busy <= queue.depth.readers && let Some(packet) = queue.pop() {
                let bytes = packet.bytes;
                drop(queue);
                let transfer = self.perform(packet, false);
                queue = self.queue.lock().unwrap();
                if queue.closed { continue }
                let busy = queue.busy;
                if let Some(t) = transfer {
                    let queued = queue.bytes;
                    let old = queue.depth.readers;
                    queue.depth.land(busy, bytes, t, queued, self.link.mean_ns(1));
                    if old != queue.depth.readers {
                        self.width.store(queue.depth.readers, Relaxed);
                    }
                }
                self.recruit(&mut queue);
            }
            queue.busy -= 1;
            if queue.closed { return }
        }
    }

    // Even if the read itself panics, dispatch the wakes from dropping it.
    // A host callback must not unwind past the reader's busy count.
    fn settle(&self) {
        let _ = catch_unwind(AssertUnwindSafe(&self.settled));
    }

    fn perform(self: &Arc<Self>, packet: Packet<T>, helper: bool) -> Option<Transfer> {
        let Packet { job, bytes, .. } = packet;
        let transfer = match catch_unwind(AssertUnwindSafe(|| (self.read)(job, helper))) {
            Ok(Ok(t)) => t.inspect(|t| self.link.land(bytes, t.start, t.start, t.end)),
            Ok(Err(job)) if helper => {
                self.submit(vec![Packet { job, bytes, local: false }], true);
                return None
            }
            // Dropping a packet on error or unwind fails its read.
            _ => None
        };
        self.settle();
        transfer
    }
}
