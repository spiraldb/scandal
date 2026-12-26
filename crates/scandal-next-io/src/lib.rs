//! A bank limits outstanding reads. This queue decides who performs them.
//! Only host threads touch the files. No runtime is needed to make progress.
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

#[cfg(all(loom, feature = "loom"))]
use loom::{sync::{Condvar, Mutex}, thread};
#[cfg(not(all(loom, feature = "loom")))]
use std::{sync::{Condvar, Mutex}, thread};

pub use scandal_next_core::Estimate;
use scandal_next_core::Link;

#[cfg(test)]
mod tests;
#[cfg(all(test, not(loom)))]
mod sweep;
#[cfg(all(test, not(loom)))]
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
    threads: Vec<thread::JoinHandle<()>>,
    busy: usize,
    starting: usize,
    closed: bool,
}

struct Pool<T> {
    slots: usize,
    queue: Mutex<Queue<T>>,
    ready: Condvar,
    link: Link,
    local_ns: u64,
    read: Box<dyn Fn(T, bool) -> Result<Transfer, T> + Send + Sync>,
    work: Box<dyn Fn(bool) + Send + Sync>,
    settled: Box<dyn Fn() + Send + Sync>,
}

/// Owned by the process or query, independently of any one scan. Closing
/// drains submitted work and joins all readers before releasing the host.
pub struct Readers<T>(Arc<Pool<T>>);

impl<T: Send + 'static> Readers<T> {
    /// The second argument to read is true on a helper. Only helpers can
    /// decline a packet. Work signals a local packet and reports whether
    /// the link would allow a cache attempt. Every settlement (including
    /// a dropped token) dispatches the bank's wakes.
    pub fn new(
        slots: usize,
        read: impl Fn(T, bool) -> Result<Transfer, T> + Send + Sync + 'static,
        work: impl Fn(bool) + Send + Sync + 'static,
        settled: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        Self::on_link(slots, Estimate::default(), read, work, settled)
    }

    /// A host with a local device estimate can distinguish a cached
    /// transfer from a backlog of reads waiting on a slower device.
    pub fn on_link(
        slots: usize,
        local: Estimate,
        read: impl Fn(T, bool) -> Result<Transfer, T> + Send + Sync + 'static,
        work: impl Fn(bool) + Send + Sync + 'static,
        settled: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        assert_ne!(slots, 0);
        Self(Arc::new(Pool {
            slots,
            queue: Mutex::new(Queue {
                pending: VecDeque::new(), threads: Vec::new(),
                busy: 0, starting: 0, closed: false,
            }),
            ready: Condvar::new(),
            link: Link::new(local),
            local_ns: local.latency_ns,
            read: Box::new(read),
            work: Box::new(work),
            settled: Box::new(settled),
        }))
    }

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
        let packet = queue.pending.pop_front().unwrap();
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
        if retry {
            for packet in packets.into_iter().rev() { queue.pending.push_front(packet); }
        } else {
            queue.pending.extend(packets);
        }
        let head = queue.pending.front().unwrap();
        // The current readers cover one service interval at measured drain.
        // A longer queue recruits the excess. Unknown and latency-bound
        // devices can use all outstanding slots. Never depend on a helper:
        // a notified partition need not ever be polled again.
        let local = head.local;
        let copy = head.copy_bound(link);
        let cover = if copy && queue.busy != 0 && head.bytes != 0 {
            let bytes = u128::from(link.bytes_per_s) * u128::from(self.link.mean_ns(1));
            (bytes / 1_000_000_000 / u128::from(head.bytes)).min(queue.busy as u128) as usize
        } else { 0 };
        let demand = queue.pending.len().saturating_sub(cover).max(1);
        // One transfer plus enough overlapping waits to fill a round
        // trip. Damp the latency ratio: short bursts on cached files
        // can look like a slow device, and each extra reader persists.
        // Without a local estimate only the bank caps us.
        let mut limit = self.slots;
        if self.local_ns != 0 {
            let waits = link.round_trip_bytes().div_ceil(head.bytes.max(1))
                .min(link.latency_ns.div_ceil(self.local_ns).isqrt());
            limit = limit.min(usize::try_from(waits).unwrap_or(usize::MAX).saturating_add(1));
        }
        while queue.starting < demand && queue.busy + queue.starting < limit {
            if queue.threads.len() == queue.busy + queue.starting {
                let pool = self.clone();
                let reader = thread::Builder::new().name("scandal-read".into()).spawn(move || pool.run());
                let Ok(reader) = reader else { break };
                queue.threads.push(reader);
            } else {
                self.ready.notify_one();
            }
            queue.starting += 1;
        }
        if queue.threads.is_empty() {
            let lost = std::mem::take(&mut queue.pending);
            drop(queue);
            drop(lost);
            return self.settle();
        }
        drop(queue);
        if local { (self.work)(copy); }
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
            while let Some(packet) = queue.pending.pop_front() {
                drop(queue);
                self.perform(packet, false);
                queue = self.queue.lock().unwrap();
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

    fn perform(self: &Arc<Self>, packet: Packet<T>, helper: bool) {
        let Packet { job, bytes, .. } = packet;
        match catch_unwind(AssertUnwindSafe(|| (self.read)(job, helper))) {
            Ok(Ok(Transfer { start, end })) => self.link.land(bytes, start, start, end),
            Ok(Err(job)) if helper => return self.submit(vec![Packet { job, bytes, local: false }], true),
            // Dropping a packet on error or unwind fails its read.
            _ => {}
        }
        self.settle();
    }
}
