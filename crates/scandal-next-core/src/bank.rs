//! A slot exists only in an issued Read. A refusal puts a weak route at
//! the back of the line. Ask without holding the bank or the previous gate.
use std::collections::VecDeque;
use std::sync::{Arc,Weak};
use std::panic::{AssertUnwindSafe,catch_unwind,resume_unwind};

use crate::seam::{Kinds,Read,Route};
use crate::{Budget,engine::lock};

use std::sync::atomic::Ordering::Relaxed;
#[cfg(all(loom, feature="loom"))]
pub(crate) use loom::sync::atomic::AtomicUsize;
#[cfg(not(all(loom, feature="loom")))]
pub(crate) use std::sync::atomic::AtomicUsize;

// Admission and draws are serialized at the bank. Refunds from the
// last owner may arrive outside either lock, including during unwind.
#[derive(Default)]
pub(crate) struct Balance {
    drawn: AtomicUsize,
    pub(crate) issued: AtomicUsize,
    pub(crate) parked: crossbeam_queue::SegQueue<Weak<dyn Fn()+Send+Sync>>,
    #[cfg(feature="counts")]
    pub bytes: AtomicUsize,
}

impl Balance {
    pub(crate) fn released(&self) {
        for _ in 0..self.parked.len() {
            if let Some(wake) = self.parked.pop().and_then(|w|w.upgrade()) { wake() }
        }
    }
    pub fn give(&self, n:usize) { self.drawn.fetch_sub(n,Relaxed); self.released() }
    pub fn draw(&self, n:usize) -> usize { self.drawn.fetch_add(n,Relaxed)+n }
}

pub struct Bank<K: Kinds> {
    device: Option<Box<dyn Fn(Vec<Read<K>>) + Send + Sync>>,
    pending: Vec<Read<K>>,
    memory: usize,
    pub(crate) balance: Arc<Balance>,
    pub(crate) flying: usize,
    slots: usize,
    taken: usize,
    queue: VecDeque<Weak<dyn Route<K>>>,
}

impl<K: Kinds> Bank<K> {
    /// All scans on this bank share one nonblocking submission function
    /// and one clock domain. Keep the receiver live until the last landing.
    pub fn new(memory: usize, slots: usize, submit: impl Fn(Vec<Read<K>>) + Send + Sync + 'static) -> Self {
        Self { device: Some(Box::new(submit)), pending: vec![], memory, balance: Arc::default(),
            flying:0, slots, taken: 0, queue: VecDeque::new() }
    }

    pub fn memory(&self) -> usize { self.memory }
    pub fn drawn(&self) -> usize { self.balance.drawn.load(Relaxed) }
    pub fn taken(&self) -> usize { self.taken+self.balance.issued.load(Relaxed) }
    pub fn set_memory(&mut self, bytes: usize) { self.memory = bytes; }

    pub fn audit(&self) -> Result<(), &'static str> {
        if self.taken() > self.slots { return Err("overdrawn slots"); }
        Ok(())
    }

    pub(crate) fn draw(&mut self, n: usize) { self.balance.draw(n); }
    pub(crate) fn give(&mut self, n: usize) { self.balance.give(n); }
    pub(crate) fn available(&self) -> usize { self.memory.saturating_sub(self.drawn()) }
    pub(crate) fn slots(&self) -> usize { self.slots }
    pub(crate) fn full(&self) -> bool { self.taken() == self.slots }

    pub(crate) fn ask_later(&mut self, scan: &Arc<dyn Route<K>>) {
        let route = Arc::downgrade(scan);
        if !self.queue.iter().any(|q| q.ptr_eq(&route)) { self.queue.push_back(route); }
    }

    pub(crate) fn fly(&mut self, n: usize) {
        assert!(!self.full());
        self.taken += 1;
        #[cfg(feature="counts")]
        { self.balance.bytes.fetch_add(n,Relaxed); }
        self.flying += n;
        self.draw(n);
    }

    pub(crate) fn landed(&mut self, n: usize) -> usize {
        self.taken -= n;
        self.balance.released();
        self.queue.len()
    }

    // A synchronous completion or rejection can free another slot. Leave
    // its reads for the current submitter, so callbacks never nest. Even
    // on unwind, hand off every committed wave and restore the device.
    pub(crate) fn submit(bank: &Budget<K>, mut reads: Vec<Read<K>>) {
        if reads.is_empty() { return; }
        let device = {
            let mut b = lock(bank);
            let Some(device) = b.device.take() else {
                b.pending.extend(reads);
                return;
            };
            device
        };
        let mut panic = None;
        loop {
            if let Err(e) = catch_unwind(AssertUnwindSafe(|| device(reads))) {
                panic.get_or_insert(e);
            }
            let mut b = lock(bank);
            if b.pending.is_empty() {
                b.device = Some(device);
                break;
            }
            reads = std::mem::take(&mut b.pending);
        }
        if let Some(e) = panic { resume_unwind(e); }
    }

    pub(crate) fn refill(bank: &Budget<K>, count: usize, now: u64) {
        let mut reads = vec![];
        for _ in 0..count {
            let route = {
                let mut b = lock(bank);
                if b.full() { break; }
                b.queue.pop_front()
            };
            let Some(route) = route else { break };
            if let Some(scan) = route.upgrade() { reads.extend(scan.ask(now)); }
        }
        Self::submit(bank,reads);
    }
}

impl<K: Kinds> Bank<K> {
    /// Subscribe before retrying. A concurrent return either finds us
    /// here or is already visible to that retry.
    pub fn on_release(&self, wake:&Arc<dyn Fn()+Send+Sync>) {
        self.balance.parked.push(Arc::downgrade(wake));
    }

    /// One reservation covers all the columns delivered together.
    pub fn fund_handoff(&self, bytes:usize, required:bool) -> Option<impl FnOnce() + Send + Sync + use<K>> {
        assert!(bytes > 0);
        if !required && self.drawn()!=0 && bytes>self.available() { return None }
        self.balance.draw(bytes);
        let charge = crate::engine::credit::Charge::direct(&self.balance,bytes,false);
        Some(move || drop(charge))
    }
}
