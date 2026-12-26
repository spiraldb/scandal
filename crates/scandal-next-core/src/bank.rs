//! A slot exists only in an issued Read. A refusal puts a weak route at
//! the back of the line. Ask without holding the bank or the previous gate.
use std::collections::VecDeque;
use std::sync::{Arc,Weak};
use std::panic::{AssertUnwindSafe,catch_unwind,resume_unwind};

use crate::seam::{Kinds,Read,Route};
use crate::{Budget,engine::lock};

pub struct Bank<K: Kinds> {
    device: Option<Box<dyn Fn(Vec<Read<K>>) + Send + Sync>>,
    pending: Vec<Read<K>>,
    memory: usize,
    drawn: usize,
    #[cfg(feature="counts")]
    pub(crate) bytes: usize,
    #[cfg(feature="counts")]
    pub(crate) flying: usize,
    slots: usize,
    taken: usize,
    queue: VecDeque<Weak<dyn Route<K>>>,
}

impl<K: Kinds> Bank<K> {
    /// All scans on this bank share one nonblocking submission function
    /// and one clock domain. Keep the receiver live until the last landing.
    pub fn new(memory: usize, slots: usize, submit: impl Fn(Vec<Read<K>>) + Send + Sync + 'static) -> Self {
        Self { device: Some(Box::new(submit)), pending: vec![], memory, drawn: 0,
            #[cfg(feature="counts")]
            bytes:0,
            #[cfg(feature="counts")]
            flying:0, slots, taken: 0, queue: VecDeque::new() }
    }

    pub(crate) fn memory(&self) -> usize { self.memory }
    pub fn drawn(&self) -> usize { self.drawn }
    pub fn taken(&self) -> usize { self.taken }
    pub fn set_memory(&mut self, bytes: usize) { self.memory = bytes; }

    pub fn audit(&self) -> Result<(), &'static str> {
        if self.taken > self.slots { return Err("overdrawn slots"); }
        Ok(())
    }

    pub(crate) fn draw(&mut self, n: usize) { self.drawn += n; }
    pub(crate) fn give(&mut self, n: usize) { self.drawn -= n; }
    pub(crate) fn available(&self) -> usize { self.memory.saturating_sub(self.drawn) }
    pub(crate) fn slots(&self) -> usize { self.slots }
    pub(crate) fn full(&self) -> bool { self.taken == self.slots }

    pub(crate) fn ask_later(&mut self, scan: &Arc<dyn Route<K>>) {
        let route = Arc::downgrade(scan);
        if !self.queue.iter().any(|q| q.ptr_eq(&route)) { self.queue.push_back(route); }
    }

    pub(crate) fn fly(&mut self, n: usize) {
        assert!(!self.full());
        self.taken += 1;
        #[cfg(feature="counts")]
        { self.bytes += n; self.flying += n; }
        self.draw(n);
    }

    pub(crate) fn landed(&mut self, n: usize) -> usize {
        self.taken -= n;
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
