//! A read slot exists only in an issued Read. A grant returns its bytes when it is dropped.
//! Both returns bypass the lock and wake whoever asked for it.
use std::sync::{Arc, Weak};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::Ordering::Relaxed;
#[cfg(all(loom, feature="loom"))]
use loom::sync::{atomic::AtomicUsize, Mutex, MutexGuard};
#[cfg(not(all(loom, feature="loom")))]
use std::sync::{atomic::AtomicUsize, Mutex, MutexGuard};

use crate::{Budget, Counted};
use crate::seam::{Kinds, Read};

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().counted().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
pub(crate) struct Balance {
    drawn: AtomicUsize,
    pub issued: AtomicUsize,
    parked: crossbeam_queue::SegQueue<Weak<dyn Fn()+Send+Sync>>,
}

impl Balance {
    pub fn released(&self) {
        for _ in 0..self.parked.len() {
            if let Some(wake) = self.parked.pop().and_then(|w| w.upgrade()) { wake() }
        }
    }
}

struct Charge(Arc<Balance>, usize);

impl Drop for Charge {
    fn drop(&mut self) {
        self.0.drawn.fetch_sub(self.1, Relaxed);
        self.0.released()
    }
}

pub struct Bank<K: Kinds> {
    device: Option<Box<dyn Fn(Vec<Read<K>>) + Send + Sync>>,
    pending: Vec<Read<K>>,
    memory: usize,
    pub(crate) balance: Arc<Balance>,
    slots: usize,
}

impl<K: Kinds> Bank<K> {
    /// All scans on this bank share one nonblocking submission function
    /// and one clock domain. Keep the receiver live until the last landing.
    pub fn new(memory: usize, slots: usize, submit: impl Fn(Vec<Read<K>>) + Send + Sync + 'static) -> Self {
        Self { device: Some(Box::new(submit)), pending: vec![], memory, balance: Arc::default(), slots }
    }

    pub fn drawn(&self) -> usize { self.balance.drawn.load(Relaxed) }
    pub fn taken(&self) -> usize { self.balance.issued.load(Relaxed) }
    pub fn slots(&self) -> usize { self.slots }
    pub(crate) fn full(&self) -> bool { self.taken() == self.slots }

    /// Subscribe before retrying. A concurrent return either finds us
    /// here or is already visible to that retry.
    pub fn on_release(&self, wake: &Arc<dyn Fn()+Send+Sync>) {
        self.balance.parked.push(Arc::downgrade(wake));
    }

    /// One reservation covers all the columns delivered together.
    pub fn fund_handoff(&self, bytes: usize, required: bool) -> Option<impl FnOnce() + Send + Sync + use<K>> {
        assert!(bytes > 0);
        if !required && self.drawn() != 0 && bytes > self.memory.saturating_sub(self.drawn()) { return None }
        self.balance.drawn.fetch_add(bytes, Relaxed);
        let charge = Charge(self.balance.clone(), bytes);
        Some(move || drop(charge))
    }

    // A synchronous completion can lead to another issue. Leave its
    // reads for the current submitter, so callbacks never nest. Even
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
}
