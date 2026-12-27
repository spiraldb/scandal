#![expect(
    clippy::disallowed_types,
    clippy::unwrap_used,
    reason = "Preserve poisoning of the memory ledger and pool registry on panic."
)]
//! A bank shared by host scans. Only one head can borrow until it
//! hands off, repays the debt or leaves. Returns wake outside the lock.
#[cfg(all(loom, feature = "loom"))]
use loom::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize},
};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::{Arc, Weak};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize},
};

type Wake = dyn Fn() + Send + Sync;
#[derive(Default)]
struct Book {
    borrower: Option<Weak<Wake>>,
    waiting: Vec<Weak<Wake>>,
}

pub struct Memory {
    total: usize,
    drawn: AtomicUsize,
    peak: AtomicUsize,
    slow: AtomicBool,
    book: Mutex<Book>,
}

pub struct Charge {
    bank: Arc<Memory>,
    bytes: usize,
}

fn wake(waiters: Vec<Weak<Wake>>) {
    for w in waiters {
        if let Some(f) = w.upgrade() {
            f()
        }
    }
}

impl Memory {
    pub fn new(total: usize) -> Arc<Self> {
        Arc::new(Self {
            total,
            drawn: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            slow: AtomicBool::new(false),
            book: Mutex::new(Book::default()),
        })
    }

    /// One live bank per host pool. The host identifies its pool by
    /// a stable address across scans. Keep only weak references here.
    pub fn shared(pool: usize, total: usize) -> Arc<Self> {
        static POOLS: std::sync::Mutex<Vec<(usize, Weak<Memory>)>> =
            std::sync::Mutex::new(Vec::new());
        let mut pools = POOLS.lock().unwrap();
        pools.retain(|(_, bank)| bank.strong_count() != 0);
        if let Some(bank) = pools
            .iter()
            .find_map(|(id, w)| (*id == pool).then(|| w.upgrade()).flatten())
        {
            return bank;
        }
        let bank = Self::new(total);
        pools.push((pool, Arc::downgrade(&bank)));
        bank
    }

    pub fn drawn(&self) -> usize {
        self.drawn.load(Relaxed)
    }
    pub fn peak(&self) -> usize {
        self.peak.load(Relaxed)
    }
    pub fn debt(&self) -> usize {
        self.drawn().saturating_sub(self.total)
    }
    pub fn capacity(&self) -> usize {
        self.total
    }

    pub fn available(&self) -> usize {
        self.total.saturating_sub(self.drawn())
    }

    pub fn empty(self: &Arc<Self>) -> Charge {
        Charge {
            bank: Arc::clone(self),
            bytes: 0,
        }
    }

    fn add(&self, bytes: usize) {
        let before = self.drawn.fetch_add(bytes, AcqRel);
        self.peak.fetch_max(before + bytes, Relaxed);
    }

    /// Ordinary credit is independent of head ownership. Only a refusal
    /// needs to register a waiter or claim the right to borrow.
    pub fn take(
        self: &Arc<Self>,
        bytes: usize,
        head: bool,
        owner: &Arc<Wake>,
        park: impl FnOnce(),
    ) -> Option<Charge> {
        let mut credit = self.empty();
        if credit.extend(bytes) {
            return Some(credit);
        }
        let mut b = self.book.lock().unwrap();
        self.slow.store(true, Release);
        // Pair with the subtract on return. Either the return sees slow
        // and waits for registration, or this recheck sees the refund.
        self.drawn.fetch_add(0, AcqRel);
        if credit.extend(bytes) {
            self.update(&b);
            return Some(credit);
        }
        let id = Arc::downgrade(owner);
        if !head
            || b.borrower
                .as_ref()
                .is_some_and(|w| w.strong_count() != 0 && !w.ptr_eq(&id))
        {
            park();
            if !b.waiting.iter().any(|w| w.ptr_eq(&id)) {
                b.waiting.push(id)
            }
            return None;
        }
        b.borrower = Some(id);
        self.add(bytes);
        credit.bytes = bytes;
        Some(credit)
    }

    fn update(&self, b: &Book) {
        self.slow
            .store(b.borrower.is_some() || !b.waiting.is_empty(), Release);
    }

    pub fn handoff(&self, owner: &Arc<Wake>) {
        if !self.slow.load(Acquire) {
            return;
        }
        let mut b = self.book.lock().unwrap();
        if b.borrower
            .as_ref()
            .is_some_and(|w| w.ptr_eq(&Arc::downgrade(owner)))
        {
            b.borrower = None;
            let waiters = std::mem::take(&mut b.waiting);
            self.update(&b);
            drop(b);
            wake(waiters)
        }
    }

    fn refund(&self, bytes: usize) {
        let left = self.drawn.fetch_sub(bytes, AcqRel) - bytes;
        if !self.slow.load(Acquire) {
            return;
        }
        let mut b = self.book.lock().unwrap();
        if left <= self.total && self.drawn() <= self.total {
            b.borrower = None
        } else if left > self.total && b.borrower.as_ref().is_some_and(|w| w.strong_count() != 0) {
            // Still in debt to the same head. Neither ordinary work nor
            // another head can use this refund. Preserve their registration
            // until repayment or handoff.
            return;
        }
        let waiters = std::mem::take(&mut b.waiting);
        self.update(&b);
        drop(b);
        wake(waiters)
    }
}

impl Charge {
    /// Growth never uses the head exception.
    pub fn extend(&mut self, extra: usize) -> bool {
        if extra == 0 {
            return true;
        }
        let mut n = self.bank.drawn();
        loop {
            if extra > self.bank.total.saturating_sub(n) {
                return false;
            }
            match self
                .bank
                .drawn
                .compare_exchange_weak(n, n + extra, AcqRel, Relaxed)
            {
                Ok(_) => break,
                Err(actual) => n = actual,
            }
        }
        self.bank.peak.fetch_max(n + extra, Relaxed);
        self.bytes += extra;
        true
    }

    /// Transfer the estimate into the allocations the operation made.
    /// Only a shortfall adds to the bank. Drop returns the unused part.
    pub fn split(&mut self, bytes: usize) -> Self {
        if bytes > self.bytes {
            self.bank.add(bytes - self.bytes)
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        Self {
            bank: Arc::clone(&self.bank),
            bytes,
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.bank.refund(self.bytes)
        }
    }
}
