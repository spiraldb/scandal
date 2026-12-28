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
    waiting: Vec<Waiter>,
}

pub struct Memory {
    total: AtomicUsize,
    drawn: AtomicUsize,
    peak: AtomicUsize,
    slow: AtomicBool,
    book: Mutex<Book>,
}

pub struct Charge {
    bank: Arc<Memory>,
    bytes: usize,
}

/// The bank registers one half before unlocking. The caller publishes
/// its continuation and releases its own locks before calling park.
/// Whichever arrives second delivers the wake.
#[derive(Debug)]
#[must_use]
pub struct Waiter {
    owner: Weak<Wake>,
    ready: Arc<AtomicBool>,
}

impl Waiter {
    pub fn park(self) {
        if self.ready.swap(true, AcqRel)
            && let Some(wake) = self.owner.upgrade()
        {
            wake()
        }
    }
}

fn wake(waiters: Vec<Waiter>) {
    for waiter in waiters {
        waiter.park();
    }
}

impl Memory {
    pub fn new(total: usize) -> Arc<Self> {
        Arc::new(Self {
            total: AtomicUsize::new(total),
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
            // Keep outstanding credit in the same ledger. Increasing
            // capacity can satisfy a waiter just like a refund.
            let old = bank.total.swap(total, AcqRel);
            drop(pools);
            if total > old {
                bank.refund(0);
            }
            return bank;
        }
        let bank = Self::new(total);
        pools.push((pool, Arc::downgrade(&bank)));
        bank
    }

    pub fn capacity(&self) -> usize {
        self.total.load(Acquire)
    }
    pub fn drawn(&self) -> usize {
        self.drawn.load(Relaxed)
    }
    pub fn peak(&self) -> usize {
        self.peak.load(Relaxed)
    }
    pub fn debt(&self) -> usize {
        self.drawn().saturating_sub(self.capacity())
    }
    pub fn available(&self) -> usize {
        self.capacity().saturating_sub(self.drawn())
    }

    /// A gate needs room before it knows the size of the next operation.
    /// Subscribe once per caller, with the same refund handshake as take.
    pub fn available_or_wait(&self, owner: &Arc<Wake>) -> bool {
        if self.available() != 0 {
            return true;
        }
        let mut b = self.book.lock().unwrap();
        self.slow.store(true, Release);
        self.drawn.fetch_add(0, AcqRel);
        if self.available() != 0 {
            self.update(&b);
            return true;
        }
        let id = Arc::downgrade(owner);
        if !b
            .waiting
            .iter()
            .any(|w| w.owner.ptr_eq(&id) && w.ready.load(Acquire))
        {
            b.waiting.push(Waiter {
                owner: id,
                ready: Arc::new(AtomicBool::new(true)),
            });
        }
        false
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
    ) -> Result<Charge, Waiter> {
        let mut credit = self.empty();
        if credit.extend(bytes) {
            return Ok(credit);
        }
        let mut b = self.book.lock().unwrap();
        self.slow.store(true, Release);
        // Pair with the subtract on return. Either the return sees slow
        // and waits for registration, or this recheck sees the refund.
        self.drawn.fetch_add(0, AcqRel);
        if credit.extend(bytes) {
            self.update(&b);
            return Ok(credit);
        }
        let id = Arc::downgrade(owner);
        if !head
            || b.borrower
                .as_ref()
                .is_some_and(|w| w.strong_count() != 0 && !w.ptr_eq(&id))
        {
            let ready = Arc::new(AtomicBool::new(false));
            b.waiting.push(Waiter {
                owner: Weak::clone(&id),
                ready: Arc::clone(&ready),
            });
            return Err(Waiter { owner: id, ready });
        }
        b.borrower = Some(id);
        self.add(bytes);
        credit.bytes = bytes;
        Ok(credit)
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
        let total = self.total.load(Acquire);
        if left <= total && self.drawn() <= total {
            b.borrower = None
        } else if left > total && b.borrower.as_ref().is_some_and(|w| w.strong_count() != 0) {
            // Only this borrower can make progress. Preserve registrations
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
            if extra > self.bank.total.load(Acquire).saturating_sub(n) {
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

    /// Reconcile an estimate with the allocations the operation made.
    pub fn cover(&mut self, total: usize) -> bool {
        self.extend(total.saturating_sub(self.bytes))
    }

    /// Transfer only credit already admitted by the bank.
    pub fn split(&mut self, bytes: usize) -> Option<Self> {
        self.bytes = self.bytes.checked_sub(bytes)?;
        Some(Self {
            bank: Arc::clone(&self.bank),
            bytes,
        })
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.bank.refund(self.bytes)
        }
    }
}

#[cfg(all(test, not(loom)))]
#[test]
fn parking_can_return_the_last_credit() {
    let bank = Memory::new(1);
    let calls = Arc::new(AtomicUsize::new(0));
    let called = calls.clone();
    let owner: Arc<Wake> = Arc::new(move || {
        called.fetch_add(1, Relaxed);
    });
    let charge = bank.take(1, false, &owner).unwrap();
    let Err(waiter) = bank.take(1, false, &owner) else {
        panic!()
    };
    drop(charge);
    assert_eq!(calls.load(Relaxed), 0);
    waiter.park();
    assert_eq!(calls.load(Relaxed), 1);
}

#[cfg(all(test, not(loom)))]
#[test]
fn a_live_pool_observes_smaller_and_larger_limits() {
    let calls = Arc::new(AtomicUsize::new(0));
    let pool = Arc::as_ptr(&calls) as usize;
    let bank = Memory::shared(pool, 10);
    let called = calls.clone();
    let owner: Arc<Wake> = Arc::new(move || {
        called.fetch_add(1, Relaxed);
    });
    let charge = bank.take(8, false, &owner).unwrap();
    let next = Memory::shared(pool, 5);
    assert_eq!(next.debt(), 3);
    let Err(waiter) = next.take(1, false, &owner) else {
        panic!()
    };
    waiter.park();
    let larger = Memory::shared(pool, 12);
    assert_eq!(calls.load(Relaxed), 1);
    assert!(Arc::ptr_eq(&bank, &larger));
    assert_eq!(bank.available(), 4);
    drop(charge);
    assert_eq!(bank.available(), 12);
}
