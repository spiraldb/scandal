#![expect(
    clippy::disallowed_types,
    clippy::unwrap_used,
    reason = "Preserve poisoning of the memory ledger and pool registry on panic."
)]
//! Each client identifies one delivery head and the work it needs.
//! That path can always borrow. Only speculative work waits for room.
#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize},
};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::{Arc, Weak};
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize},
};

type Wake = dyn Fn() + Send + Sync;
/// Mirrors admitted credit, including temporary overdrafts. Implementations
/// must not fail, wait for credit or call back into the bank.
pub trait MemoryAccount: Send + Sync {
    fn grow(&self, bytes: usize);
    fn shrink(&self, bytes: usize);
}

pub struct Memory {
    account: Option<Box<dyn MemoryAccount>>,
    total: AtomicUsize,
    drawn: AtomicUsize,
    peak: AtomicUsize,
    slow: AtomicBool,
    waiting: Mutex<Vec<Waiter>>,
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
    // A paused client can keep the bank overdrawn indefinitely. One wake
    // covers all published work of an owner. Keep every unfinished handshake.
    fn subscribed(waiting: &mut Vec<Self>, owner: &Weak<Wake>) -> bool {
        let mut found = false;
        waiting.retain(|w| {
            if w.owner.strong_count() == 0 {
                return false;
            }
            if w.owner.ptr_eq(owner) && w.ready.load(Acquire) {
                return !std::mem::replace(&mut found, true);
            }
            true
        });
        found
    }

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
        Self::create(total, None)
    }

    /// A private bank with host accounting, shared by cloning its handle.
    pub fn accounted(total: usize, account: impl MemoryAccount + 'static) -> Arc<Self> {
        Self::create(total, Some(Box::new(account)))
    }

    /// Keep outstanding charges and retry waiters when capacity grows.
    pub fn resize(&self, total: usize) {
        if self.total.swap(total, AcqRel) < total {
            self.refund(0);
        }
    }

    fn create(total: usize, account: Option<Box<dyn MemoryAccount>>) -> Arc<Self> {
        Arc::new(Self {
            account,
            total: AtomicUsize::new(total),
            drawn: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            slow: AtomicBool::new(false),
            waiting: Mutex::default(),
        })
    }

    /// One live bank per host pool. The host identifies its pool by
    /// a stable address across scans. Keep only weak references here.
    pub fn shared(pool: usize, total: usize) -> Arc<Self> {
        Self::pool(pool, total, None)
    }

    /// Supply one host reservation per live pool. All users of a pool must
    /// agree on its accounting, as the first registration owns the ledger.
    pub fn shared_accounted(
        pool: usize,
        total: usize,
        account: impl MemoryAccount + 'static,
    ) -> Arc<Self> {
        Self::pool(pool, total, Some(Box::new(account)))
    }

    fn pool(pool: usize, total: usize, account: Option<Box<dyn MemoryAccount>>) -> Arc<Self> {
        static POOLS: std::sync::Mutex<Vec<(usize, Weak<Memory>)>> =
            std::sync::Mutex::new(Vec::new());
        let mut pools = POOLS.lock().unwrap();
        pools.retain(|(_, bank)| bank.strong_count() != 0);
        if let Some(bank) = pools
            .iter()
            .find_map(|(id, w)| (*id == pool).then(|| w.upgrade()).flatten())
        {
            drop(pools);
            bank.resize(total);
            return bank;
        }
        let bank = Self::create(total, account);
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
        let mut b = self.waiting.lock().unwrap();
        self.slow.store(true, Release);
        self.drawn.fetch_add(0, AcqRel);
        if self.available() != 0 {
            self.slow.store(!b.is_empty(), Release);
            return true;
        }
        let id = Arc::downgrade(owner);
        if !Waiter::subscribed(&mut b, &id) {
            b.push(Waiter {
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
        self.admitted(before, bytes);
    }

    fn admitted(&self, before: usize, bytes: usize) {
        self.peak.fetch_max(before + bytes, Relaxed);
        if let Some(account) = &self.account {
            account.grow(bytes);
        }
    }

    /// The client has established that these bytes serve its head.
    pub fn borrow(self: &Arc<Self>, bytes: usize) -> Charge {
        self.add(bytes);
        Charge {
            bank: Arc::clone(self),
            bytes,
        }
    }

    pub fn take(
        self: &Arc<Self>,
        bytes: usize,
        head: bool,
        owner: &Arc<Wake>,
    ) -> Result<Charge, Waiter> {
        if head {
            return Ok(self.borrow(bytes));
        }
        let mut credit = self.empty();
        if credit.extend(bytes) {
            return Ok(credit);
        }
        let mut b = self.waiting.lock().unwrap();
        self.slow.store(true, Release);
        // Pair with the subtract on return. Either the return sees slow
        // and waits for registration, or this recheck sees the refund.
        self.drawn.fetch_add(0, AcqRel);
        if credit.extend(bytes) {
            self.slow.store(!b.is_empty(), Release);
            return Ok(credit);
        }
        let id = Arc::downgrade(owner);
        Waiter::subscribed(&mut b, &id);
        let ready = Arc::new(AtomicBool::new(false));
        b.push(Waiter {
            owner: Weak::clone(&id),
            ready: Arc::clone(&ready),
        });
        Err(Waiter { owner: id, ready })
    }

    fn refund(&self, bytes: usize) {
        if bytes != 0
            && let Some(account) = &self.account
        {
            account.shrink(bytes);
        }
        let left = self.drawn.fetch_sub(bytes, AcqRel) - bytes;
        if !self.slow.load(Acquire) {
            return;
        }
        let mut b = self.waiting.lock().unwrap();
        if left >= self.capacity() {
            return;
        }
        let waiters = std::mem::take(&mut *b);
        self.slow.store(false, Release);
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
        self.bank.admitted(n, extra);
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

#[cfg(all(test, not(scandal_loom)))]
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

#[cfg(all(test, not(scandal_loom)))]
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

#[cfg(all(test, not(scandal_loom)))]
#[test]
fn retries_in_debt_keep_the_unpublished_wake_separate() {
    let bank = Memory::new(1);
    let loan = bank.borrow(2);
    let calls = Arc::new(AtomicUsize::new(0));
    let hit = calls.clone();
    let owner: Arc<Wake> = Arc::new(move || {
        hit.fetch_add(1, Relaxed);
    });
    let pending = bank.take(1, false, &owner).err().unwrap();
    for _ in 0..100 {
        bank.take(1, false, &owner).err().unwrap().park();
    }
    assert!(!bank.available_or_wait(&owner));
    drop(loan);
    assert_eq!(calls.load(Relaxed), 1);
    pending.park();
    assert_eq!(calls.load(Relaxed), 2);
}
