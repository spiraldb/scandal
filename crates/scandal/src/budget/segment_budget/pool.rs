// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use vortex_error::vortex_err;

use crate::sync::{CallbackPanicGuard, WaitQueue};

use super::{Denied, HostMemoryAccountant};

const ACCOUNTANT_QUANTUM: usize = 4 * 1024 * 1024;
const MIN_QUANTUM_CAPACITY: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReservationPolicy {
    WithinCapacity,
    SpeculativeCeiling,
    Resident,
    /// Allow one transfer past the soft limit when no transfer owns bytes.
    AllowOneOversize,
    /// Explicit force or the registered global pioneer.
    AllowOvershoot,
}

#[derive(Default)]
struct Balance {
    spare: usize,
    consumers: usize,
    consumer_wait: bool,
    callbacks: usize,
    /// A grant can be acquired and returned wholly inside another try_grow.
    refunds: u64,
    waiting: bool,
}

impl Balance {
    fn finish(&mut self) -> bool {
        self.callbacks -= 1;
        self.callbacks == 0 && std::mem::take(&mut self.waiting)
    }
}

/// Every reservation spends the same total. Cached bytes are a subset used
/// for reporting and deciding whether an oversize transfer can make progress.
pub(super) struct Pool {
    capacity: AtomicUsize,
    total: AtomicUsize,
    cached: AtomicUsize,
    /// Serializes cached subset changes against progress claims, and protects
    /// unused host credit. Ordinary unaccounted transfers only touch total.
    balance: Mutex<Balance>,
}

impl Pool {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity: AtomicUsize::new(capacity),
            total: AtomicUsize::new(0),
            cached: AtomicUsize::new(0),
            balance: Mutex::default(),
        }
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    pub(super) fn set_capacity(&self, capacity: usize) {
        self.capacity.store(capacity, Ordering::Relaxed);
    }

    pub(super) fn prefetch_ceiling(&self) -> usize {
        let cap = self.capacity();
        cap - cap / 4
    }

    pub(super) fn total(&self) -> usize {
        self.total.load(Ordering::Acquire)
    }

    pub(super) fn cached(&self) -> usize {
        self.cached.load(Ordering::Acquire)
    }

    pub(super) fn active(&self) -> usize {
        self.total().saturating_sub(self.cached())
    }

    pub(super) fn reported(&mut self) -> usize {
        self.total() + self.balance.get_mut().spare
    }

    fn limit(&self, policy: ReservationPolicy, bytes: usize) -> usize {
        match policy {
            ReservationPolicy::SpeculativeCeiling => self.prefetch_ceiling(),
            ReservationPolicy::AllowOvershoot => usize::MAX,
            ReservationPolicy::AllowOneOversize => {
                self.capacity().max(self.cached().saturating_add(bytes))
            }
            ReservationPolicy::WithinCapacity | ReservationPolicy::Resident => self.capacity(),
        }
    }

    fn rounded(&self, bytes: usize) -> usize {
        if self.capacity() < MIN_QUANTUM_CAPACITY || self.capacity() == usize::MAX {
            return bytes;
        }
        bytes
            .checked_next_multiple_of(ACCOUNTANT_QUANTUM)
            .unwrap_or(bytes)
    }

    pub(super) fn can_cache_segment(&self, bytes: usize) -> bool {
        bytes <= self.capacity() / 2
    }

    pub(super) fn reserve(
        &self,
        bytes: usize,
        policy: ReservationPolicy,
        accountant: Option<&dyn HostMemoryAccountant>,
        queue: &WaitQueue,
    ) -> Result<bool, Denied> {
        if policy == ReservationPolicy::Resident && !self.can_cache_segment(bytes) {
            return Ok(false);
        }
        let Some(host) = accountant else {
            let _guard = matches!(
                policy,
                ReservationPolicy::Resident | ReservationPolicy::AllowOneOversize
            )
            .then(|| self.balance.lock());
            let cap = self.limit(policy, bytes);
            let granted = self
                .total
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    used.checked_add(bytes).filter(|&next| next <= cap)
                })
                .is_ok();
            if granted && policy == ReservationPolicy::Resident {
                self.cached.fetch_add(bytes, Ordering::Release);
            }
            return Ok(granted);
        };

        let mut balance = self.balance.lock();
        let used = self.total();
        let Some(next) = used.checked_add(bytes) else {
            return Err(Denied {
                error: vortex_err!("host reservation overflow"),
                outstanding: self.active() != 0,
            });
        };
        if next > self.limit(policy, bytes) {
            return Ok(false);
        }
        if balance.spare >= bytes {
            balance.spare -= bytes;
            self.commit(next, bytes, policy);
            return Ok(true);
        }

        // Take exclusive ownership of unused credit before asking for the
        // difference. The host can drop cached permits in either callback.
        // No tentative transfer becomes visible to a waiter.
        let credit = std::mem::take(&mut balance.spare);
        let refunds = balance.refunds;
        balance.callbacks += 1;
        drop(balance);
        let exact = bytes - credit;
        let rounded = exact + (self.rounded(next) - next);
        let growth = CallbackPanicGuard::invoke(|| match host.try_grow(rounded) {
            Ok(()) => Ok(rounded),
            Err(_) if rounded > exact => host.try_grow(exact).map(|()| exact),
            Err(error) => Err(error),
        })
        .unwrap_or_else(|| Err(vortex_err!("host memory accountant panicked")));

        // Capacity or pioneer eligibility may have changed during try_grow.
        // Return any surplus, including credit restored on rejection.
        let mut balance = self.balance.lock();
        let current = self.total();
        balance.spare += credit;
        let result = match growth {
            Ok(grant) => {
                balance.spare += grant;
                if let Some(next) = current.checked_add(bytes)
                    && next <= self.limit(policy, bytes)
                {
                    balance.spare -= bytes;
                    self.commit(next, bytes, policy);
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            Err(error) => {
                // Another grow may have borrowed the spare when we priced
                // this request and returned it before our rejection. A retry
                // can use it or ask the host for a smaller exact difference.
                if balance.spare > credit {
                    balance.waiting = true;
                }
                // A concurrent callback can hold the only host grant while
                // neither transfer has published its bytes. If both fail,
                // wake the first waiter when the last callback completes.
                // A delivered buffer can be owned by the very batch
                // awaiting this read. Only ongoing producers, callbacks or
                // a racing refund give a waiter a reason to retry.
                Err(Denied {
                    error,
                    outstanding: self.can_release(&mut balance, 1)
                        || refunds != balance.refunds
                        || balance.spare > credit,
                })
            }
        };
        let surplus = self.trim(&mut balance.spare);
        if surplus > 0 {
            drop(balance);
            let _ = CallbackPanicGuard::invoke(|| host.shrink(surplus));
            balance = self.balance.lock();
            // A rolled-back grant also frees host capacity. Publish it
            // before waking even if other callbacks are still in flight.
            balance.refunds = balance.refunds.wrapping_add(1);
        }
        let wake = balance.finish() || surplus > 0;
        drop(balance);
        if wake {
            let _ = queue.notify_all();
        }
        result
    }

    /// A grant can change hands while the scheduler inspects unclaimed
    /// waves. Only reject once the same check still holds after that walk.
    pub(super) fn can_still_release(&self) -> bool {
        self.can_release(&mut self.balance.lock(), 0)
    }

    fn can_release(&self, balance: &mut Balance, own_callbacks: usize) -> bool {
        let runnable = balance.consumers != 0 && self.cached() != 0;
        balance.consumer_wait |= runnable;
        let other_callback = balance.callbacks > own_callbacks;
        balance.waiting |= other_callback;
        runnable || self.active() != 0 || other_callback
    }

    /// Accounted mutations always hold the spare-credit lock.
    fn commit(&self, next: usize, bytes: usize, policy: ReservationPolicy) {
        self.total.store(next, Ordering::Release);
        if policy == ReservationPolicy::Resident {
            self.cached.fetch_add(bytes, Ordering::Release);
        }
    }

    fn trim(&self, spare: &mut usize) -> usize {
        let total = self.total();
        let surplus = spare.saturating_sub(self.rounded(total) - total);
        *spare -= surplus;
        surplus
    }

    pub(super) fn begin_turn(&self) {
        self.balance.lock().consumers += 1;
    }

    pub(super) fn end_turn(&self) -> bool {
        let mut balance = self.balance.lock();
        balance.consumers -= 1;
        balance.consumers == 0 && std::mem::take(&mut balance.consumer_wait)
    }

    /// Publication changes progress eligibility without refunding credit.
    pub(super) fn publish(&self, bytes: usize) {
        let _balance = self.balance.lock();
        debug_assert!(self.active() >= bytes);
        self.cached.fetch_add(bytes, Ordering::Release);
    }

    pub(super) fn release(
        &self,
        bytes: usize,
        cached: bool,
        accountant: Option<&dyn HostMemoryAccountant>,
    ) {
        if let Some(host) = accountant {
            let mut balance = self.balance.lock();
            if cached {
                self.cached.fetch_sub(bytes, Ordering::Release);
            }
            self.total.fetch_sub(bytes, Ordering::AcqRel);
            balance.spare += bytes;
            let surplus = self.trim(&mut balance.spare);
            if surplus > 0 {
                balance.callbacks += 1;
                drop(balance);
                let _ = CallbackPanicGuard::invoke(|| host.shrink(surplus));
                // The caller always wakes the queue on release.
                balance = self.balance.lock();
                let _ = balance.finish();
            }
            balance.refunds = balance.refunds.wrapping_add(1);
        } else {
            let _guard = cached.then(|| self.balance.lock());
            if cached {
                self.cached.fetch_sub(bytes, Ordering::Release);
            }
            self.total.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}
