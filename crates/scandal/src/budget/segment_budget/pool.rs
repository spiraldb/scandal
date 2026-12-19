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
    retired: bool,
    spare_bytes: usize,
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

/// Every reservation spends the same total. Resident bytes are a subset used
/// for reporting and deciding whether an oversize transfer can make progress.
pub(super) struct Pool {
    capacity_bytes: AtomicUsize,
    prefetch_target: AtomicUsize,
    total_bytes: AtomicUsize,
    resident_bytes: AtomicUsize,
    /// Serializes resident subset changes against progress claims, and protects
    /// unused host credit. Ordinary unaccounted transfers only touch total.
    balance: Mutex<Balance>,
}

impl Pool {
    pub(super) fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes: AtomicUsize::new(capacity_bytes),
            prefetch_target: AtomicUsize::new(usize::MAX),
            total_bytes: AtomicUsize::new(0),
            resident_bytes: AtomicUsize::new(0),
            balance: Mutex::default(),
        }
    }

    pub(super) fn capacity_bytes(&self) -> usize {
        self.capacity_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn set_capacity_bytes(&self, capacity_bytes: usize) {
        self.capacity_bytes.store(capacity_bytes, Ordering::Relaxed);
    }

    pub(super) fn prefetch_target(&self) -> Option<usize> {
        let target = self.prefetch_target.load(Ordering::Relaxed);
        (target != usize::MAX).then_some(target)
    }

    pub(super) fn set_prefetch_target(&self, bytes: Option<usize>) {
        self.prefetch_target
            .store(bytes.unwrap_or(usize::MAX), Ordering::Relaxed);
    }

    pub(super) fn prefetch_ceiling(&self) -> usize {
        let cap = self.capacity_bytes();
        (cap - cap / 4).min(self.prefetch_target.load(Ordering::Relaxed))
    }

    pub(super) fn total_bytes(&self) -> usize {
        self.total_bytes.load(Ordering::Acquire)
    }

    pub(super) fn resident_bytes(&self) -> usize {
        self.resident_bytes.load(Ordering::Acquire)
    }

    pub(super) fn active_bytes(&self) -> usize {
        self.total_bytes().saturating_sub(self.resident_bytes())
    }

    pub(super) fn reported(&mut self) -> usize {
        self.total_bytes() + self.balance.get_mut().spare_bytes
    }

    fn limit(&self, policy: ReservationPolicy, bytes: usize) -> usize {
        match policy {
            ReservationPolicy::SpeculativeCeiling => self.prefetch_ceiling(),
            ReservationPolicy::AllowOvershoot => usize::MAX,
            ReservationPolicy::AllowOneOversize => self
                .capacity_bytes()
                .max(self.resident_bytes().saturating_add(bytes)),
            ReservationPolicy::WithinCapacity | ReservationPolicy::Resident => {
                self.capacity_bytes()
            }
        }
    }

    fn rounded(&self, bytes: usize) -> usize {
        if self.capacity_bytes() < MIN_QUANTUM_CAPACITY || self.capacity_bytes() == usize::MAX {
            return bytes;
        }
        bytes
            .checked_next_multiple_of(ACCOUNTANT_QUANTUM)
            .unwrap_or(bytes)
    }

    pub(super) fn can_cache_segment(&self, bytes: usize) -> bool {
        bytes <= self.capacity_bytes() / 2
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
            let granted = self
                .total_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    // A retry can see both new usage and a new prefetch target.
                    used.checked_add(bytes)
                        .filter(|&next| next <= self.limit(policy, bytes))
                })
                .is_ok();
            if granted && policy == ReservationPolicy::Resident {
                self.resident_bytes.fetch_add(bytes, Ordering::Release);
            }
            return Ok(granted);
        };

        let mut balance = self.balance.lock();
        let used = self.total_bytes();
        let Some(next) = used.checked_add(bytes) else {
            return Err(Denied {
                error: vortex_err!("host reservation overflow"),
                outstanding: self.active_bytes() != 0,
            });
        };
        if next > self.limit(policy, bytes) {
            return Ok(false);
        }
        if balance.spare_bytes >= bytes {
            balance.spare_bytes -= bytes;
            self.commit(next, bytes, policy);
            return Ok(true);
        }

        // Take exclusive ownership of unused credit before asking for the
        // difference. The host can drop resident permits in either callback.
        // No tentative transfer becomes visible to a waiter.
        let credit = std::mem::take(&mut balance.spare_bytes);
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
        let current = self.total_bytes();
        balance.spare_bytes += credit;
        let result = match growth {
            Ok(grant) => {
                balance.spare_bytes += grant;
                if let Some(next) = current.checked_add(bytes)
                    && next <= self.limit(policy, bytes)
                {
                    balance.spare_bytes -= bytes;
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
                if balance.spare_bytes > credit {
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
                        || balance.spare_bytes > credit,
                })
            }
        };
        let surplus = self.trim(&mut balance.spare_bytes);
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
        let runnable = balance.consumers != 0 && self.resident_bytes() != 0;
        balance.consumer_wait |= runnable;
        let other_callback = balance.callbacks > own_callbacks;
        balance.waiting |= other_callback;
        runnable || self.active_bytes() != 0 || other_callback
    }

    /// Accounted mutations always hold the spare-credit lock.
    fn commit(&self, next: usize, bytes: usize, policy: ReservationPolicy) {
        self.total_bytes.store(next, Ordering::Release);
        if policy == ReservationPolicy::Resident {
            self.resident_bytes.fetch_add(bytes, Ordering::Release);
        }
    }

    fn trim(&self, spare_bytes: &mut usize) -> usize {
        let total_bytes = self.total_bytes();
        let surplus = spare_bytes.saturating_sub(self.rounded(total_bytes) - total_bytes);
        *spare_bytes -= surplus;
        surplus
    }

    pub(super) fn refund_spare(&self, host: &dyn HostMemoryAccountant, queue: &WaitQueue) {
        let mut balance = self.balance.lock();
        let spare = std::mem::take(&mut balance.spare_bytes);
        if spare == 0 {
            return;
        }
        balance.callbacks += 1;
        drop(balance);
        let _ = CallbackPanicGuard::invoke(|| host.shrink(spare));
        let mut balance = self.balance.lock();
        balance.refunds = balance.refunds.wrapping_add(1);
        let _ = balance.finish();
        drop(balance);
        let _ = queue.notify_all();
    }

    pub(super) fn retire(&self, host: &dyn HostMemoryAccountant) {
        let spare = {
            let mut balance = self.balance.lock();
            balance.retired = true;
            std::mem::take(&mut balance.spare_bytes)
        };
        if spare != 0 {
            let _ = CallbackPanicGuard::invoke(|| host.shrink(spare));
        }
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
        debug_assert!(self.active_bytes() >= bytes);
        self.resident_bytes.fetch_add(bytes, Ordering::Release);
    }

    pub(super) fn release(
        &self,
        bytes: usize,
        is_resident: bool,
        accountant: Option<&dyn HostMemoryAccountant>,
        begin_turn: bool,
    ) {
        if let Some(host) = accountant {
            let mut balance = self.balance.lock();
            if begin_turn {
                balance.consumers += 1;
            }
            if is_resident {
                self.resident_bytes.fetch_sub(bytes, Ordering::Release);
            }
            self.total_bytes.fetch_sub(bytes, Ordering::AcqRel);
            balance.spare_bytes += bytes;
            let surplus = if balance.retired {
                std::mem::take(&mut balance.spare_bytes)
            } else {
                self.trim(&mut balance.spare_bytes)
            };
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
            let mut guard = (is_resident || begin_turn).then(|| self.balance.lock());
            if let Some(ref mut balance) = guard
                && begin_turn
            {
                balance.consumers += 1;
            }
            if is_resident {
                self.resident_bytes.fetch_sub(bytes, Ordering::Release);
            }
            self.total_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}
