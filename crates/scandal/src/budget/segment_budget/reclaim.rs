//! A pool may serve many independent drivers. A cache owns optional
//! references, and the backing grant alone proves what can be refunded.
use super::{Denied, ReservationPolicy, SegmentBudget};
use crate::io::MemoryPlacement;
use crate::sync::CallbackPanicGuard;
use std::sync::{Arc, Weak};

pub(crate) trait Reclaimable: Send + Sync + 'static {
    fn retained_bytes(&self) -> usize;
    fn evict(&self, budget: &SegmentBudget, target: usize) -> usize;
}

impl SegmentBudget {
    pub(crate) fn register_cache<T: Reclaimable>(&self, cache: &Arc<T>) {
        let weak = Arc::downgrade(cache);
        let weak: Weak<dyn Reclaimable> = weak;
        let mut owners = self.pools.caches.lock();
        owners.retain(|old| old.strong_count() != 0);
        if !owners.iter().any(|old| old.ptr_eq(&weak)) {
            owners.push(weak);
        }
    }

    /// Make one best-effort pass over optional host caches to bring
    /// [`Self::total_bytes`] down to `target_bytes`. Return unused rounded
    /// credit to the host accountant even if already at or below target.
    ///
    /// Live reads and output aliases keep their grants. Evicting a cache
    /// reference may therefore release no bytes. This leaves capacity and
    /// future admission unchanged.
    pub fn reclaim_to(&self, target_bytes: usize) {
        let _callbacks = CallbackPanicGuard::enter();
        let excess = self.total_bytes().saturating_sub(target_bytes);
        if excess != 0 {
            self.evict_until(excess, || self.total_bytes() <= target_bytes);
        }
        if let Some(host) = self.accountant() {
            self.pools
                .host
                .pool
                .refund_spare(host.as_ref(), &self.pools.queue);
        }
    }

    pub(super) fn reserve_required(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        policy: ReservationPolicy,
    ) -> Result<bool, Denied> {
        let acquire = || self.reserve(bytes, placement, policy);
        let mut result = acquire();
        if matches!(result, Ok(true)) || !placement.is_host() {
            return result;
        }
        self.evict_until(bytes, || {
            result = acquire();
            matches!(result, Ok(true))
        });
        result
    }

    // No registry or demand lock crosses a cache callback. Limit each pass
    // to the original index weight so concurrent additions cannot extend it.
    fn evict_until(&self, bytes: usize, mut done: impl FnMut() -> bool) {
        let owners = self.pools.caches.lock().clone();
        let snapshot: Vec<_> = owners
            .into_iter()
            .filter_map(|owner| {
                let retained_bytes = owner.upgrade()?.retained_bytes();
                (retained_bytes != 0).then_some((owner, retained_bytes))
            })
            .collect();
        for (owner, mut remaining) in snapshot {
            let Some(cache) = owner.upgrade() else {
                continue;
            };
            let mut target = bytes;
            while remaining != 0 {
                let removed =
                    CallbackPanicGuard::invoke(|| cache.evict(self, target.min(remaining)))
                        .unwrap_or(0);
                // Even an empty index may have raced a concurrent retirement.
                if done() {
                    return;
                }
                if removed == 0 {
                    break;
                }
                remaining = remaining.saturating_sub(removed);
                target = target.saturating_mul(2);
            }
        }
    }
}

#[cfg(test)]
impl<F: Fn() -> usize + Send + Sync + 'static> Reclaimable for F {
    fn retained_bytes(&self) -> usize {
        1
    }
    fn evict(&self, _: &SegmentBudget, _: usize) -> usize {
        self()
    }
}
