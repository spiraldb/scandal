//! A pool may serve many independent drivers. A cache owns optional
//! references, and the backing grant alone proves what can be refunded.
use super::{Claim, Denied, SegmentBudget};
use crate::io::MemoryPlacement;
use crate::sync::Callbacks;
use std::sync::{Arc, Weak};

pub(crate) trait Reclaimable: Send + Sync + 'static {
    fn weight(&self) -> usize;
    fn evict(&self, budget: &SegmentBudget, target: usize) -> usize;
}

impl SegmentBudget {
    pub(crate) fn register_cache<T: Reclaimable>(&self, cache: &Arc<T>) {
        let weak = Arc::downgrade(cache);
        let weak: Weak<dyn Reclaimable> = weak;
        let mut owners = self.inner.caches.lock();
        owners.retain(|old| old.strong_count() != 0);
        if !owners.iter().any(|old| old.ptr_eq(&weak)) {
            owners.push(weak);
        }
    }

    // Only required host claims can shed optional references. No registry
    // or demand lock crosses a cache callback. Limit each pass to the
    // original index weight so concurrent additions cannot extend it.
    pub(super) fn reserve_required(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        claim: Claim,
    ) -> Result<bool, Denied> {
        let acquire = || self.reserve(bytes, placement, claim);
        let mut result = acquire();
        if matches!(result, Ok(true)) || !placement.is_host() {
            return result;
        }
        let owners = self.inner.caches.lock().clone();
        for owner in owners {
            let Some(cache) = owner.upgrade() else {
                continue;
            };
            let mut remaining = cache.weight();
            let mut target = bytes;
            while remaining != 0 {
                let removed =
                    Callbacks::invoke(|| cache.evict(self, target.min(remaining))).unwrap_or(0);
                if removed == 0 {
                    break;
                }
                remaining = remaining.saturating_sub(removed);
                result = acquire();
                if matches!(result, Ok(true)) {
                    return result;
                }
                target = target.saturating_mul(2);
            }
        }
        result
    }
}

#[cfg(test)]
impl<F: Fn() -> usize + Send + Sync + 'static> Reclaimable for F {
    fn weight(&self) -> usize {
        1
    }
    fn evict(&self, _: &SegmentBudget, _: usize) -> usize {
        self()
    }
}
