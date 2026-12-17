//! Optional reads accompany a required batch but own no completion slots.
//! Their interest follows the continuation, including when another worker
//! steals it. Later demand joins the same ordinary demand-table entry.

use std::sync::{Arc, Weak};

use vortex_array::buffer::BufferHandle;

use super::demand::{CoalescedSlab, DemandEntryState, RetentionInterest};
use super::{IoScheduler, PendingNotifications};

use crate::io::{IoIntent, IoRequest, IoSession, MemoryPlacement, ReadHint, ReadTarget};

#[derive(Debug)]
pub(crate) struct ReadAheadLease {
    publication: Option<Arc<()>>,
    scheduler: Arc<IoScheduler>,
    owner: (crate::io::SessionId, crate::io::IoRequestId),
    prefetch_count: usize,
    requests: Box<[IoRequest]>,
}

impl ReadAheadLease {
    #[cfg(test)]
    pub(crate) fn stage(
        scheduler: &Arc<IoScheduler>,
        session: &mut IoSession,
        requests: &[IoRequest],
    ) -> Self {
        Self::stage_with_hints(scheduler, session, requests, requests.len())
    }

    /// A read wave can seed the prefetch prefix. Its remaining siblings
    /// may only ride an existing physical transfer.
    pub(crate) fn stage_with_hints(
        scheduler: &Arc<IoScheduler>,
        session: &mut IoSession,
        requests: &[IoRequest],
        prefetch_count: usize,
    ) -> Self {
        debug_assert!(prefetch_count <= requests.len());
        let publication = Arc::new(());
        let interest = Self {
            publication: Some(Arc::clone(&publication)),
            scheduler: Arc::clone(scheduler),
            owner: (session.id(), session.next_request_id()),
            prefetch_count,
            requests: requests.into(),
        };
        session.submits.reserve(requests.len());
        for (i, req) in requests.iter().enumerate() {
            let hint = if i < prefetch_count {
                ReadHint::Prefetch
            } else {
                ReadHint::Announce
            };
            session.stage_ahead(
                *req,
                hint,
                InterestSink {
                    owner: interest.owner,
                    live: Arc::downgrade(&publication),
                },
            );
        }
        interest
    }

    pub(crate) fn has_prefetch(&self) -> bool {
        self.prefetch_count != 0
    }

    /// A hit can fuse the next CPU step. A miss (including a declined
    /// reservation or a failed read) is resolved by the normal demand path.
    pub(crate) fn ready(
        &self,
    ) -> impl Iterator<Item = ((ReadTarget, MemoryPlacement), BufferHandle)> + '_ {
        self.requests[..self.prefetch_count]
            .iter()
            .filter_map(|req| {
                // A shared segment needs a real subscription to establish
                // retention for subsequent morsels, even on a cache hit.
                if req.scope_retain() {
                    return None;
                }
                let buffer = self.scheduler.resident(*req)?;
                Some(((req.target, req.placement()), buffer))
            })
    }
}

#[derive(Debug)]
pub(crate) struct InterestSink {
    owner: (crate::io::SessionId, crate::io::IoRequestId),
    live: Weak<()>,
}

impl InterestSink {
    pub(in crate::io) fn live(&self) -> bool {
        self.live.strong_count() != 0
    }

    pub(super) fn interest(&self, hint: ReadHint) -> RetentionInterest {
        RetentionInterest::ReadAhead {
            owner: self.owner,
            hint,
        }
    }
}

impl IoScheduler {
    /// Borrow an already delivered host range for metadata decoding. A miss
    /// has no side effects and never creates a new demand or reservation.
    #[must_use]
    pub fn resident_metadata(&self, target: ReadTarget) -> Option<BufferHandle> {
        self.resident(IoRequest::new(target, IoIntent::Hint(ReadHint::Announce)))
    }

    fn resident(&self, req: IoRequest) -> Option<BufferHandle> {
        let shard = self.shard(req.target.object)?;
        let read = req.target.read.resolve_suffix(shard.object_len());
        let key = (read, req.placement());
        let stripe = shard.sub_shard_for_read(read);
        let stripe_demand = shard.sub_shards[stripe].stripe_demand.lock();
        let exact = self.hard_host(req.placement());
        if let Some(entry) = stripe_demand.entries.get(&key)
            && let DemandEntryState::Held {
                buffer,
                alignment,
                backing_bytes,
                ..
            } = &entry.state
            && self.cache_fits(key, *alignment, 0, *backing_bytes, exact)
        {
            let buffer = buffer.clone();
            drop(stripe_demand);
            return self.aligned_handle(&buffer, req.alignment()).ok();
        }
        let (index, range) = CoalescedSlab::lookup(self, &stripe_demand.gap_slabs, key, exact)?;
        let buffer = stripe_demand.gap_slabs[index].buffer.clone();
        drop(stripe_demand);
        self.delivery_slice(&buffer, range, req.alignment(), true)
            .ok()
    }
}

impl ReadAheadLease {
    pub(in crate::io) fn retire(mut self, notifications: &mut PendingNotifications) {
        self.withdraw(notifications);
    }

    fn withdraw(&mut self, notifications: &mut PendingNotifications) {
        // Close publication before acquiring any demand lock.
        drop(self.publication.take());

        // Withdraw just these keys, never a sibling's interest in the same
        // scope. Clearing a whole object would scan all other queued reads.
        self.scheduler.withdraw_interest(
            notifications,
            self.requests
                .iter()
                .map(|req| (req.target, req.placement())),
            |entry| {
                entry
                    .retainers
                    .retain(|r| r.interest.owner() != Some(self.owner));
            },
        );
    }
}

impl Drop for ReadAheadLease {
    fn drop(&mut self) {
        if self.publication.is_some() {
            let mut notifications = PendingNotifications::default();
            self.withdraw(&mut notifications);
            notifications.finish(Some(&self.scheduler));
        }
    }
}
