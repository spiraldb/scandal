//! Optional reads accompany a required batch but own no completion slots.
//! Their interest follows the continuation, including when another worker
//! steals it. Later demand joins the same ordinary demand-table entry.

use std::sync::{Arc, Weak};

use vortex_array::buffer::BufferHandle;

use super::demand::{CoalescedSlab, EntryState, Hint};
use super::{IoScheduler, Settlement};

use crate::io::session::Destination;
use crate::io::{IoIntent, IoRequest, IoSession, MemoryPlacement, ReadTarget};

#[derive(Debug)]
pub(crate) struct ReadAhead {
    publication: Option<Arc<()>>,
    scheduler: Arc<IoScheduler>,
    owner: (crate::io::SessionId, crate::io::IoRequestId),
    prefetch: usize,
    requests: Box<[IoRequest]>,
}

impl ReadAhead {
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
        prefetch: usize,
    ) -> Self {
        debug_assert!(prefetch <= requests.len());
        let publication = Arc::new(());
        let interest = Self {
            publication: Some(Arc::clone(&publication)),
            scheduler: Arc::clone(scheduler),
            owner: (session.id(), session.next_request_id()),
            prefetch,
            requests: requests.into(),
        };
        session.submits.reserve(requests.len());
        for (i, req) in requests.iter().enumerate() {
            let intent = if i < prefetch {
                IoIntent::Prefetch
            } else {
                IoIntent::Announce
            };
            let request = IoRequest::new(req.target, intent).with_placement(req.placement());
            session.submits.push((
                request,
                Destination::Ahead(InterestSink {
                    owner: interest.owner,
                    live: Arc::downgrade(&publication),
                }),
            ));
        }
        interest
    }

    /// A hit can fuse the next CPU step. A miss (including a declined
    /// reservation or a failed read) is resolved by the normal demand path.
    pub(crate) fn ready(
        &self,
    ) -> impl Iterator<Item = ((ReadTarget, MemoryPlacement), BufferHandle)> + '_ {
        self.requests[..self.prefetch].iter().filter_map(|req| {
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

    pub(super) fn hint(&self, intent: IoIntent) -> Hint {
        Hint::Ahead(self.owner.0, self.owner.1, intent)
    }
}

impl IoScheduler {
    fn resident(&self, req: IoRequest) -> Option<BufferHandle> {
        let shard = self.shard(req.target.object)?;
        let read = req.target.read.resolve_suffix(shard.object_len());
        let key = (read, req.placement());
        let stripe = shard.sub_shard_for_read(read);
        let demand = shard.sub_shards[stripe].demand.lock();
        let exact =
            req.placement().is_host() && self.budget().is_some_and(|b| b.accountant().is_some());
        if let Some(entry) = demand.entries.get(&key)
            && let EntryState::Held {
                buffer,
                alignment,
                backing,
                ..
            } = &entry.state
            && (!exact || *backing <= read.len())
            && self.usable_cache_alignment(key, *alignment, 0)
        {
            let buffer = buffer.clone();
            drop(demand);
            return self.aligned_handle(&buffer, req.alignment()).ok();
        }
        let (index, range) = CoalescedSlab::lookup(self, &demand.gap_slabs, key, exact)?;
        let buffer = demand.gap_slabs[index].buffer.clone();
        drop(demand);
        self.delivery_slice(&buffer, range, req.alignment(), true)
            .ok()
    }
}

impl ReadAhead {
    pub(in crate::io) fn retire(mut self, settlement: &mut Settlement) {
        self.withdraw(settlement);
    }

    fn withdraw(&mut self, settlement: &mut Settlement) {
        // Close publication before acquiring any demand lock.
        drop(self.publication.take());

        // Withdraw just these keys, never a sibling's interest in the same
        // scope. Clearing a whole object would scan all other queued reads.
        self.scheduler.withdraw_interest(settlement,
            self.requests.iter().map(|req| (req.target, req.placement())),
            |entry| {
                entry.retainers.retain(|r| !matches!(r.hint, Hint::Ahead(session, id, _) if (session,id) == self.owner));
            },
        );
    }
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        if self.publication.is_some() {
            let mut settlement = Settlement::default();
            self.withdraw(&mut settlement);
            settlement.finish(Some(&self.scheduler));
        }
    }
}
