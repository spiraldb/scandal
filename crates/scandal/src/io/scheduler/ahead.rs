//! Optional reads accompany a required batch but own no completion slots.
//! Their interest follows the continuation, including when another worker
//! steals it. Later demand joins the same ordinary demand-table entry.

use std::sync::{Arc, Weak};

use vortex_array::buffer::BufferHandle;

use super::IoScheduler;
use super::demand::{CoalescedSlab, EntryState, Hint};
use crate::budget::DetachPolicy;
use crate::io::session::Destination;
use crate::io::{IoIntent, IoRequest, IoSession, MemoryPlacement, ReadTarget};

#[derive(Clone, Debug)]
pub(crate) struct ReadAhead(Arc<Interest>);

#[derive(Debug)]
pub(crate) struct Interest {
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
        let interest = Self(Arc::new(Interest {
            scheduler: Arc::clone(scheduler),
            owner: (session.id(), session.next_request_id()),
            prefetch,
            requests: requests.into(),
        }));
        session.submits.reserve(requests.len());
        for (i, req) in requests.iter().enumerate() {
            let intent = if i < prefetch {
                IoIntent::Prefetch
            } else {
                IoIntent::Announce
            };
            let request = IoRequest::new(session.next_request_id(), req.target, intent)
                .with_placement(req.placement());
            session.submits.push((
                request,
                Destination::Ahead(InterestSink {
                    owner: interest.0.owner,
                    live: Arc::downgrade(&interest.0),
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
        self.0.requests[..self.0.prefetch].iter().filter_map(|req| {
            // A shared segment needs a real subscription to establish
            // retention for subsequent morsels, even on a cache hit.
            if req.scope_retain() {
                return None;
            }
            let buffer = self.0.scheduler.resident(*req)?;
            Some(((req.target, req.placement()), buffer))
        })
    }
}

#[derive(Debug)]
pub(crate) struct InterestSink {
    owner: (crate::io::SessionId, crate::io::IoRequestId),
    live: Weak<Interest>,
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
        if let Some(entry) = demand.entries.get(&key)
            && let EntryState::Held { buffer, .. } = &entry.state
        {
            let buffer = buffer.clone();
            drop(demand);
            return Self::aligned_handle(buffer, req.alignment()).ok();
        }
        let (index, range) = CoalescedSlab::lookup(&demand.gap_slabs, key)?;
        let buffer = demand.gap_slabs[index].buffer.clone();
        drop(demand);
        let detach = DetachPolicy::should_detach(range.len(), buffer.len());
        Some(DetachPolicy::slice_handle(
            &buffer,
            range,
            req.alignment(),
            detach,
        ))
    }
}

impl Drop for Interest {
    fn drop(&mut self) {
        // Withdraw just these keys, never a sibling's interest in the same
        // scope. Clearing a whole object would scan all other queued reads.
        self.scheduler.withdraw_interest(
            self.requests.iter().map(|req| (req.target, req.placement())),
            |entry| {
                entry.retainers.retain(|r| !matches!(r.hint, Hint::Ahead(session, id, _) if (session,id) == self.owner));
                0
            },
        );
    }
}
