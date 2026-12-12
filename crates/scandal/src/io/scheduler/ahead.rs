//! Optional reads accompany a required batch but own no completion slots.
//! Their interest follows the continuation, including when another worker
//! steals it. Later demand joins the same ordinary demand-table entry.

use std::sync::Arc;

use vortex_array::buffer::BufferHandle;

use super::IoScheduler;
use super::demand::{CoalescedSlab, EntryState, Hint};
use crate::budget::DetachPolicy;
use crate::io::session::Destination;
use crate::io::{IoIntent, IoRequest, IoSession, MemoryPlacement, ReadTarget};

#[derive(Clone, Debug)]
pub(crate) struct ReadAhead(Arc<Interest>);

#[derive(Debug)]
struct Interest {
    scheduler: Arc<IoScheduler>,
    owner: Hint,
    requests: Box<[IoRequest]>,
}

impl ReadAhead {
    pub(crate) fn stage(
        scheduler: &Arc<IoScheduler>,
        session: &mut IoSession,
        requests: &[IoRequest],
    ) -> Self {
        let interest = Self(Arc::new(Interest {
            scheduler: Arc::clone(scheduler),
            owner: Hint::Ahead(session.id(), session.next_request_id()),
            requests: requests.into(),
        }));
        // Scope retention belongs to an actual fetch. Transferring it
        // here would keep an unused transfer alive after the lease ends.
        session.submits.reserve(requests.len());
        for req in requests {
            let request = IoRequest::new(session.next_request_id(), req.target, IoIntent::Prefetch)
                .with_placement(req.placement());
            session
                .submits
                .push((request, Destination::Ahead(interest.clone())));
        }
        interest
    }

    pub(super) fn hint(&self) -> Hint {
        self.0.owner
    }

    /// A hit can fuse the next CPU step. A miss (including a declined
    /// reservation or a failed read) is resolved by the normal demand path.
    pub(crate) fn ready(
        &self,
    ) -> impl Iterator<Item = ((ReadTarget, MemoryPlacement), BufferHandle)> + '_ {
        self.0.requests.iter().filter_map(|req| {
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

impl IoScheduler {
    pub(crate) fn resident(&self, req: IoRequest) -> Option<BufferHandle> {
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
        let io = &self.scheduler;
        let (released, orphaned) = io.withdraw_targets(
            self.requests
                .iter()
                .map(|req| (req.target, req.placement())),
            |entry| entry.retainers.retain(|r| r.hint != self.owner),
        );
        if orphaned {
            io.notify_orphaned();
        } else if released && io.may_have_waiting_demand(0) {
            io.notify_driver();
        }
    }
}
