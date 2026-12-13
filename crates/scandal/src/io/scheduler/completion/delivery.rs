//! Move only live waiters under the lock. Device operations and all callbacks
//! belong to the unlocked fan-out phase.

use std::hash::Hash;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::{SharedVortexResult, VortexError};

use crate::io::session::{CompletionSink, SessionId};
use crate::io::types::{ByteRead, Completion, Priority, ReadResult};
use crate::sync::WaitQueue;

use super::super::demand::{
    BatchDeliveries, DemandEntry, DemandKey, EntryState, FetchWaiter, SessionDeliveries,
};
use super::{IoScheduler, SliceUse};

type Waiters = SmallVec<[FetchWaiter; 2]>;

enum Member {
    Held(BufferHandle, Alignment),
    Slice {
        read: ByteRead,
        alignment: Alignment,
        retain: bool,
    },
}

#[derive(Default)]
pub(super) struct Deliveries {
    members: SmallVec<[(Member, Waiters); 2]>,
}

impl Deliveries {
    /// A speculative neighbor can extend a physical read past the available
    /// bytes, or shift its base relative to a late device subscriber. Only
    /// retry the required waiters that cannot consume the original result.
    pub(super) fn isolate_required(
        &mut self,
        physical: ByteRead,
        returned: Option<usize>,
        key: DemandKey,
        entry: &mut DemandEntry,
    ) -> Option<Priority> {
        let covered = returned.is_some_and(|bytes| match (physical, key.0) {
            (ByteRead::Range { offset: start, .. }, ByteRead::Range { offset, len, .. }) => {
                offset.saturating_sub(start).saturating_add(u64::from(len)) <= bytes as u64
            }
            _ => true,
        });
        if covered {
            let compatible = |fetch: &FetchWaiter| {
                physical.preserves_alignment(key.0.with_alignment(fetch.alignment))
            };
            if key.1.is_host()
                || !entry.fetches.iter().any(|fetch| {
                    fetch.priority.is_some_and(|p| p != Priority::Prefetch) && !compatible(fetch)
                })
            {
                return None;
            }
            let (ready, retry): (Waiters, Waiters) = std::mem::take(&mut entry.fetches)
                .into_iter()
                .partition(compatible);
            entry.fetches = retry;
            if !ready.is_empty() {
                entry
                    .retainers
                    .retain(|r| !ready.iter().any(|fetch| r.consumed_by(fetch.scope_id)));
                self.push(key.0, entry, ready);
            }
        }
        entry.live_priority().filter(|p| *p != Priority::Prefetch)
    }

    pub(super) fn push(&mut self, read: ByteRead, entry: &DemandEntry, fetches: Waiters) {
        // The fetches have moved out. Only scopes retaining this member remain.
        // Slab hits and refused grants still need detached sparse deliveries.
        let member = match &entry.state {
            EntryState::Held { buffer, .. } => Member::Held(buffer.clone(), entry.alignment),
            _ => Member::Slice {
                read,
                alignment: entry.alignment,
                retain: entry.has_consumers(),
            },
        };
        self.members.push((member, fetches));
    }

    pub(super) fn settle(
        self,
        physical: ByteRead,
        result: SharedVortexResult<ReadResult>,
    ) -> Notifications {
        let mut fanout = Fanout::default();
        let members = self.members.len();
        for (source, waiters) in self.members {
            let member = match (source, &result) {
                (_, Err(err)) => Err(Arc::clone(err)),
                // A late join may have increased the required host alignment
                // since the cache snapshot. Device upgrades stay per waiter.
                (Member::Held(buffer, alignment), _) if !buffer.is_on_device() => {
                    IoScheduler::aligned_handle(buffer, alignment)
                }
                (Member::Held(buffer, _), _) => Ok(buffer),
                (
                    Member::Slice {
                        read,
                        alignment,
                        retain,
                    },
                    Ok(ok),
                ) => IoScheduler::slice_member(
                    &ok.bytes,
                    physical,
                    read,
                    alignment,
                    if retain {
                        SliceUse::Retained
                    } else {
                        SliceUse::Transient
                    },
                ),
            };
            let single = members == 1 && waiters.len() == 1;
            for fetch in waiters {
                // Passive subscribers never upgrade the physical read.
                let delivery = match &member {
                    Ok(buf) if !buf.is_aligned_to(fetch.alignment) => {
                        IoScheduler::aligned_handle(buf.clone(), fetch.alignment)
                    }
                    _ => member.clone(),
                };
                if single && let CompletionSink::Batch { batch, slot } = &fetch.sink {
                    drop(fetch.live);
                    let mut notify = Notifications::default();
                    notify.batches.extend(batch.settle(&[(*slot, delivery)]));
                    return notify;
                }
                fanout.push(fetch, delivery);
            }
        }
        fanout.settle()
    }
}

/// Settle logical credits while collecting results. Only finish can invoke a
/// consumer, even when scope cancellation detached many siblings together.
#[derive(Default)]
pub(in crate::io::scheduler) struct Fanout {
    sessions: SessionDeliveries,
    batches: BatchDeliveries,
    session_index: FxHashMap<SessionId, usize>,
    batch_index: FxHashMap<usize, usize>,
}

impl Fanout {
    pub(in crate::io::scheduler) fn reject(
        &mut self,
        fetches: impl IntoIterator<Item = FetchWaiter>,
        error: Arc<VortexError>,
    ) {
        for fetch in fetches {
            self.push(fetch, Err(Arc::clone(&error)));
        }
    }
    fn push(&mut self, fetch: FetchWaiter, delivery: SharedVortexResult<BufferHandle>) {
        drop(fetch.live);
        let Self {
            sessions,
            batches,
            session_index,
            batch_index,
        } = self;
        match fetch.sink {
            CompletionSink::Inbox(inbox) => {
                let key = fetch.session_id;
                let index = Self::index(session_index, sessions, key);
                if index == sessions.len() {
                    sessions.push((key, inbox, Vec::with_capacity(1)));
                }
                sessions[index].2.push(Completion {
                    request_id: fetch.request_id,
                    result: delivery,
                });
            }
            CompletionSink::Batch { batch, slot } => {
                let key = batch.ptr_addr();
                let index = Self::index(batch_index, batches, key);
                if index == batches.len() {
                    batches.push((key, batch, Vec::with_capacity(1)));
                }
                batches[index].2.push((slot, delivery));
            }
        }
    }
    pub(in crate::io::scheduler) fn finish(self) {
        self.settle().notify();
    }

    fn settle(self) -> Notifications {
        let mut notify = Notifications {
            sessions: self.sessions,
            batches: SmallVec::new(),
        };
        for (_, batch, slots) in self.batches {
            notify.batches.extend(batch.settle(&slots));
        }
        notify
    }

    // Two inline sinks cover the common case. For wider fan-out, index only
    // overflow sinks and allocate in proportion to actual deliveries.
    fn index<K: Copy + Eq + Hash, S, T>(
        overflow: &mut FxHashMap<K, usize>,
        groups: &[(K, S, Vec<T>)],
        key: K,
    ) -> usize {
        if let Some(index) = groups.iter().take(2).position(|group| group.0 == key) {
            return index;
        }
        if groups.len() < 2 {
            return groups.len();
        }
        *overflow.entry(key).or_insert(groups.len())
    }
}

/// Settled batches no longer own outstanding subscriptions. Only their
/// queues need to survive until physical admission has been refunded.
#[derive(Default)]
#[must_use]
pub(super) struct Notifications {
    sessions: SessionDeliveries,
    batches: SmallVec<[WaitQueue; 2]>,
}

impl Notifications {
    pub(super) fn notify(self) {
        for queue in self.batches {
            let _ = queue.notify_all();
        }
        for (_, inbox, mut completions) in self.sessions {
            inbox.deliver_batch(&mut completions);
        }
    }
}
