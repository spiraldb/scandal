//! Move only live waiters under the lock. Device operations and all callbacks
//! belong to the unlocked fan-out phase.

use std::hash::Hash;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::SharedVortexResult;

use crate::io::session::CompletionSink;
use crate::io::types::{ByteRead, Completion, Priority, ReadResult};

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
    fetches: usize,
}

impl Deliveries {
    pub(super) fn fetch_count(&self) -> usize {
        self.fetches
    }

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
                || !entry
                    .fetches
                    .iter()
                    .any(|fetch| fetch.priority != Priority::Prefetch && !compatible(fetch))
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
        self.fetches += fetches.len();
        self.members.push((member, fetches));
    }

    pub(super) fn finish(self, physical: ByteRead, result: SharedVortexResult<ReadResult>) {
        let mut sessions = SessionDeliveries::new();
        let mut batches = BatchDeliveries::new();
        let mut session_index = FxHashMap::default();
        let mut batch_index = FxHashMap::default();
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
                // Device alignment upgrades can fail independently.
                let delivery = match &member {
                    Ok(buf) if buf.is_on_device() && !buf.is_aligned_to(fetch.alignment) => {
                        IoScheduler::aligned_handle(buf.clone(), fetch.alignment)
                    }
                    _ => member.clone(),
                };
                match fetch.sink {
                    CompletionSink::Inbox(inbox) => {
                        let key = fetch.session_id;
                        let index = Self::index(&mut session_index, &sessions, key);
                        if index == sessions.len() {
                            sessions.push((
                                key,
                                inbox,
                                Vec::with_capacity(if index == 0 { members } else { 1 }),
                            ));
                        }
                        sessions[index].2.push(Completion {
                            request_id: fetch.request_id,
                            result: delivery,
                        });
                    }
                    CompletionSink::Batch { batch, slot } => {
                        if single {
                            batch.complete_slot(slot, delivery);
                            return;
                        }
                        let key = batch.ptr_addr();
                        let index = Self::index(&mut batch_index, &batches, key);
                        if index == batches.len() {
                            batches.push((
                                key,
                                batch,
                                Vec::with_capacity(if index == 0 { members } else { 1 }),
                            ));
                        }
                        batches[index].2.push((slot, delivery));
                    }
                }
            }
        }
        for (_, batch, mut slots) in batches {
            batch.complete_slots(&mut slots);
        }
        for (_, inbox, mut completions) in sessions {
            inbox.deliver_batch(&mut completions);
        }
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
