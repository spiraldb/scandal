//! Move only live waiters under the lock. Device operations and all callbacks
//! belong to the unlocked fan-out phase.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_error::SharedVortexResult;

use super::super::Settlement;
use crate::io::session::CompletionSink;
use crate::io::types::{ByteRead, Priority, ReadResult};
use crate::sync::Callbacks;

use super::super::demand::{DemandEntry, DemandKey, EntryState, FetchWaiter};
use super::{IoScheduler, SliceUse};

type Waiters = SmallVec<[FetchWaiter; 2]>;

pub(super) struct Deliveries {
    hard_limit: bool,
    members: SmallVec<[(ByteRead, SliceUse, Waiters); 2]>,
}

impl Deliveries {
    pub(super) fn new(scheduler: &IoScheduler) -> Self {
        Self {
            hard_limit: scheduler.budget().is_some_and(|b| b.accountant().is_some()),
            members: SmallVec::new(),
        }
    }

    /// A speculative neighbor can extend a physical read past the available
    /// bytes, or shift its base relative to a late device subscriber. Only
    /// retry the required waiters that cannot consume the original result.
    pub(super) fn isolate_required(
        &mut self,
        physical: ByteRead,
        speculative: bool,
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
        // Joining the exact requested transfer makes its error terminal.
        // A device subscriber requiring a stronger alignment never joined
        // a usable transfer, even if the byte ranges happen to be identical.
        if !covered && !speculative {
            return None;
        }
        if covered || key.0 == physical {
            let compatible = |fetch: &FetchWaiter| {
                if key.1.is_host() {
                    // A retry joining an older slab must not pin more
                    // than its own key. Ordinary subscribers can use it.
                    physical.len() <= key.0.len()
                        || !matches!(&fetch.sink,CompletionSink::Batch{batch,..} if batch.recovery())
                } else {
                    physical.preserves_alignment(key.0.with_alignment(fetch.alignment))
                }
            };
            if !entry.fetches.iter().any(|fetch| {
                fetch.priority.is_some_and(|p| p != Priority::Prefetch) && !compatible(fetch)
            }) {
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
        // A cache grant is independently reclaimable. Deliver from the
        // transfer so a later required copy can evict any optional member.
        let usage = if !self.hard_limit
            && let EntryState::Held { buffer, .. } = &entry.state
        {
            SliceUse::Detached(buffer.clone())
        } else if entry.has_consumers() {
            SliceUse::Retained
        } else {
            SliceUse::Transient
        };
        self.members.push((read, usage, fetches));
    }

    pub(super) fn settle(
        self,
        scheduler: &IoScheduler,
        physical: ByteRead,
        result: SharedVortexResult<ReadResult>,
    ) -> Settlement {
        let mut settlement = Settlement::default();
        let mut optional = SmallVec::<[(FetchWaiter, BufferHandle); 2]>::new();
        for (read, usage, waiters) in self.members {
            let member = match &result {
                Err(err) => Err(Arc::clone(err)),
                Ok(ok) => {
                    scheduler.slice_member(&ok.bytes, physical, read, read.alignment(), usage)
                }
            };
            // One copy for the strongest live sponsor. A stronger
            // optional join may only spend spare credit.
            let upgrade = if let Ok(buffer) = &member
                && !buffer.is_on_device()
                && let Some(sponsor) = waiters
                    .iter()
                    .filter(|f| f.priority.is_some_and(|p| p != Priority::Prefetch))
                    .max_by_key(|f| f.alignment)
                && !buffer.is_aligned_to(sponsor.alignment)
            {
                Some((
                    sponsor.alignment,
                    scheduler.aligned_handle(buffer, sponsor.alignment, sponsor.priority),
                ))
            } else {
                None
            };
            for fetch in waiters {
                let delivery = match &member {
                    Err(err) => Err(Arc::clone(err)),
                    Ok(buf) if !buf.is_on_device() && buf.is_aligned_to(fetch.alignment) => {
                        Ok(buf.clone())
                    }
                    Ok(buf) => match &upgrade {
                        Some((alignment, upgraded)) if *alignment >= fetch.alignment => {
                            upgraded.clone()
                        }
                        _ if !buf.is_on_device() => {
                            debug_assert!(fetch.priority.is_none_or(|p| p == Priority::Prefetch));
                            optional.push((fetch, buf.clone()));
                            continue;
                        }
                        _ => scheduler.aligned_handle(buf, fetch.alignment, fetch.priority),
                    },
                };
                settlement.push(fetch, delivery);
            }
            let _ = Callbacks::invoke(|| drop(member));
        }
        // Optional copies can spend only what remains after every
        // required member of this physical response has been funded.
        for (fetch, buf) in optional {
            let delivery = scheduler.aligned_handle(&buf, fetch.alignment, fetch.priority);
            settlement.push(fetch, delivery);
        }
        let _ = Callbacks::invoke(|| drop(result));
        settlement.drain(Some(scheduler));
        settlement
    }
}
