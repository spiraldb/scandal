//! Move only live waiters under the lock. Device operations and all callbacks
//! belong to the unlocked fan-out phase.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::SharedVortexResult;

use super::super::Settlement;
use crate::io::session::CompletionSink;
use crate::io::types::{ByteRead, Priority, ReadResult};
use crate::sync::Callbacks;

use super::super::demand::{DemandEntry, DemandKey, EntryState, FetchWaiter};
use super::{IoScheduler, SliceUse};

type Waiters = SmallVec<[FetchWaiter; 2]>;

enum Member {
    Held(BufferHandle),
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
        // The fetches have moved out. Only scopes retaining this member remain.
        // Slab hits and refused grants still need detached sparse deliveries.
        let member = match &entry.state {
            EntryState::Held { buffer, .. } => Member::Held(buffer.clone()),
            _ => Member::Slice {
                read,
                alignment: read.alignment(),
                retain: entry.has_consumers(),
            },
        };
        self.members.push((member, fetches));
    }

    pub(super) fn settle(
        self,
        scheduler: &IoScheduler,
        physical: ByteRead,
        result: SharedVortexResult<ReadResult>,
    ) -> Settlement {
        let mut settlement = Settlement::default();
        for (source, waiters) in self.members {
            let member = match (source, &result) {
                (_, Err(err)) => Err(Arc::clone(err)),
                (Member::Held(buffer), _) => Ok(buffer),
                (
                    Member::Slice {
                        read,
                        alignment,
                        retain,
                    },
                    Ok(ok),
                ) => scheduler.slice_member(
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
                        _ => scheduler.aligned_handle(buf, fetch.alignment, fetch.priority),
                    },
                };
                settlement.push(fetch, delivery);
            }
            let _ = Callbacks::invoke(|| drop(member));
        }
        let _ = Callbacks::invoke(|| drop(result));
        settlement.drain(Some(scheduler));
        settlement
    }
}
