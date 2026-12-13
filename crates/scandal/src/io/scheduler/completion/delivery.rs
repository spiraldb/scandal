//! Move only live waiters under the lock. Device operations and all callbacks
//! belong to the unlocked fan-out phase.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_error::{SharedVortexResult, vortex_err};

use super::super::Settlement;
use crate::io::read_batch::unclaimed::Extent;
use crate::io::types::{ByteRead, Priority, ReadResult};
use crate::sync::Callbacks;

use super::super::demand::{Demand, DemandEntry, DemandKey, EntryState, FetchWaiter};
use super::{IoScheduler, SliceUse};

type Waiters = SmallVec<[FetchWaiter; 2]>;

pub(super) struct Deliveries {
    hard_limit: bool,
    settlement: Settlement,
    members: SmallVec<[(ByteRead, SliceUse, Waiters); 2]>,
}

impl Deliveries {
    pub(super) fn new(scheduler: &IoScheduler) -> Self {
        Self {
            hard_limit: scheduler.budget().is_some_and(|b| b.accountant().is_some()),
            settlement: Settlement::default(),
            members: SmallVec::new(),
        }
    }

    /// Only a new requirement can justify another transfer. A driver
    /// violating the issued alignment receives a terminal delivery error.
    pub(super) fn needs_reissue(
        demand: &Demand,
        physical: ByteRead,
        members: &[DemandKey],
        read: &ReadResult,
    ) -> bool {
        let ByteRead::Range { offset: start, .. } = physical else {
            return false;
        };
        let host = read.bytes.as_host();
        if !physical.alignment().is_ptr_aligned(host.as_ptr()) {
            return false;
        }
        !demand.accepts_backing(physical, members)
            || members.iter().any(|key| {
                let Some(entry) = demand.entries.get(key) else {
                    return false;
                };
                let ByteRead::Range { offset, len, .. } = key.0 else {
                    return false;
                };
                if !physical.covers(key.0, host.len()) {
                    return false;
                }
                let Some(alignment) = entry.required_alignment() else {
                    return false;
                };
                if len == 0 || physical.preserves_alignment(key.0.with_alignment(alignment)) {
                    return false;
                }
                // Weakly labelled bytes may already satisfy the new request.
                // An uncovered member belongs to the short-read error path.
                offset
                    .checked_sub(start)
                    .and_then(|at| usize::try_from(at).ok())
                    .and_then(|at| host.as_slice().get(at..))
                    .is_some_and(|bytes| !alignment.is_ptr_aligned(bytes.as_ptr()))
            })
    }

    pub(super) fn decline(&mut self, waiters: Waiters) {
        if !waiters.is_empty() {
            self.settlement.reject(
                waiters,
                Arc::new(vortex_err!("speculative read superseded")),
            );
        }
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
        let covered = returned.is_some_and(|bytes| physical.covers(key.0, bytes));
        // Joining the exact requested transfer makes its error terminal.
        // A device subscriber requiring a stronger alignment never joined
        // a usable transfer, even if the byte ranges happen to be identical.
        if covered || key.0 == physical {
            let compatible = |fetch: &FetchWaiter| {
                if key.1.is_host() {
                    physical.len() <= key.0.len() || fetch.extent != Extent::Retry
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
        // Keep optional grants revocable under a hard limit. An exported
        // alias can outlive both the subscriber and the cache index.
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
        len: usize,
        result: SharedVortexResult<ReadResult>,
    ) -> Settlement {
        let mut settlement = self.settlement;
        for (read, usage, waiters) in self.members {
            let member = match &result {
                Err(err) => Err(Arc::clone(err)),
                Ok(ok) => {
                    scheduler.slice_member(&ok.bytes, len, physical, read, read.alignment(), usage)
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
                    scheduler.aligned_handle(buffer, sponsor.alignment),
                ))
            } else {
                None
            };
            for fetch in waiters {
                if fetch.extent != Extent::Flexible
                    && physical.len() > read.len()
                    && fetch.priority.is_none_or(|p| p == Priority::Prefetch)
                {
                    settlement.push(
                        fetch,
                        Err(Arc::new(vortex_err!(
                            "optional I/O exceeds requested backing"
                        ))),
                    );
                    continue;
                }
                let delivery = match &member {
                    Err(err) => Err(Arc::clone(err)),
                    Ok(buf) if !buf.is_on_device() && buf.is_aligned_to(fetch.alignment) => {
                        Ok(buf.clone())
                    }
                    Ok(buf) => match &upgrade {
                        Some((alignment, upgraded)) if *alignment >= fetch.alignment => {
                            upgraded.clone()
                        }
                        _ => scheduler.aligned_handle(buf, fetch.alignment),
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
