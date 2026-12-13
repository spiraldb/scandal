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

pub(super) enum Recipient {
    View,
    Copy,
    Decline,
}

impl FetchWaiter {
    /// Only a consumable view can influence the shape of the cache.
    /// The same test applies before pricing and after unlocked admission.
    pub(super) fn recipient(
        &self,
        physical: ByteRead,
        member: ByteRead,
        read: &ReadResult,
    ) -> Recipient {
        if self.priority.is_some_and(|p| p != Priority::Prefetch) {
            Recipient::View
        } else if physical.len() > member.len() && self.extent != Extent::Flexible {
            Recipient::Decline
        } else if !Deliveries::aligned(read, physical, member.with_alignment(self.alignment)) {
            Recipient::Copy
        } else {
            Recipient::View
        }
    }
}

pub(super) struct Deliveries {
    paid_host: bool,
    settlement: Settlement,
    members: SmallVec<[(ByteRead, SliceUse, Waiters); 2]>,
}

impl Deliveries {
    pub(super) fn new(paid_host: bool) -> Self {
        Self {
            paid_host,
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
        let host = read.bytes.as_host();
        debug_assert!(host.is_empty() || physical.alignment().is_ptr_aligned(host.as_ptr()));
        !demand.accepts_backing(physical, members, host.len())
            || members.iter().any(|key| {
                physical.covers(key.0, host.len())
                    && demand
                        .entries
                        .get(key)
                        .and_then(DemandEntry::required_alignment)
                        .is_some_and(|alignment| {
                            !Self::aligned(read, physical, key.0.with_alignment(alignment))
                        })
            })
    }

    /// Test the actual address for a covered member. A weaker label may
    /// already satisfy a late join. Suffixes have no alignment requirement.
    fn aligned(read: &ReadResult, physical: ByteRead, member: ByteRead) -> bool {
        let (
            ByteRead::Range { offset: start, .. },
            ByteRead::Range {
                offset,
                len,
                alignment,
            },
        ) = (physical, member)
        else {
            return true;
        };
        len == 0
            || physical.preserves_alignment(member)
            || offset
                .checked_sub(start)
                .and_then(|at| usize::try_from(at).ok())
                .and_then(|at| read.bytes.as_host().as_slice().get(at..))
                .is_some_and(|bytes| alignment.is_ptr_aligned(bytes.as_ptr()))
    }

    /// Decide the recipients before committing any scope or cache interest.
    /// An optional subscriber can neither enlarge an export nor keep rejected
    /// bytes resident. A reopened key runs alone without a range index entry.
    pub(super) fn select(
        &mut self,
        physical: ByteRead,
        key: DemandKey,
        entry: &mut DemandEntry,
        returned: Option<(usize, &ReadResult)>,
        retry: bool,
        mixed: bool,
    ) -> Option<Priority> {
        let covered = returned.is_some_and(|(n, _)| physical.covers(key.0, n));
        if retry && covered {
            let required = entry.live_priority().filter(|p| *p != Priority::Prefetch);
            if required.is_none() {
                self.decline(std::mem::take(&mut entry.fetches));
            }
            return required;
        }
        if covered
            && self.paid_host
            && let Some((_, read)) = returned
        {
            // A subscriber may request a private copy, but that grants no
            // cache rights on the original. Only the unlocked delivery path
            // may attempt the copy, using spare credit if the pool permits.
            let mut copies = Waiters::new();
            let mut declined = Waiters::new();
            let mut i = 0;
            while i < entry.fetches.len() {
                match entry.fetches[i].recipient(physical, key.0, read) {
                    Recipient::View => i += 1,
                    Recipient::Decline => declined.push(entry.fetches.swap_remove(i)),
                    Recipient::Copy => copies.push(entry.fetches.swap_remove(i)),
                }
            }
            self.decline(declined);
            if !copies.is_empty() {
                self.members.push((key.0, SliceUse::Transient, copies));
            }
        }
        if mixed || (covered && entry.has_retry()) {
            self.isolate_required(physical, covered, key, entry)
        } else {
            None
        }
    }

    fn decline(&mut self, waiters: Waiters) {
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
    fn isolate_required(
        &mut self,
        physical: ByteRead,
        covered: bool,
        key: DemandKey,
        entry: &mut DemandEntry,
    ) -> Option<Priority> {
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
        // A paid transfer is the source whose alignment and backing
        // were validated. A detached cache copy can have a weaker alignment.
        let usage = if self.paid_host {
            SliceUse::Transient
        } else if let EntryState::Held { buffer, .. } = &entry.state {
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
