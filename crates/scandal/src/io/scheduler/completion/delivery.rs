//! Move only live subscribers under the lock. Device operations and all callbacks
//! belong to the unlocked fan-out phase.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_error::{SharedVortexResult, vortex_err};

use super::super::PendingNotifications;
use crate::io::read_batch::unclaimed::Extent;
use crate::io::types::{ByteRead, DispatchPriority, PhysicalReadResult};
use crate::sync::CallbackPanicGuard;

use super::super::demand::{
    DemandEntry, DemandEntryState, DemandKey, FetchSubscriber, StripeDemand,
};
use super::{IoScheduler, SliceUse};

type Subscribers = SmallVec<[FetchSubscriber; 2]>;

pub(super) enum SliceDisposition {
    View,
    Copy,
    Decline,
}

impl FetchSubscriber {
    /// Only a consumable view can influence the shape of the cache.
    /// The same test applies before pricing and after unlocked admission.
    pub(super) fn disposition(
        &self,
        physical: ByteRead,
        member: ByteRead,
        read: &PhysicalReadResult,
    ) -> SliceDisposition {
        if self.priority.is_some_and(|p| p.is_required()) {
            SliceDisposition::View
        } else if physical.len() > member.len() && self.extent != Extent::Flexible {
            SliceDisposition::Decline
        } else if !ReadFanout::aligned(read, physical, member.with_alignment(self.alignment)) {
            SliceDisposition::Copy
        } else {
            SliceDisposition::View
        }
    }
}

pub(super) struct ReadFanout {
    paid_host: bool,
    notifications: PendingNotifications,
    slices: SmallVec<[(ByteRead, SliceUse, Subscribers); 2]>,
}

impl ReadFanout {
    pub(super) fn new(paid_host: bool) -> Self {
        Self {
            paid_host,
            notifications: PendingNotifications::default(),
            slices: SmallVec::new(),
        }
    }

    /// Only a new requirement can justify another transfer. A driver
    /// violating the issued alignment receives a terminal delivery error.
    pub(super) fn needs_reissue(
        stripe_demand: &StripeDemand,
        physical: ByteRead,
        member_keys: &[DemandKey],
        read: &PhysicalReadResult,
    ) -> bool {
        let host = read.bytes.as_host();
        debug_assert!(host.is_empty() || physical.alignment().is_ptr_aligned(host.as_ptr()));
        !stripe_demand.accepts_backing(physical, member_keys, host.len())
            || member_keys.iter().any(|key| {
                physical.covers(key.0, host.len())
                    && stripe_demand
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
    fn aligned(read: &PhysicalReadResult, physical: ByteRead, member: ByteRead) -> bool {
        let (
            ByteRead::Range {
                byte_offset: start, ..
            },
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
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
        returned: Option<(usize, &PhysicalReadResult)>,
        retry: bool,
        mixed: bool,
    ) -> Option<DispatchPriority> {
        let covered = returned.is_some_and(|(n, _)| physical.covers(key.0, n));
        if retry && covered {
            let required = entry.live_priority().filter(DispatchPriority::is_required);
            if required.is_none() {
                self.decline(std::mem::take(&mut entry.subscribers));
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
            let mut copies = Subscribers::new();
            let mut declined = Subscribers::new();
            let mut i = 0;
            while i < entry.subscribers.len() {
                match entry.subscribers[i].disposition(physical, key.0, read) {
                    SliceDisposition::View => i += 1,
                    SliceDisposition::Decline => declined.push(entry.subscribers.swap_remove(i)),
                    SliceDisposition::Copy => copies.push(entry.subscribers.swap_remove(i)),
                }
            }
            self.decline(declined);
            if !copies.is_empty() {
                self.slices.push((key.0, SliceUse::Transient, copies));
            }
        }
        // An upgraded device subscriber can require stricter alignment
        // even when it joined a range that cost no additional bytes.
        if mixed || (covered && ((key.1.is_device() && physical != key.0) || entry.has_retry())) {
            self.isolate_required(physical, covered, key, entry)
        } else {
            None
        }
    }

    fn decline(&mut self, subscribers: Subscribers) {
        if !subscribers.is_empty() {
            self.notifications.reject(
                subscribers,
                Arc::new(vortex_err!("speculative read superseded")),
            );
        }
    }

    /// A speculative neighbor can extend a physical read past the available
    /// bytes, or shift its base relative to a late device subscriber. Only
    /// retry the required subscribers that cannot consume the original result.
    fn isolate_required(
        &mut self,
        physical: ByteRead,
        covered: bool,
        key: DemandKey,
        entry: &mut DemandEntry,
    ) -> Option<DispatchPriority> {
        // Joining the exact requested transfer makes its error terminal.
        // A device subscriber requiring a stronger alignment never joined
        // a usable transfer, even if the byte ranges happen to be identical.
        if covered || key.0 == physical {
            let compatible = |subscriber: &FetchSubscriber| {
                if key.1.is_host() {
                    physical.len() <= key.0.len() || subscriber.extent != Extent::Retry
                } else {
                    physical.preserves_alignment(key.0.with_alignment(subscriber.alignment))
                }
            };
            if !entry.subscribers.iter().any(|subscriber| {
                subscriber.priority.is_some_and(|p| p.is_required()) && !compatible(subscriber)
            }) {
                return None;
            }
            let (ready, retry): (Subscribers, Subscribers) = std::mem::take(&mut entry.subscribers)
                .into_iter()
                .partition(compatible);
            entry.subscribers = retry;
            if !ready.is_empty() {
                entry.retainers.retain(|r| {
                    !ready
                        .iter()
                        .any(|subscriber| r.consumed_by(subscriber.scope_id))
                });
                self.push(key.0, entry, ready);
            }
        }
        entry.live_priority().filter(DispatchPriority::is_required)
    }

    pub(super) fn push(&mut self, read: ByteRead, entry: &DemandEntry, subscribers: Subscribers) {
        // A paid transfer is the source whose alignment and backing
        // were validated. A detached cache copy can have a weaker alignment.
        let usage = if self.paid_host {
            SliceUse::Transient
        } else if let DemandEntryState::Held { buffer, .. } = &entry.state {
            SliceUse::Detached(buffer.clone())
        } else if entry.has_consumers() {
            SliceUse::Retained
        } else {
            SliceUse::Transient
        };
        self.slices.push((read, usage, subscribers));
    }

    pub(super) fn settle(
        self,
        scheduler: &IoScheduler,
        physical: ByteRead,
        len: usize,
        result: SharedVortexResult<PhysicalReadResult>,
    ) -> PendingNotifications {
        let mut notifications = self.notifications;
        for (read, usage, subscribers) in self.slices {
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
                && let Some(sponsor) = subscribers
                    .iter()
                    .filter(|f| f.priority.is_some_and(|p| p.is_required()))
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
            for subscriber in subscribers {
                let delivery = match &member {
                    Err(err) => Err(Arc::clone(err)),
                    Ok(buf) if !buf.is_on_device() && buf.is_aligned_to(subscriber.alignment) => {
                        Ok(buf.clone())
                    }
                    Ok(buf) => match &upgrade {
                        Some((alignment, upgraded)) if *alignment >= subscriber.alignment => {
                            upgraded.clone()
                        }
                        _ => scheduler.aligned_handle(buf, subscriber.alignment),
                    },
                };
                notifications.push(subscriber, delivery);
            }
            let _ = CallbackPanicGuard::invoke(|| drop(member));
        }
        let _ = CallbackPanicGuard::invoke(|| drop(result));
        notifications.drain(Some(scheduler));
        notifications
    }
}
