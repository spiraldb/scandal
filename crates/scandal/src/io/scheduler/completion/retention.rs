//! Optional retention is a two-phase transaction. The snapshot owns no interests.
//! Grants are provisional until publication rechecks the live demand entries.

use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;

use super::super::reservation::ReadReleaseGuard;
use crate::budget::{DetachPolicy, ResidentBytesPermit};
use crate::io::scope::ScopeId;
use crate::io::types::{ByteRead, MemoryPlacement, PhysicalReadResult};
use crate::sync::CallbackPanicGuard;

use super::super::demand::{
    CoalescedSlab, DeferredCacheDrops, DemandEntry, DemandEntryState, DemandKey, FetchSubscriber,
    InFlightGroup, SlabInterest, StripeDemand,
};
use super::delivery::SliceDisposition;
use super::{IoScheduler, SliceUse};

#[derive(Default)]
pub(super) struct Interest {
    slab: Option<(u64, u64)>,
    gap: bool,
    slices: SmallVec<[(usize, Alignment); 2]>,
}

impl DemandEntry {
    fn hint_alignment(&self, view: impl Fn(&FetchSubscriber) -> bool) -> Option<Alignment> {
        self.retainers
            .iter()
            .filter(|r| {
                !self
                    .subscribers
                    .iter()
                    .any(|f| r.consumed_by(f.scope_id) && view(f))
            })
            .map(|r| r.alignment)
            .max()
    }
}

impl Interest {
    pub(super) fn snapshot(
        group: &InFlightGroup,
        stripe_demand: &StripeDemand,
        len: usize,
        object_len: Option<u64>,
        paid: Option<&PhysicalReadResult>,
    ) -> Option<Self> {
        let mut interest = Self::default();
        let mut useful = 0usize;
        let mut retained = 0usize;
        let mut shared = false;
        let mut scope_owned = false;
        for (index, key) in group.member_keys.iter().enumerate() {
            useful = useful.saturating_add(key.0.len());
            let Some(entry) = stripe_demand.entries.get(key) else {
                continue;
            };
            let view = |f: &FetchSubscriber| {
                paid.is_none_or(|read| {
                    matches!(
                        f.disposition(group.physical_read, key.0, read),
                        SliceDisposition::View
                    )
                })
            };
            // A lease can withdraw only individual ranges. It must not pin
            // a whole slab for the rest of the scan.
            scope_owned |= entry.subscribers.iter().any(view)
                || !entry.shared_scopes.is_empty()
                || entry.retainers.iter().any(|r| r.interest.owner().is_none());
            let requested = entry
                .subscribers
                .iter()
                .filter(|f| f.retain && view(f))
                .map(|f| f.alignment)
                .max();
            let explicit = !entry.shared_scopes.is_empty() || requested.is_some();
            // A worker may need the same transfer at a different row cut.
            // Only a full slab grant is useful for such future subranges.
            shared |= explicit || entry.subscribers.iter().any(|f| f.reuse);
            let hint = entry.hint_alignment(view);
            if explicit || hint.is_some() {
                // Only an addressable member can outlive its publication.
                if matches!(key.0, ByteRead::Range { .. }) {
                    let alignment = requested.max(hint).unwrap_or(key.0.alignment());
                    interest.slices.push((index, alignment));
                }
                retained = retained.saturating_add(key.0.len());
            }
        }

        // Pick one owner for a host allocation. Keep gaps for subsequent waves,
        // except when a few one-shot hints would pin a large backing allocation.
        if scope_owned && group.placement == MemoryPlacement::Host && len > 0 {
            let useful_gap = len > useful && !DetachPolicy::should_detach(retained, len);
            interest.gap = len > useful || matches!(group.physical_read, ByteRead::Suffix { .. });
            interest.slab = match group.physical_read {
                ByteRead::Range {
                    byte_offset: offset,
                    ..
                } if len == group.physical_read.len() && (shared || useful_gap) => {
                    offset.checked_add(len as u64).map(|end| (offset, end))
                }
                ByteRead::Suffix { .. } => {
                    object_len.and_then(|end| end.checked_sub(len as u64).map(|start| (start, end)))
                }
                _ => None,
            };
        }
        (interest.slab.is_some() || !interest.slices.is_empty()).then_some(interest)
    }

    // The original grant already pays for metered host aliases. Host
    // accounting, copies and device slicing can all run without a demand lock.
    pub(super) fn acquire(
        self,
        scheduler: &IoScheduler,
        physical: ByteRead,
        member_keys: &[DemandKey],
        parent: &BufferHandle,
        funded: bool,
    ) -> Retention {
        let mut retention = Retention::default();
        if parent.is_on_device() {
            // A subview could pin the entire device backing. A full
            // member can instead own the physical transfer's permit.
            if let Some((index, _)) = self
                .slices
                .into_iter()
                .find(|(i, _)| member_keys[*i].0 == physical)
                && let Some(alignment) = CallbackPanicGuard::invoke(|| parent.alignment())
            {
                retention.held.push((
                    index,
                    Some(DemandEntryState::Held {
                        backing_bytes: physical.len(),
                        buffer: parent.clone(),
                        alignment,
                        _permit: None,
                    }),
                ));
            }
            return retention;
        }
        if let Some((offset, end)) = self.slab
            && let Some(funding) =
                RetentionFunding::acquire(scheduler, parent.len(), MemoryPlacement::Host, funded)
        {
            retention.gap = self.gap.then(Gap::default);
            retention.slab = Some(CoalescedSlab {
                backing_bytes: physical.len(),
                placement: MemoryPlacement::Host,
                offset,
                end,
                buffer: if funding.0.is_some() {
                    BufferHandle::new_host(parent.as_host().detach())
                } else {
                    parent.clone()
                },
                owners: Default::default(),
                _permit: funding.0,
            });
            return retention;
        }

        // A denied slab needn't cost a small retained member its cache hit.
        for (index, alignment) in self.slices {
            let (read, placement) = member_keys[index];
            let len = read.len().min(parent.len());
            if len == 0 {
                continue;
            }
            // Reuse a paid dense parent when it fits the cache item
            // policy. A sparse member must qualify for a separate grant.
            let shared = funded
                && !DetachPolicy::should_detach(len, parent.len())
                && parent.is_aligned_to(alignment)
                && scheduler
                    .budget()
                    .is_some_and(|b| b.can_cache_segment(parent.len()));
            if let Some(mut funding) = RetentionFunding::acquire(scheduler, len, placement, shared)
                && let Ok(buffer) = scheduler.slice_member(
                    parent,
                    parent.len(),
                    physical,
                    read,
                    alignment,
                    if shared {
                        SliceUse::Shared
                    } else {
                        SliceUse::Independent
                    },
                )
            {
                let buffer = if funded
                    && let Some(permit) = funding.0.take()
                    && let Some(bytes) = buffer.as_host_opt()
                {
                    BufferHandle::new_host(permit.attach(bytes.clone()))
                } else {
                    buffer
                };
                retention.held.push((
                    index,
                    Some(DemandEntryState::Held {
                        backing_bytes: if shared { physical.len() } else { len },
                        alignment: buffer.alignment(),
                        buffer,
                        _permit: funding.0,
                    }),
                ));
            }
        }
        retention
    }
}

/// An absent permit means an already paid alias or unlimited caching.
/// A failed acquisition yields no grant.
struct RetentionFunding(Option<ResidentBytesPermit>);

impl RetentionFunding {
    fn acquire(
        scheduler: &IoScheduler,
        len: usize,
        placement: MemoryPlacement,
        shared: bool,
    ) -> Option<Self> {
        let Some(budget) = &scheduler.budget else {
            return Some(Self(None));
        };
        if shared {
            return budget.can_cache_segment(len).then_some(Self(None));
        }
        // Optional retention only uses spare capacity. Reclamation for
        // required work belongs to dispatch, where demand is known.
        let permit = budget.try_reserve_resident_bytes_for(len, placement)?;
        Some(Self(Some(permit)))
    }
}

// A provisional slab grant carries no authority to pin bytes on behalf
// of a one-shot reader. Decide that only after selecting every disposition.
#[derive(Default)]
struct Gap {
    candidates: SmallVec<[((ScopeId, ByteRead), SlabInterest); 2]>,
    retained: usize,
}

#[derive(Default)]
pub(super) struct Retention {
    slab: Option<CoalescedSlab>,
    gap: Option<Gap>,
    held: SmallVec<[(usize, Option<DemandEntryState>); 2]>,
    next: usize,
}

impl Retention {
    /// An exact shared transfer already has one key, one backing and one
    /// grant. Give it to the entry instead of making it compete with gaps.
    /// Without a finite host budget, admit up to one minimum stripe per
    /// subshard here. Larger or later reads keep the two rotating slabs.
    pub(super) fn publish_exact(
        &mut self,
        entry: &mut DemandEntry,
        retained: usize,
        scheduler: &IoScheduler,
    ) -> bool {
        let Some(slab) = &self.slab else { return false };
        if self.gap.is_some()
            || entry.shared_scopes.is_empty()
            || (unmetered(scheduler)
                && retained.saturating_add(slab.buffer.len()) > 4 * 1024 * 1024)
        {
            return false;
        }
        let Some(slab) = self.slab.take() else {
            return false;
        };
        entry.state = DemandEntryState::Held {
            alignment: slab.buffer.alignment(),
            backing_bytes: slab.backing_bytes,
            buffer: slab.buffer,
            _permit: slab._permit,
        };
        true
    }

    pub(super) fn observe(&mut self, read: ByteRead, entry: &DemandEntry) {
        let Some(slab) = &mut self.slab else {
            return;
        };
        // A suffix slab's end is the extent used to validate its stripe.
        let read = read.resolve_suffix(Some(slab.end));
        slab.owners.extend(
            entry
                .shared_scopes
                .iter()
                .map(|&scope| ((scope, read), SlabInterest::Consumer)),
        );
        slab.owners.extend(
            entry
                .subscribers
                .iter()
                .filter(|f| f.reuse)
                .map(|f| ((f.scope_id, read), SlabInterest::Consumer)),
        );
        // Only a real gap (or a discovered suffix) gives a one-shot consumer
        // an independent reason to keep the entire transfer.
        if let Some(gap) = &mut self.gap {
            if !entry.shared_scopes.is_empty() || entry.hint_alignment(|_| true).is_some() {
                gap.retained = gap.retained.saturating_add(read.len());
            }
            // A fetch already subscribed at publication consumes the hint
            // for its scope, just like a later exact hit in flush.
            gap.candidates.extend(
                entry
                    .retainers
                    .iter()
                    .filter(|r| r.interest.owner().is_none())
                    .map(|r| ((r.scope, read), SlabInterest::PendingHint)),
            );
            gap.candidates.extend(
                entry
                    .subscribers
                    .iter()
                    .map(|f| ((f.scope_id, read), SlabInterest::Consumer)),
            );
        }
    }

    // Traverse the sorted grants once. A withdrawn grant stays here until unlock.
    pub(super) fn publish_member(
        &mut self,
        index: usize,
        entry: &mut DemandEntry,
        ack: &mut ReadReleaseGuard<'_>,
    ) -> bool {
        while self
            .held
            .get(self.next)
            .is_some_and(|(candidate, _)| *candidate < index)
        {
            self.next += 1;
        }
        let Some((candidate, state)) = self.held.get_mut(self.next) else {
            return false;
        };
        if *candidate != index {
            return false;
        }
        self.next += 1;
        if !entry.has_consumers() {
            return false;
        }
        if let Some(DemandEntryState::Held {
            buffer, _permit, ..
        }) = state
            && buffer.is_on_device()
            && !ack.retain_device(_permit)
        {
            return false;
        }
        let Some(held) = state.take() else {
            return false;
        };
        entry.state = held;
        true
    }

    pub(super) fn publish_slab(
        &mut self,
        scheduler: &IoScheduler,
        stripe_demand: &mut StripeDemand,
        superseded: &mut DeferredCacheDrops,
    ) {
        if let Some(gap) = self.gap.take()
            && let Some(slab) = &mut self.slab
            && !DetachPolicy::should_detach(gap.retained, slab.buffer.len())
        {
            slab.owners.extend(gap.candidates);
        }
        let Some(slab) = self.slab.take_if(|slab| !slab.owners.is_empty()) else {
            return;
        };
        let slabs = &mut stripe_demand.gap_slabs;
        let mut released = 0usize;
        if unmetered(scheduler) {
            while slabs.len() >= 2 {
                if let Some(old) = slabs.pop_front() {
                    released += old.buffer.len();
                    superseded.slab(old);
                }
            }
        } else {
            // Keep the newest previous wave, sibling scopes and outstanding
            // hints. A later group can finish before the earlier groups use
            // their directory. The slab cap and budget still bound retention.
            // A wave can have many owner/read pairs for the same scope.
            let owners = (slab.owners.len() > 8 && !slabs.is_empty()).then(|| {
                slab.owners
                    .keys()
                    .map(|&(id, _)| id)
                    .collect::<FxHashSet<_>>()
            });
            let mut kept_previous = false;
            for _ in 0..slabs.len() {
                let Some(old) = slabs.pop_back() else {
                    break;
                };
                let previous = old.end <= slab.offset
                    && old.owners.iter().all(|((owner, _), interest)| {
                        *interest == SlabInterest::Consumer
                            && owners.as_ref().map_or_else(
                                || slab.owners.keys().any(|(scope, _)| scope == owner),
                                |set| set.contains(owner),
                            )
                    });
                if previous && kept_previous {
                    released += old.buffer.len();
                    superseded.slab(old);
                } else {
                    kept_previous |= previous;
                    slabs.push_front(old);
                }
            }
            const MAX_METERED_GAP_SLABS: usize = 64;
            while slabs.len() >= MAX_METERED_GAP_SLABS {
                if let Some(old) = slabs.pop_front() {
                    released += old.buffer.len();
                    superseded.slab(old);
                }
            }
        }
        stripe_demand.retained -= released;
        stripe_demand.retained += slab.buffer.len();
        slabs.push_back(slab);
    }
}

fn unmetered(scheduler: &IoScheduler) -> bool {
    scheduler
        .budget()
        .is_none_or(|budget| budget.capacity_bytes() == usize::MAX)
}
