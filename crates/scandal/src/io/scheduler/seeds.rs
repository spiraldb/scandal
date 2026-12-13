//! Ordered index of dispatchable demand in one stripe. A seed key belongs
//! either to this index or to a provisional offer while it obtains credit.
//! Its wanted entry keeps the identity needed to reject a superseded offer.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};

use super::demand::DemandKey;
use crate::io::DispatchPriority;

pub(super) type SeedKey = (DispatchPriority, u64);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Pass {
    Pioneer,
    Ordinary,
}

impl Pass {
    fn bounds(self) -> (std::ops::Bound<SeedKey>, std::ops::Bound<SeedKey>) {
        let start = (DispatchPriority::Demand, 0);
        match self {
            Self::Pioneer => (Unbounded, Excluded(start)),
            Self::Ordinary => (Included(start), Unbounded),
        }
    }
}

#[derive(Default)]
pub(super) struct SeedQueue {
    index: BTreeMap<SeedKey, DemandKey>,
    next: u64,
    bypassed: Option<(SeedKey, usize)>,
}

impl SeedQueue {
    pub(super) const LOOKAHEAD_WINDOW: usize = 16;
    pub(super) const MAX_HEAD_BYPASSES: usize = 8;

    pub(super) fn len(&self) -> usize {
        self.index.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub(super) fn has_pioneer(&self) -> bool {
        matches!(
            self.index.first_key_value(),
            Some(((DispatchPriority::Pioneer, _), _))
        )
    }

    pub(super) fn queued(&self) -> impl Iterator<Item = DemandKey> + '_ {
        self.index.values().copied()
    }

    pub(super) fn insert(&mut self, key: DemandKey, priority: DispatchPriority) -> SeedKey {
        let seed_key = (priority, self.next);
        self.next = self.next.wrapping_add(1);
        self.restore(seed_key, key);
        seed_key
    }

    pub(super) fn restore(&mut self, seed_key: SeedKey, key: DemandKey) {
        let old = self.index.insert(seed_key, key);
        debug_assert!(old.is_none());
    }

    /// An outstanding offer may already own this seed key. Changing the
    /// identity in Wanted prevents that offer from ever restoring it.
    pub(super) fn remove(&mut self, seed_key: SeedKey) {
        self.index.remove(&seed_key);
        if self.bypassed.is_some_and(|(head, _)| head == seed_key) {
            self.bypassed = None;
        }
    }

    pub(super) fn replace(
        &mut self,
        token: &mut Option<SeedKey>,
        key: DemandKey,
        priority: Option<DispatchPriority>,
    ) {
        if let Some(old) = token.take() {
            self.remove(old);
        }
        *token = priority.map(|p| self.insert(key, p));
    }

    pub(super) fn first_matching(
        &self,
        pass: Pass,
        after: Option<SeedKey>,
        eligible: impl Fn(DemandKey) -> bool,
    ) -> Option<(SeedKey, DemandKey)> {
        let (start, end) = pass.bounds();
        self.index
            .range((after.map_or(start, Excluded), end))
            .find_map(|(&seed_key, &key)| eligible(key).then_some((seed_key, key)))
    }

    /// Bypass a credit-blocked head at most eight times, considering
    /// only the next sixteen live candidates in scheduling order.
    pub(super) fn fitting(
        &mut self,
        pass: Pass,
        after: Option<SeedKey>,
        max_bytes: Option<usize>,
    ) -> Option<(SeedKey, DemandKey)> {
        let (start, end) = pass.bounds();
        // A memory wait advances the search, but a byte-blocked head
        // still owns the bypass window for this entire turn.
        let fits =
            |key: DemandKey| pass == Pass::Pioneer || max_bytes.is_none_or(|n| key.0.len() <= n);
        let (&head, &first) = self.index.range((start, end)).next()?;
        let seed_key = if fits(first) {
            let Some(previous) = after else {
                return Some((head, first));
            };
            // A memory wait on either side of the same blocked seed key
            // must not open a fresh window or charge a later blocker.
            let resume = match self.bypassed {
                Some((seed_key, _))
                    if seed_key <= previous
                        && self.index.get(&seed_key).is_some_and(|&key| !fits(key)) =>
                {
                    Included(seed_key)
                }
                _ => Excluded(previous),
            };
            let (&next, &candidate) = self.index.range((resume, end)).next()?;
            if fits(candidate) {
                return Some((next, candidate));
            }
            next
        } else {
            head
        };
        let available = self.index.range((Excluded(seed_key), end));
        let count = self
            .bypassed
            .filter(|(head, _)| *head == seed_key)
            .map_or(0, |(_, count)| count);
        if count >= Self::MAX_HEAD_BYPASSES {
            return None;
        }
        let (&next, &candidate) = available
            .take(Self::LOOKAHEAD_WINDOW)
            .find(|(t, candidate)| after.is_none_or(|a| **t > a) && fits(**candidate))?;
        self.bypassed = Some((seed_key, count + 1));
        Some((next, candidate))
    }
}
