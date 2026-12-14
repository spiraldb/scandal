//! Ordered index of dispatchable demand in one stripe. A ticket belongs
//! either to this index or to a provisional offer while it obtains credit.
//! Its wanted entry keeps the identity needed to reject a superseded offer.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};

use super::demand::DemandKey;
use crate::io::DispatchPriority;

pub(super) type Ticket = (DispatchPriority, u64);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Pass {
    Pioneer,
    Ordinary,
}

impl Pass {
    fn bounds(self) -> (std::ops::Bound<Ticket>, std::ops::Bound<Ticket>) {
        let start = (DispatchPriority::Demand, 0);
        match self {
            Self::Pioneer => (Unbounded, Excluded(start)),
            Self::Ordinary => (Included(start), Unbounded),
        }
    }
}

#[derive(Default)]
pub(super) struct Seeds {
    index: BTreeMap<Ticket, DemandKey>,
    next: u64,
    bypassed: Option<(Ticket, usize)>,
}

impl Seeds {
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

    pub(super) fn insert(&mut self, key: DemandKey, priority: DispatchPriority) -> Ticket {
        let ticket = (priority, self.next);
        self.next = self.next.wrapping_add(1);
        self.restore(ticket, key);
        ticket
    }

    pub(super) fn restore(&mut self, ticket: Ticket, key: DemandKey) {
        let old = self.index.insert(ticket, key);
        debug_assert!(old.is_none());
    }

    /// An outstanding offer may already own this ticket. Changing the
    /// identity in Wanted prevents that offer from ever restoring it.
    pub(super) fn remove(&mut self, ticket: Ticket) {
        self.index.remove(&ticket);
        if self.bypassed.is_some_and(|(head, _)| head == ticket) {
            self.bypassed = None;
        }
    }

    pub(super) fn replace(
        &mut self,
        token: &mut Option<Ticket>,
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
        after: Option<Ticket>,
        eligible: impl Fn(DemandKey) -> bool,
    ) -> Option<(Ticket, DemandKey)> {
        let (start, end) = pass.bounds();
        self.index
            .range((after.map_or(start, Excluded), end))
            .find_map(|(&ticket, &key)| eligible(key).then_some((ticket, key)))
    }

    /// Bypass a credit-blocked head at most eight times, considering
    /// only the next sixteen live candidates in scheduling order.
    pub(super) fn fitting(
        &mut self,
        pass: Pass,
        after: Option<Ticket>,
        max_bytes: Option<usize>,
    ) -> Option<(Ticket, DemandKey)> {
        let (start, end) = pass.bounds();
        // A memory wait advances the search, but a byte-blocked head
        // still owns the bypass window for this entire turn.
        let fits =
            |key: DemandKey| pass == Pass::Pioneer || max_bytes.is_none_or(|n| key.0.len() <= n);
        let (&head, &first) = self.index.range((start, end)).next()?;
        let ticket = if fits(first) {
            let Some(previous) = after else {
                return Some((head, first));
            };
            // A memory wait on either side of the same blocked ticket
            // must not open a fresh window or charge a later blocker.
            let resume = match self.bypassed {
                Some((ticket, _))
                    if ticket <= previous
                        && self.index.get(&ticket).is_some_and(|&key| !fits(key)) =>
                {
                    Included(ticket)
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
        let available = self.index.range((Excluded(ticket), end));
        let count = self
            .bypassed
            .filter(|(head, _)| *head == ticket)
            .map_or(0, |(_, count)| count);
        if count >= Self::MAX_HEAD_BYPASSES {
            return None;
        }
        let (&next, &candidate) = available
            .take(Self::LOOKAHEAD_WINDOW)
            .find(|(t, candidate)| after.is_none_or(|a| **t > a) && fits(**candidate))?;
        self.bypassed = Some((ticket, count + 1));
        Some((next, candidate))
    }
}
