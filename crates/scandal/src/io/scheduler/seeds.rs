//! Ordered index of dispatchable demand in one stripe. A ticket belongs
//! either to this index or to a provisional offer while it obtains credit.
//! Its wanted entry keeps the identity needed to reject a superseded offer.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

use super::demand::DemandKey;
use crate::io::Priority;

pub(super) type Ticket = (Priority, u64);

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
            Some(((Priority::Pioneer, _), _))
        )
    }

    pub(super) fn queued(&self) -> impl Iterator<Item = DemandKey> + '_ {
        self.index.values().copied()
    }

    pub(super) fn insert(&mut self, key: DemandKey, priority: Priority) -> Ticket {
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
        priority: Option<Priority>,
    ) {
        if let Some(old) = token.take() {
            self.remove(old);
        }
        *token = priority.map(|p| self.insert(key, p));
    }

    pub(super) fn first_matching(
        &self,
        after: Option<Ticket>,
        eligible: impl Fn(DemandKey) -> bool,
    ) -> Option<(Ticket, DemandKey)> {
        self.index
            .range((after.map_or(Unbounded, Excluded), Unbounded))
            .find_map(|(&ticket, &key)| eligible(key).then_some((ticket, key)))
    }

    /// Bypass a credit-blocked head at most eight times, considering
    /// only the next sixteen live candidates in scheduling order.
    pub(super) fn fitting(
        &mut self,
        after: Option<Ticket>,
        max_bytes: Option<usize>,
    ) -> Option<(Ticket, DemandKey)> {
        let mut available = self
            .index
            .range((after.map_or(Unbounded, Excluded), Unbounded));
        let (&ticket, &key) = available.next()?;
        let Some(limit) =
            max_bytes.filter(|&limit| ticket.0 != Priority::Pioneer && key.0.len() > limit)
        else {
            return Some((ticket, key));
        };
        let count = self
            .bypassed
            .filter(|(head, _)| *head == ticket)
            .map_or(0, |(_, count)| count);
        if count >= Self::MAX_HEAD_BYPASSES {
            return None;
        }
        let (&next, &candidate) = available
            .take(Self::LOOKAHEAD_WINDOW)
            .find(|(_, candidate)| candidate.0.len() <= limit)?;
        self.bypassed = Some((ticket, count + 1));
        Some((next, candidate))
    }
}
