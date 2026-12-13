//! A single trace summary for coverage and interaction-preserving reduction.
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::host::{Action, Observed};
use super::replay::Record;

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Interactions {
    pub parked_retirement: bool,
    pub before_registration: bool,
    pub replaced: bool,
    pub overtaken: bool,
    pub compute: bool,
    pub reversed_execution: bool,
    pub reversed_return: bool,
    pub held_result: bool,
    pub parked_return: bool,
    pub abandoned: bool,
    pub advanced_epoch: bool,
    pub read: bool,
    pub suppressed: bool,
    pub cancelled: bool,
    pub late: bool,
    pub cancellation_wake: bool,
    pub delivery_after_cancel: bool,
}

impl Record {
    pub fn interactions(&self) -> Interactions {
        let mut result = Interactions::default();
        let mut parked = BTreeSet::new();
        let mut pending = BTreeSet::new();
        let mut tasks = BTreeMap::new();
        let mut unexecuted = BTreeSet::new();
        for event in &self.events {
            match (event.action, event.observed) {
                (Action::Register(id, _), Some(Observed::Parked)) => {
                    parked.insert(id);
                }
                (Action::Register(..), Some(Observed::AlreadyAwake)) => {
                    result.advanced_epoch = true
                }
                (Action::Deliver(id, _), Some(Observed::Ok)) => {
                    result.delivery_after_cancel |= result.cancelled && parked.contains(&id);
                    parked.remove(&id);
                }
                (Action::Deliver(..), Some(Observed::Suppressed)) => result.suppressed = true,
                (Action::Poll(id), Some(Observed::Compute { ticket, .. })) => {
                    result.compute = true;
                    tasks.insert(ticket, id);
                    unexecuted.insert(ticket);
                }
                (Action::Execute(ticket), Some(Observed::Ok)) => {
                    result.held_result |= tasks.len() > unexecuted.len();
                    result.reversed_execution |= unexecuted.first().is_some_and(|&t| t < ticket);
                    unexecuted.remove(&ticket);
                }
                (Action::Return(ticket), Some(_)) => {
                    result.reversed_return |=
                        tasks.first_key_value().is_some_and(|(&t, _)| t < ticket);
                    if let Some(issuer) = tasks.remove(&ticket) {
                        result.parked_return |= parked.contains(&issuer);
                    }
                }
                (Action::Poll(id), Some(Observed::Done)) => {
                    tasks.retain(|ticket, issuer| {
                        if *issuer == id {
                            result.abandoned = true;
                            unexecuted.remove(ticket);
                        }
                        *issuer != id
                    });
                }
                (Action::Issue(id), Some(Observed::Read { .. })) => {
                    pending.insert(id);
                    result.read = true;
                }
                (Action::Complete(id), Some(observation)) => {
                    result.overtaken |= pending.first().is_some_and(|&old| old < id);
                    pending.remove(&id);
                    result.late |= observation == Observed::Late;
                }
                (Action::Retire(id), Some(Observed::Ok)) => {
                    result.parked_retirement = parked.remove(&id);
                    result.before_registration = !result.parked_retirement;
                }
                (Action::Join(_), Some(Observed::Ok)) => result.replaced = true,
                (Action::Cancel, Some(Observed::Cancelled { woken })) => {
                    result.cancelled = true;
                    result.cancellation_wake = woken > 0;
                }
                _ => {}
            }
        }
        result
    }
}

#[derive(Default, Serialize)]
pub struct Counts {
    pub executed: usize,
    pub events: usize,
    pub last_completed_seed: Option<u64>,
    variants: BTreeMap<&'static str, usize>,
    observed: BTreeMap<&'static str, usize>,
}

impl Counts {
    pub fn record(&mut self, variant: &'static str, record: &Record) {
        self.executed += 1;
        self.events += record.events.len();
        *self.variants.entry(variant).or_default() += 1;
        let seen = record.interactions();
        for (label, hit) in [
            ("parked_retirement", seen.parked_retirement),
            ("retire_before_registration", seen.before_registration),
            ("replacement", seen.replaced),
            ("overtaken", seen.overtaken),
            ("compute", seen.compute),
            ("reversed_execution", seen.reversed_execution),
            ("reversed_return", seen.reversed_return),
            ("held_result", seen.held_result),
            ("parked_return", seen.parked_return),
            ("abandoned", seen.abandoned),
            ("advanced_epoch", seen.advanced_epoch),
            ("issued", seen.read),
            ("cancelled", seen.cancelled),
            ("late_ack", seen.late),
            ("delivery_after_cancel", seen.delivery_after_cancel),
            ("synchronous_cancel_wake", seen.cancellation_wake),
        ] {
            *self.observed.entry(label).or_default() += usize::from(hit);
        }
    }
}
