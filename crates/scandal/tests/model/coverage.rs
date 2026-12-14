//! A single trace summary for coverage and interaction-preserving reduction.
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::Contract;
use super::host::{Action, Observed};
use super::replay::Record;

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Interactions {
    pub probed: bool,
    pub tightened_during_read: bool,
    pub parked_retirement: bool,
    pub before_registration: bool,
    pub replaced: bool,
    pub completed_after_handoff: bool,
    pub reversed_parked_return: bool,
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
        let mut held_at_retirement = BTreeSet::new();
        let mut tasks = BTreeMap::new();
        let mut unexecuted = BTreeSet::new();
        for event in &self.events {
            result.probed |= !event.probes.is_empty();
            match (event.action, event.observed) {
                (Action::Tighten(_), Some(Observed::Ok)) => {
                    result.tightened_during_read = !pending.is_empty();
                }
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
                    let reversed = tasks.first_key_value().is_some_and(|(&t, _)| t < ticket);
                    result.reversed_return |= reversed;
                    if let Some(issuer) = tasks.remove(&ticket) {
                        let waiting = parked.contains(&issuer);
                        result.parked_return |= waiting;
                        result.reversed_parked_return |= reversed && waiting;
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
                    result.completed_after_handoff |=
                        result.replaced && held_at_retirement.contains(&id);
                    result.late |= observation == Observed::Late;
                }
                (Action::Retire(id), Some(Observed::Ok)) => {
                    result.parked_retirement = parked.remove(&id);
                    result.before_registration = !result.parked_retirement;
                    if result.parked_retirement {
                        held_at_retirement.clone_from(&pending);
                    }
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
    properties: BTreeMap<&'static str, usize>,
    variants: BTreeMap<&'static str, usize>,
    observed: BTreeMap<&'static str, usize>,
}

impl Counts {
    pub fn empty() -> Self {
        Self {
            properties: BTreeMap::from([("success", 0), ("cancel_after_issue", 0)]),
            variants: [
                "lookup",
                "tighten",
                "reference",
                "generated",
                "evidence",
                "dictionary",
                "coalescing",
                "handoff",
                "offload",
                "partitions",
                "materialization",
                "cancel",
            ]
            .into_iter()
            .map(|label| (label, 0))
            .collect(),
            ..Self::default()
        }
    }

    pub fn record(&mut self, variant: &'static str, record: &Record) {
        self.executed += 1;
        self.events += record.events.len();
        let property = match record.case.contract {
            Contract::Success => "success",
            Contract::CancelAfterIssue => "cancel_after_issue",
        };
        *self.properties.entry(property).or_default() += 1;
        *self.variants.get_mut(variant).expect("registered variant") += 1;
        let seen = record.interactions();
        for (label, hit) in [
            ("probed", seen.probed),
            ("tightened_during_read", seen.tightened_during_read),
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
            (
                "parked_handoff_with_outstanding_completion",
                seen.completed_after_handoff,
            ),
            ("reversed_return_with_park", seen.reversed_parked_return),
            ("replaced_with_overtake", seen.replaced && seen.overtaken),
        ] {
            *self.observed.entry(label).or_default() += usize::from(hit);
        }
    }
}
