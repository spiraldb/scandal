//! A single trace summary for coverage and interaction-preserving reduction.
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::host::{Action, Observed};
use super::operation::key_eq;
use super::oracle::key_cmp;
use super::replay::Record;
use super::{Budget, Case, Contract, Float, Node, Operator, Predicate, Probe, Value};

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
                (Action::Execute(ticket), Some(Observed::Error)) => {
                    tasks.remove(&ticket);
                    unexecuted.remove(&ticket);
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
    last_completed_seed: Option<u64>,
    properties: BTreeMap<&'static str, usize>,
    variants: BTreeMap<&'static str, usize>,
    observed: BTreeMap<&'static str, usize>,
    generated: BTreeMap<String, usize>,
}

/// Generated features, so a campaign shows what it actually reached.
fn features(c: &Case) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut nodes = vec![&c.plan];
    while let Some(node) = nodes.pop() {
        seen.insert(format!("node:{}", node.kind()));
        match node {
            Node::Partitions(parts) if parts.iter().any(|p| p.rows() == 0) => {
                seen.insert("node:empty_partition".into());
            }
            Node::Columns { rows, cuts, dict } => {
                if cuts.iter().flatten().any(|&x| x == 0 || x == *rows)
                    || cuts.iter().any(|c| c.windows(2).any(|p| p[0] == p[1]))
                {
                    seen.insert("node:empty_page".into());
                }
                if dict.contains(&true) {
                    seen.insert("node:dict".into());
                }
            }
            Node::Lazy {
                estimate: Some(e),
                child,
                ..
            } => {
                let side = ["under", "exact", "over"][(e.cmp(&child.rows()) as i8 + 1) as usize];
                seen.insert(format!("node:estimate_{side}"));
            }
            _ => {}
        }
        nodes.extend(node.children());
    }
    for column in &c.columns {
        seen.insert(format!("type:{:?}", column.ty));
        for v in column.values.iter().flatten() {
            if let Value::F64(Float(x)) = v {
                if x.is_nan() {
                    let sign = if x.is_sign_negative() { "-" } else { "+" };
                    seen.insert(format!("value:{sign}nan:{}", x.to_bits() & 1));
                } else if *x == 0.0 && x.is_sign_negative() {
                    seen.insert("value:-0".into());
                }
            }
        }
    }
    let mut predicates = vec![&c.predicate];
    while let Some(p) = predicates.pop() {
        seen.insert(match p {
            Predicate::Cmp(_, op, v) => format!("op:{op:?}:{:?}", v.ty()),
            Predicate::IsNull(_) => "op:is_null".into(),
            Predicate::And(..) => "op:and".into(),
            Predicate::Or(..) => "op:or".into(),
            Predicate::Not(_) => "op:not".into(),
        });
        predicates.extend(p.children());
    }
    seen.insert(format!("float_order:{:?}", c.float_order));
    if let Some(s) = c.split {
        seen.insert(format!("split:{s}"));
    }
    if let Some(a) = &c.aggregate {
        seen.insert(format!("aggregate:split={}", c.split.is_some()));
        for m in &a.measures {
            let name = format!("{m:?}");
            let ty = m.column().map_or("", |i| match c.columns[i].ty {
                super::Type::I32 => ":i32",
                super::Type::F64 => ":f64",
                super::Type::Utf8 => ":utf8",
            });
            seen.insert(format!(
                "measure:{}{ty}",
                &name[..name.find('(').unwrap_or(name.len())]
            ));
        }
        for (flag, on) in [
            ("skip_nans", a.skip_nans),
            ("total_order", a.total_order),
            ("reorderable", a.reorderable),
            ("filtered", a.filtered),
            ("partials", a.partials.is_some()),
        ] {
            seen.insert(format!("aggregate:{flag}={on}"));
        }
        seen.insert(format!("aggregate:int_sum={:?}", a.int_sum));
    } else if let Some(op) = &c.operator {
        seen.extend(operator(c, op));
    } else if c.split.is_none() {
        seen.insert("operation:scan".into());
    }
    if c.schedule.pct {
        seen.insert("schedule:pct".into());
    }
    seen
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
                "lazy",
                "materialization",
                "splits",
                "cancel",
                "probe:kind",
                "merge:zoned",
            ]
            .into_iter()
            .map(|label| (label, 0))
            .collect(),
            ..Self::default()
        }
    }

    /// Check each boundary so a duplicate in a later seed cannot mask a skip.
    pub fn finish_seed(&mut self, seed: u64, completed: usize) {
        for label in ["reference", "generated"] {
            assert_eq!(
                self.variants[label], completed,
                "expected one {label} case per seed through {seed}"
            );
        }
        assert_eq!(self.variants.values().sum::<usize>(), self.executed);
        assert_eq!(self.properties.values().sum::<usize>(), self.executed);
        self.last_completed_seed = Some(seed);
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
        if variant == "generated" {
            for feature in features(&record.case) {
                *self.generated.entry(feature).or_default() += 1;
            }
        }
        // The reference variant is a plain leaf by design.
        if let Some(a) = record
            .case
            .aggregate
            .as_ref()
            .filter(|_| variant != "reference")
        {
            let (nodes, zones) = record.metadata;
            let reads = record
                .events
                .iter()
                .any(|e| matches!(e.action, Action::Issue(_)));
            let ok = record.failure.is_none() && record.case.contract == Contract::Success;
            for (label, hit) in [
                ("aggregate", ok),
                ("aggregate_lazy_from_metadata", ok && nodes > 0),
                ("aggregate_zone_from_metadata", ok && zones > 0),
                ("aggregate_any_from_metadata", ok && nodes + zones > 0),
                (
                    "aggregate_whole_from_metadata",
                    ok && nodes + zones > 0 && !reads,
                ),
                ("aggregate_unfiltered", ok && !a.filtered),
            ] {
                *self.observed.entry(label).or_default() += usize::from(hit);
            }
        }
        let count = |test: fn(&super::replay::Event) -> bool| {
            record.events.iter().filter(|e| test(e)).count()
        };
        let faults = count(|e| matches!(e.action, Action::Fail(_)));
        let errors = count(|e| e.observed == Some(Observed::Error));
        let class = match record.case.budget {
            Budget::Unlimited => "budget_unlimited",
            Budget::Bytes(1) => "budget_minimal",
            Budget::Bytes(65536) => "budget_generous",
            Budget::Bytes(_) => "budget_tight",
        };
        *self.observed.entry("failed_reads_injected").or_default() += faults;
        let seen = record.interactions();
        for (label, hit) in [
            (class, true),
            ("fault_then_error", faults > 0 && errors > 0),
            ("fault_then_success", faults > 0 && errors == 0),
            ("memory_error", faults == 0 && errors > 0),
            (
                "withheld_for_memory",
                count(|e| e.observed == Some(Observed::Withheld)) > 0,
            ),
            ("reuse_sequential", record.case.reuse),
            (
                "operator_input",
                count(|e| e.observed == Some(Observed::Input)) > 0,
            ),
            (
                "operator_yield",
                record.case.operator.is_some()
                    && count(|e| e.observed == Some(Observed::Yield)) > 0,
            ),
            (
                "merge_passthrough",
                count(|e| matches!(e.observed, Some(Observed::Copied(_)))) > 0,
            ),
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

/// Operator kind, merge runs and policy, and where each probe key falls.
fn operator(c: &Case, op: &Operator) -> Vec<String> {
    let (column, order) = match op {
        Operator::Probe { column, order, .. } | Operator::Merge { column, order, .. } => {
            (*column, *order)
        }
    };
    let (kind, keys) = match (op, &c.plan) {
        (Operator::Merge { newest, .. }, Node::Partitions(runs)) => {
            let empty = runs.iter().any(|r| r.rows() == 0);
            return vec![
                format!("merge:newest={newest}"),
                format!("merge:runs={}", runs.len()),
                format!("merge:empty_run={empty}"),
            ];
        }
        (Operator::Probe { kind, keys, .. }, _) => (kind, keys),
        _ => return vec![],
    };
    let name = format!("{kind:?}");
    let mut seen = vec![format!(
        "probe:{}",
        &name[..name.find(' ').unwrap_or(name.len())]
    )];
    let cells = || c.columns[column].values.iter().flatten();
    for key in keys.iter().filter(|_| *kind != Probe::Rows) {
        let cmp = |v| key_cmp(order, Some(v), Some(key));
        seen.push(
            match () {
                _ if cells().any(|v| key_eq(order.nan_eq, Some(v), key)) => "probe_key:present",
                _ if cells().all(|v| cmp(v).is_lt()) => "probe_key:above_max",
                _ if cells().all(|v| cmp(v).is_gt()) => "probe_key:below_min",
                _ => "probe_key:absent",
            }
            .into(),
        );
    }
    let duplicate = keys.windows(2).any(|p| p[0] == p[1]);
    seen.push(format!(
        "probe:keys={} duplicate={duplicate}",
        keys.len().min(2)
    ));
    seen
}
