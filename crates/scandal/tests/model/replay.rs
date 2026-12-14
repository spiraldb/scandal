//! One transition loop for campaigns, replay and reduction. Strict replay
//! consumes observations too. Only scripted prefixes permit a fresh fair drain.
use std::panic::{AssertUnwindSafe, catch_unwind};

use serde::{Deserialize, Serialize};

use super::evidence::Probe;
use super::generate::Choices;
use super::host::{Action, Host, Observed};
use super::{Case, Check, Finding, Kind, MAX_EVENTS};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub action: Action,
    pub observed: Option<Observed>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub probes: Vec<Probe>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published: Vec<super::Output>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub case: Case,
    pub events: Vec<Event>,
    pub failure: Option<Finding>,
}

#[derive(Clone, Copy)]
enum Policy<'a> {
    Generate,
    Strict(&'a [Event]),
    Prefix(&'a [Action]),
}

struct Driver {
    last: usize,
    deferred: usize,
    choices: Choices,
}

impl Driver {
    fn choose(&mut self, c: &Case, enabled: &[Action], random: bool) -> Action {
        let find = |test: fn(&Action) -> bool| enabled.iter().find(|a| test(a)).copied();
        if let Some(a) = find(|a| matches!(a, Action::Cancel | Action::Retire(_) | Action::Join(_)))
        {
            return a;
        }
        if random {
            return enabled[self.choices.pick(enabled.len())];
        }
        let register = find(|a| matches!(a, Action::Register(..)));
        if !c.schedule.late_registration
            && let Some(a) = register
        {
            return a;
        }
        if let Some(a) = find(|a| matches!(a, Action::Issue(_))) {
            return a;
        }
        let mut completions = enabled
            .iter()
            .copied()
            .filter(|a| matches!(a, Action::Complete(_)));
        let completion = if c.schedule.newest_first {
            completions.next_back()
        } else {
            completions.next()
        };
        if let Some(a) = completion.or(register) {
            return a;
        }
        if let Some(a) = find(|a| matches!(a, Action::Deliver(..))) {
            return a;
        }
        // Give issuers a chance to park or dispatch more work, but bound
        // deferral even if a worker repeatedly yields a ready waiter.
        let mut tasks = enabled
            .iter()
            .copied()
            .filter(|a| matches!(a, Action::Execute(_) | Action::Return(_)));
        let task = if c.schedule.newest_first {
            tasks.next_back()
        } else {
            tasks.next()
        };
        if let Some(action) = task {
            if self.deferred >= 8 || find(|a| matches!(a, Action::Poll(_))).is_none() {
                self.deferred = 0;
                return action;
            }
            self.deferred += 1;
        }
        // After storage and notifications settle, rotate across live worker IDs.
        let next = enabled
            .iter()
            .copied()
            .find(|a| matches!(a,Action::Poll(id) if *id>self.last))
            .unwrap_or(enabled[0]);
        if let Action::Poll(id) = next {
            self.last = id;
        }
        next
    }
}

fn drive(c: &Case, policy: Policy<'_>, trace: &mut Vec<Event>, budget: usize) -> Check<()> {
    c.validate()?;
    let mut host = Host::new(c)?;
    let mut driver = Driver {
        last: usize::MAX,
        deferred: 0,
        choices: Choices::schedule(c.seed),
    };
    while !host.finished() {
        let step = trace.len();
        let enabled = host.enabled();
        let diverged = |detail: &str| {
            Finding::new(
                Kind::Divergence,
                format!("event {step}: {detail}, enabled {enabled:?}"),
            )
        };
        if enabled.is_empty() {
            return Err(Finding::new(
                Kind::Stalled,
                "no runnable worker, wake or completion",
            ));
        }
        if step >= budget {
            return Err(Finding::new(
                Kind::StepLimit,
                format!("budget {budget}, enabled {enabled:?}"),
            ));
        }
        let action = match policy {
            Policy::Strict(events) => {
                events
                    .get(step)
                    .ok_or_else(|| diverged("script ended early"))?
                    .action
            }
            Policy::Prefix(actions) if step < actions.len() => actions[step],
            _ => driver.choose(
                c,
                &enabled,
                matches!(policy, Policy::Generate) && step < c.schedule.random_steps,
            ),
        };
        if !enabled.contains(&action) {
            return Err(diverged(&format!("unavailable action {action:?}")));
        }
        trace.push(Event {
            action,
            observed: None,
            probes: vec![],
            published: vec![],
        });
        let prior = host.published().len();
        let observed = host.apply(action);
        trace[step].published = host.published()[prior..].to_vec();
        trace[step].probes = host.take_probes();
        for probe in &trace[step].probes {
            probe.verify(c)?;
        }
        trace[step].observed = Some(observed?);
        if let Policy::Strict(events) = policy
            && trace[step] != events[step]
        {
            return Err(diverged(&format!(
                "expected {:?}, got {:?}",
                events[step], trace[step]
            )));
        }
        host.verify()?;
    }
    host.finish()
}

fn execute(c: &Case, policy: Policy<'_>, budget: usize) -> Record {
    let mut events = Vec::new();
    let result = catch_unwind(AssertUnwindSafe(|| drive(c, policy, &mut events, budget)));
    let failure = match result {
        Ok(_) if matches!(policy, Policy::Prefix(actions) if actions.len() > events.len()) => {
            Some(Finding::new(Kind::Divergence, "unused decisions"))
        }
        Ok(outcome) => outcome.err(),
        Err(payload) => Some(Finding::new(
            Kind::Panic,
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_else(|| "non-string panic".into()),
        )),
    };
    Record {
        case: c.clone(),
        events,
        failure,
    }
}

/// Force a critical ordering, then drain under the same fairness rules.
/// An impossible prefix is a divergence even if the remaining output matches.
pub fn after(c: &Case, prefix: &[Action]) -> Record {
    execute(c, Policy::Prefix(prefix), MAX_EVENTS)
}

pub fn run(c: &Case) -> Record {
    let first = execute(c, Policy::Generate, MAX_EVENTS / 2);
    if first.failed_as(Kind::StepLimit) {
        return execute(c, Policy::Generate, MAX_EVENTS);
    }
    first
}

impl Record {
    pub fn failed_as(&self, kind: Kind) -> bool {
        self.failure.as_ref().is_some_and(|f| f.kind == kind)
    }

    pub fn strict(&self) -> Check<Self> {
        self.case.validate()?;
        if self.events.len() > MAX_EVENTS {
            return Err(Finding::new(Kind::InvalidCase, "event cap exceeded"));
        }
        let actual = execute(&self.case, Policy::Strict(&self.events), MAX_EVENTS);
        if actual.events != self.events || actual.failure != self.failure {
            let i = actual
                .events
                .iter()
                .zip(&self.events)
                .position(|(a, b)| a != b)
                .unwrap_or_else(|| actual.events.len().min(self.events.len()));
            return Err(Finding::new(
                Kind::Divergence,
                format!(
                    "first divergence at {i}, expected {:?} / {:?}, got {:?} / {:?}",
                    self.events.get(i),
                    self.failure,
                    actual.events.get(i),
                    actual.failure
                ),
            ));
        }
        Ok(actual)
    }

    /// Try changes on fresh engines. A candidate must retain the original
    /// diagnostic and critical interaction, and replay with no new choices.
    pub fn reduce(&self) -> Self {
        if self.failure.is_none() || self.strict().is_err() {
            return self.clone();
        }
        let mut best = self.clone();
        let mut prefix: Vec<_> = self.events.iter().map(|e| e.action).collect();
        let mut attempts = 0;
        let needed = self.interactions();
        let accepts = |r: &Self| {
            r.failure == self.failure && r.interactions() == needed && r.strict().is_ok()
        };
        let mut width = prefix.len();
        while width > 0 && attempts < 64 {
            let mut i = 0;
            while i + width <= prefix.len() && attempts < 64 {
                let mut trial = prefix.clone();
                trial.drain(i..i + width);
                attempts += 1;
                let r = execute(&best.case, Policy::Prefix(&trial), MAX_EVENTS);
                if r.events.len() <= best.events.len() && accepts(&r) {
                    best = r;
                    prefix = trial;
                } else {
                    i += width;
                }
            }
            width /= 2;
        }
        let mut try_case = |c: Case, best: &mut Self| {
            for length in [prefix.len(), 0] {
                let actions = &prefix[..length];
                let trial = execute(&c, Policy::Prefix(actions), MAX_EVENTS);
                if accepts(&trial) {
                    prefix.truncate(length);
                    *best = trial;
                    break;
                }
            }
        };
        for field in 0..10 {
            let mut c = best.case.clone();
            match field {
                0 => c.workers = 1,
                1 => c.reads = 1,
                2 => c.layout.partitions.clear(),
                3 => c.layout.scores.clear(),
                4 => c.layout.payloads.clear(),
                5 => c.layout.zones.clear(),
                6 => c.deletes.clear(),
                7 => c.layout.merge = 0,
                8 => c.layout.evidence = false,
                _ => c.layout.dictionary = false,
            }
            try_case(c, &mut best);
        }
        let mut size = best.case.rows.len() / 2;
        while size > 0 {
            let mut c = best.case.clone();
            c.rows.truncate(size);
            c.deletes.retain(|&i| i < size);
            for cuts in [
                &mut c.layout.partitions,
                &mut c.layout.scores,
                &mut c.layout.payloads,
                &mut c.layout.zones,
            ] {
                cuts.retain(|&i| i < size);
            }
            try_case(c, &mut best);
            size /= 2;
        }
        for side in [true, false] {
            let mut c = best.case.clone();
            if let super::Predicate::And(left, right) | super::Predicate::Or(left, right) =
                c.predicate
            {
                c.predicate = if side { *left } else { *right };
                try_case(c, &mut best);
            }
        }
        for score in [true, false] {
            let mut c = best.case.clone();
            for row in &mut c.rows {
                let value = if score {
                    &mut row.score
                } else {
                    &mut row.payload
                };
                if value.is_some() {
                    *value = Some(0);
                }
            }
            try_case(c, &mut best);
        }
        best
    }
}
