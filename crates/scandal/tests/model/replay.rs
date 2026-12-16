//! One transition loop for campaigns, replay and reduction. Strict replay
//! consumes observations too. Only scripted prefixes permit a fresh fair drain.
use std::panic::{AssertUnwindSafe, catch_unwind};

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::generate::Choices;
use super::host::{Action, Host, Observed};
use super::{Budget, Case, Check, Finding, Kind, MAX_EVENTS, Node, Predicate};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub action: Action,
    pub observed: Option<Observed>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub probes: Vec<super::evidence::Probe>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published: Vec<super::Output>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub case: Case,
    pub events: Vec<Event>,
    pub failure: Option<Finding>,
    /// Lazy nodes and zones answered from metadata. Coverage only.
    #[serde(skip)]
    pub metadata: (u64, u64),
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
    priorities: BTreeMap<(u8, usize), u64>,
    lowest: u64,
}

/// The actor, read or task an action advances. Priorities follow entities.
fn entity(action: Action) -> (u8, usize) {
    match action {
        Action::Poll(id) | Action::Register(id, _) | Action::Deliver(id, _) => (0, id),
        Action::Complete(read) | Action::Fail(read) => (1, read),
        Action::Execute(ticket) | Action::Return(ticket) => (2, ticket),
        Action::Tighten(_)
        | Action::Issue(_)
        | Action::Retire(_)
        | Action::Join(_)
        | Action::Cancel => (3, 0),
    }
}

impl Driver {
    /// Move an entity below every initial priority, newest demotion lowest.
    fn demote(&mut self, action: Action) {
        self.lowest -= 1;
        self.priorities.insert(entity(action), self.lowest);
    }

    fn choose(&mut self, c: &Case, step: usize, enabled: &[Action], pct: bool) -> Action {
        let find = |test: fn(&Action) -> bool| enabled.iter().find(|a| test(a)).copied();
        if let Some(a) = find(|a| matches!(a, Action::Cancel | Action::Retire(_) | Action::Join(_)))
        {
            return a;
        }
        if pct {
            let (priorities, choices) = (&mut self.priorities, &mut self.choices);
            let chosen = *enabled
                .iter()
                .max_by_key(|&&a| {
                    *priorities
                        .entry(entity(a))
                        .or_insert_with(|| (1 << 32) + choices.pick(1 << 30) as u64)
                })
                .expect("nonempty");
            if c.schedule.change_points.contains(&step) {
                self.demote(chosen);
            }
            return chosen;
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
            .filter(|a| matches!(a, Action::Complete(_) | Action::Fail(_)));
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

fn drive(c: &Case, policy: Policy<'_>, trace: &mut Vec<Event>, budget: usize) -> Check<(u64, u64)> {
    c.validate()?;
    let mut host = Host::new(c)?;
    let mut driver = Driver {
        last: usize::MAX,
        deferred: 0,
        choices: Choices::schedule(c.seed),
        priorities: BTreeMap::new(),
        lowest: 1 << 31,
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
                step,
                &enabled,
                matches!(policy, Policy::Generate) && c.schedule.pct,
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
        let observed = host.apply(action, &mut trace[step].published);
        trace[step].probes = host.take_probes();
        for probe in &trace[step].probes {
            probe.verify(c)?;
        }
        let observed = observed?;
        if observed == Observed::Yield {
            driver.demote(action);
        }
        trace[step].observed = Some(observed);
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
    host.finish()?;
    Ok(host.metadata)
}

fn execute(c: &Case, policy: Policy<'_>, budget: usize) -> Record {
    let mut events = Vec::new();
    let mut metadata = (0, 0);
    let result = catch_unwind(AssertUnwindSafe(|| drive(c, policy, &mut events, budget)));
    let failure = match result {
        Ok(_) if matches!(policy, Policy::Prefix(actions) if actions.len() > events.len()) => {
            Some(Finding::new(Kind::Divergence, "unused decisions"))
        }
        Ok(Ok(seen)) => {
            metadata = seen;
            None
        }
        Ok(Err(f)) => Some(f),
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
        metadata,
    }
}

/// Run one worker and its compute dependencies up to the first storage
/// wait. Leave registration and all storage callbacks to the caller.
pub fn until_blocked(c: &Case) -> Vec<Action> {
    let mut host = Host::new(c).expect("single worker fixture");
    let mut prefix = Vec::new();
    let mut step = |action| {
        assert!(host.enabled().contains(&action), "{action:?}");
        prefix.push(action);
        host.apply(action, &mut Vec::new()).expect("setup action")
    };
    for _ in 0..MAX_EVENTS {
        match step(Action::Poll(0)) {
            Observed::Yield => {}
            Observed::Compute { ticket, .. } => {
                assert_eq!(step(Action::Execute(ticket)), Observed::Ok);
                assert_eq!(step(Action::Return(ticket)), Observed::Ok);
            }
            Observed::Blocked(0) => return prefix,
            other => panic!("expected a storage wait, got {other:?}"),
        }
    }
    panic!("worker never blocked")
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
        for field in 0..7 {
            let mut c = best.case.clone();
            match field {
                0 => c.workers = 1,
                1 => c.reads = 1,
                2 => c.merge = 0,
                3 => c.reuse = false,
                4 => c.faults = None,
                5 => c.budget = Budget::Unlimited,
                _ => c.plan = Node::leaf(c.rows()),
            }
            try_case(c, &mut best);
        }
        let mut size = best.case.rows() / 2;
        while size > 0 && best.case.plan == Node::leaf(best.case.rows()) {
            let mut c = best.case.clone();
            c.columns
                .iter_mut()
                .for_each(|col| col.values.truncate(size));
            c.plan = Node::leaf(size);
            try_case(c, &mut best);
            size /= 2;
        }
        for side in [0, 1] {
            let mut c = best.case.clone();
            if let Some(child) = c.predicate.children().get(side) {
                c.predicate = Predicate::clone(child);
                try_case(c, &mut best);
            }
        }
        best
    }
}
