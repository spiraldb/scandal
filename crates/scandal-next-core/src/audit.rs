//! The check: every index and sum computed again from the jobs, their wants, the runs and the flights.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use crate::ids::{FlightId, JobId, RunId};
use crate::state::State;
use crate::table::{At, RunState, Source, Table};
use crate::work::Role;

fn same<T: PartialEq + core::fmt::Debug>(what: &str, kept: &T, computed: &T) -> Result<(), String> {
    if kept == computed { Ok(()) } else { Err(format!("{what}: kept {kept:?}, computed {computed:?}")) }
}

impl<J, V, E> State<J, V, E> {
    /// Compares every index with what the jobs, wants, runs and flights say.
    pub(crate) fn audit(&self) -> Result<(), String> {
        if self.end.is_some() {
            let table = &self.table;
            let empty = table.jobs().next().is_none() && table.runs().next().is_none() && self.sleepers.is_empty() && self.root.is_empty();
            let flights = table.flights().all(|(_, flight)| flight.runs.is_empty());
            return if empty && flights { self.indexes() } else { Err("an ended scan holds more than flights".into()) };
        }
        self.wants()?;
        self.flights()?;
        self.indexes()
    }

    /// Every want is tied to something that exists and belongs to it, and nothing exists untied.
    fn wants(&self) -> Result<(), String> {
        let mut users: BTreeMap<JobId, Vec<(JobId, u32)>> = BTreeMap::new();
        let mut tied = BTreeSet::new();
        for (id, entry) in self.table.jobs() {
            if matches!(entry.at, At::Made(_) | At::Finished(_)) && !entry.wants().is_empty() {
                return Err(format!("{id:?} is done and still has wants"));
            }
            for (place, bound) in entry.wants().iter().enumerate() {
                match bound.source {
                    Source::Run(run) => {
                        if self.run(run).is_none_or(|run| run.job != id) {
                            return Err(format!("{id:?} is tied to {run:?}, which is not its run"));
                        }
                        tied.insert(run);
                    }
                    Source::Maker(maker) => {
                        if !self.job(maker).is_some_and(|maker| matches!(maker.role, Role::Make(_))) {
                            return Err(format!("{id:?} is tied to {maker:?}, which is no maker"));
                        }
                        users.entry(maker).or_default().push((id, u32::try_from(place).unwrap_or(u32::MAX)));
                    }
                    Source::Nothing => return Err(format!("{id:?} has a want that is tied to nothing")),
                }
            }
        }
        for (id, entry) in self.table.jobs() {
            let (mut kept, mut computed) = (entry.users().to_vec(), users.remove(&id).unwrap_or_default());
            kept.sort();
            computed.sort();
            same(&format!("users of {id:?}"), &kept, &computed)?;
        }
        let runs: BTreeSet<RunId> = self.table.runs().map(|(id, _)| id).collect();
        same("runs that a want names", &runs, &tied)
    }

    /// Every run in the air is in its flight, and every run of a flight is in the air.
    fn flights(&self) -> Result<(), String> {
        let mut flying: BTreeSet<(FlightId, RunId)> = BTreeSet::new();
        for (id, run) in self.table.runs() {
            if let RunState::Flying(flight) = run.state {
                flying.insert((flight, id));
            }
        }
        let listed = self.table.flights().flat_map(|(id, flight)| flight.runs.iter().map(move |run| (id, *run)));
        let listed: Vec<(FlightId, RunId)> = listed.collect();
        same("runs in the air", &flying.into_iter().collect(), &listed.iter().copied().collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>())?;
        same("runs of flights, each once", &listed.len(), &listed.iter().collect::<BTreeSet<_>>().len())
    }

    /// The indexes.
    fn indexes(&self) -> Result<(), String> {
        let (mut order, mut makers) = (BTreeMap::new(), BTreeMap::new());
        let (mut work, mut interest, mut finished, mut kept) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let mut out = 0;
        for (id, entry) in self.table.jobs() {
            same(&format!("stand of {id:?}"), &entry.stand(), &self.table.stand(id))?;
            let key = (Table::position(entry), id);
            match entry.role {
                Role::Make(name) => {
                    if makers.insert(name, id).is_some() {
                        return Err(format!("two makers of {name:?}"));
                    }
                    if self.table.unused(id) {
                        kept.insert(id);
                    }
                }
                Role::Batch | Role::Explore => {
                    if order.insert(entry.rows.start, id).is_some() {
                        return Err(format!("two jobs at position {}", entry.rows.start));
                    }
                }
            }
            match (self.table.ready(id), entry.role) {
                (true, Role::Explore) => interest.insert(key),
                (true, _) => work.insert(key),
                (false, _) => false,
            };
            match entry.at {
                At::Out => out += 1,
                At::Finished(_) => drop(finished.insert(key)),
                _ => {}
            }
        }
        same("order", self.table.order(), &order)?;
        same("makers", self.table.makers(), &makers)?;
        same("work", self.table.work(), &work)?;
        same("interest", self.table.interest(), &interest)?;
        same("finished", self.table.finished(), &finished)?;
        same("kept makers", &self.table.kept().iter().copied().collect(), &kept)?;
        same("kept makers, each once", &self.table.kept().len(), &kept.len())?;
        same("jobs that are out", &self.table.out(), &out)?;
        let (mut dispatch, mut places) = (BTreeSet::new(), BTreeSet::new());
        for (id, run) in self.table.runs() {
            same(&format!("urgency of {id:?}"), &run.key(), &self.table.urgency(id))?;
            if let Some(key) = run.key() {
                dispatch.insert((key, id));
                places.insert((run.span.object, run.span.start, id));
            }
        }
        same("dispatch", self.table.dispatch(), &dispatch)?;
        same("places", self.table.places(), &places)?;
        let sleepers: BTreeSet<_> = self.sleepers.iter().collect();
        same("sleepers, each once", &self.sleepers.len(), &sleepers.len())?;
        match (self.remaining, self.config.limit) {
            (Some(remaining), Some(limit)) if remaining <= limit => Ok(()),
            (None, None) => Ok(()),
            _ => Err("rows left under the limit".into()),
        }
    }
}
