use std::sync::atomic::Ordering::Relaxed;

use scandal_next_core::{Config, SleepKey};
use scandal_next_core::seam::{Frontier, Kinds};
use scandal_next_core::stage::{Marks, Role, View};

use super::{Lease, Live, Read, Scan, State, lock};

pub struct Worker {
    id: usize,
    role: Option<Role>,
}

impl Worker {
    pub fn new(id: usize) -> Self { Self { id, role: None } }
}

pub enum Turned<'a, K: Kinds> {
    Did,
    Reads(Vec<Read<K>>),
    Idle(SleepKey<'a>),
    Done,
}

// Cold service comes from the host. Count a region continuously even if
// it waits through several waves before the host can accept its batch.
pub(super) struct Rates {
    service: u64,
    work: u64,
    batches: u64,
    reads: u64,
}

impl Rates {
    pub fn new(c: &Config) -> Self {
        Self { service: c.batch_ns.max(1), work: 0, batches: 0, reads: 0 }
    }

    pub fn sample(&mut self, start: u64, now: u64, closed: bool) {
        self.work += now.saturating_sub(start);
        self.batches += u64::from(closed);
        if self.work != 0 && self.batches != 0 { self.service = (self.work / self.batches).max(1); }
    }

    fn marks(&self, c: &Config, stock: usize, flight: u64) -> Marks {
        let gap = self.service.div_ceil(c.workers as u64);
        Marks::new(stock as u64, c.workers, gap, flight, c.move_ns)
    }
}

impl<K: Kinds, T> Live<K, T> {
    // Translate physical reads into time at the observed consumer
    // rate. The first wave provides the cold estimate of its width.
    fn read_marks(&self, c: &Config) -> Marks {
        let per = self.rates.reads.div_ceil(self.rates.batches.max(1)).max(1);
        let gap = self.rates.service.div_ceil(per).div_ceil(c.workers as u64).max(1);
        Marks::new(self.io.flying as u64, c.workers * per as usize, gap,
            c.link.mean_ns(c.workers), c.move_ns)
    }

    fn choose(&self, c: &Config, current: Option<Role>, io: bool) -> Option<Role> {
        let inflight = c.link.mean_ns(c.workers);
        let used = self.open.len() - self.fresh.len() +
            (self.closed.len() + self.output.len()).div_ceil(self.packet);
        let easy = self.rates.marks(c, used, inflight);
        let first = self.fresh.first_key_value().map(|(_, j)| j.region.rows.start);

        // Even arbitrarily slow flights cannot admit the entire tail.
        // An earlier splitter can reveal a fresh gap after later
        // claims have filled the window. Reserve progress for that gap.
        let must = self.output.is_empty() && first == Some(self.next) && c.ordered;
        let explore = first.is_some() && used < 2*c.workers;
        let mut view = View::default();
        if explore { view.explore = Some(easy); }
        if !self.ready.is_empty() {
            view.cpu = Some(self.rates.marks(c, self.closed.len()+self.output.len(), 0));
        }
        if io && self.io.pending() {
            view.io = Some(self.read_marks(c));
        }
        view.next(current).run.or_else(|| {
            if must { Some(Role::Explore) }
            else if !self.ready.is_empty() { Some(Role::Cpu) }
            else if io && self.io.pending() { Some(Role::Io) }
            else { None }
        })
    }
}

impl<K: Kinds, F: Frontier<K>> Scan<K, F> {
    pub(super) fn issue(&self, live: &mut Live<K, F::Facts>, now: u64, packet: &mut Vec<Read<K>>) {
        if !live.io.pending() { return; }
        let workers = self.gate.config.workers;
        let per = live.rates.reads.div_ceil(live.rates.batches.max(1)).max(1) as usize;
        let marks = live.read_marks(&self.gate.config);
        let gap = live.rates.service.div_ceil(workers as u64).div_ceil(per as u64).max(1);
        let cap = (marks.high_ns.div_ceil(gap) as usize).clamp(1, 2 * workers * per)
            .max(if live.io.flying == 0 { live.io.waiting() } else { 0 });
        let before = packet.len();
        let head = live.head();
        let stalled = live.parked.iter().any(|j| j.region.rows.start == head);
        live.io.issue(head, stalled, cap, now, &mut lock(&self.gate.bank), &self.origin, packet);
        live.rates.reads += (packet.len()-before) as u64;
    }

    pub fn turn(&self, worker: &mut Worker, now: &dyn Fn() -> u64) -> Turned<'_, K> {
        let start = now();
        let mut state = self.gate.enter();
        let State::Live(live) = &mut *state else { return Turned::Done };
        let mut io = true;
        let mut job = loop {
            let Some(role) = live.choose(&self.gate.config, worker.role, io) else {
                debug_assert!(live.open.len() > live.fresh.len() + live.parked.len() ||
                    !live.output.is_empty() || live.io.flying != 0 || live.io.pending(), "stranded claim");
                return Turned::Idle(self.gate.events.register(worker.id));
            };
            worker.role = Some(role);
            match role {
                Role::Io => {
                    let mut packet = Vec::new();
                    self.issue(live, start, &mut packet);
                    if !packet.is_empty() { return Turned::Reads(packet); }
                    io = false;
                }
                Role::Cpu => {
                    let own = live.ready.iter().rposition(|j| j.last == Some(worker.id));
                    break live.ready.swap_remove(own.unwrap_or(live.ready.len()-1));
                }
                Role::Explore => break live.fresh.pop_first().unwrap().1,
                Role::Landing => unreachable!(),
            }
        };
        if let Some(previous) = job.last.replace(worker.id) && previous != worker.id {
            self.gate.migrations.fetch_add(1, Relaxed);
        }
        let mut lease = Lease::new(self, job, start, live.packet);
        drop(state);
        lease.drive(now);
        if lease.calls != 0 { self.gate.recipes.fetch_add(lease.calls, Relaxed); }
        if self.ended() || lease.reads.is_empty() { Turned::Did }
        else {
            worker.role = Some(Role::Io);
            Turned::Reads(std::mem::take(&mut lease.reads))
        }
    }
}
