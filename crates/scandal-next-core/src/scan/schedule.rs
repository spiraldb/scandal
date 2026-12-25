//! A turn claims one packet. Bindings, landings and CPU rounds accumulate
//! their ready tokens and new requests before handing them to the rings.
use crate::Counted;
use std::mem;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use super::{Device, Request, Scan, Token};
use crate::stage::{Link, Marks, Role, View};
use crate::SleepKey;

pub struct Config {
    pub workers: usize,
    pub move_ns: u64,
    pub batch_ns: u64,
    pub link: Link,
}

impl Default for Config {
    fn default() -> Self { Self { workers: 1, move_ns: 0, batch_ns: 1_000_000, link: Link::default() } }
}

pub(crate) struct Policy {
    pub config: Config,
    pub flying: AtomicU64,
    pub arrivals: AtomicU64,
    pub elapsed: AtomicU64,
    pub failures: AtomicU64,
}

impl Policy {
    pub fn new(config: Config) -> Self {
        Self { config, flying: 0.into(), arrivals: 0.into(), elapsed: 0.into(), failures: 0.into() }
    }

    fn flight(&self) -> u64 {
        let n = self.arrivals.load(Relaxed);
        if n < self.config.workers as u64 { self.config.link.latency_ns } else { self.elapsed.load(Relaxed)/n }
    }
}

pub(crate) struct Packet<'a> {
    pub scan: &'a Scan,
    pub cpu: Vec<Token>,
    requests: Vec<Request>,
    local: Vec<Token>,
    room: usize,
    lane: usize,
}

impl Deref for Packet<'_> {
    type Target = Scan;
    fn deref(&self) -> &Scan { self.scan }
}

impl Packet<'_> {
    pub fn single(&self, token: Token) {
        self.scan.cpu.push(self.lane, vec![token]);
        if self.head().is_none() { self.scan.cpu.clear(); }
    }
    pub fn request(&mut self, reads: Vec<Request>) { self.requests.extend(reads); }
    pub fn replace<const N: usize>(&mut self, parent: &crate::block::Block, children: [Token; N]) {
        self.scan.replace(parent, children, &mut self.local, self.room);
    }
}

#[derive(Debug)]
pub enum Turned<'a> { Did, Idle(SleepKey<'a>), Done }

impl PartialEq for Turned<'_> {
    fn eq(&self, other: &Self) -> bool { mem::discriminant(self) == mem::discriminant(other) }
}

pub struct Worker {
    id: usize,
    current: Option<Role>,
    since: u64,
}

impl Worker {
    pub fn new(id: usize) -> Self { Self { id, current: None, since: 0 } }
    pub fn role(&self) -> Option<Role> { self.current }
}

impl Scan {
    pub fn trip_bytes(&self) -> u64 { self.policy.config.link.trip_bytes() }

    pub fn take_wakes(&self) -> u64 { self.sleep.take_wakes() }

    fn items(&self) -> usize {
        (1_000_000 / self.policy.config.batch_ns.max(1)).max(1) as usize
    }

    fn view(&self, exact: bool, retry: bool) -> Option<View> {
        let c = &self.policy.config;
        let w = c.workers;
        let sample = self.cpu.sample();
        let gap = sample.gap_ns(w);
        let marks = |n| Marks::new(n, w, gap, 0, c.move_ns);
        let cpu = if exact { self.cpu.len() as u64 } else { sample.stock() };
        let landed = if exact { self.landed.len() as u64 } else { self.landed.sample().stock() };
        let reads = if exact { self.io.len() as u64 } else { self.io.sample().stock() };
        let issue = Marks::new(self.policy.flying.load(Relaxed) + landed + cpu, w, gap, self.policy.flight(), c.move_ns);
        let window = issue.high_ns.div_ceil(gap).max(if self.items() > 1 { 16*w as u64 } else { w as u64 });
        let out = self.output.lock().counted().unwrap();
        let head = out.live.keys().next()?;
        // D35. Until required edges have settled, later work cannot commit
        // an error or issue speculative reads. Failure produces no CPU stock.
        if self.policy.failures.load(Relaxed) > 0 {
            return Some(View { landing: (landed > 0).then(|| marks(0)), ..View::default() });
        }
        let ahead = out.live.len() - out.frontier.len() + out.finished.len();
        let open = out.frontier.keys().next().is_some_and(|at| at == head || ahead.div_ceil(self.items()) < window as usize);
        let ready = out.ready.len().div_ceil(self.items()) as u64;
        Some(View {
            explore: open.then(|| marks(reads)),
            io: (reads > 0 || retry).then_some(issue),
            landing: (landed > 0).then(|| marks(cpu)),
            cpu: (cpu > 0).then(|| marks(ready)),
            deliverable: ready > 0,
        })
    }

    pub(super) fn signal(&self) {
        if self.sleep.has_workers() && self.view(false, false).is_some_and(|v| v.next(None).wake_worker) {
            self.sleep.signal();
        }
    }

    fn explore(&self, packet: &mut Packet<'_>) -> bool {
        let Ok(mut out) = self.output.try_lock().counted() else { return false };
        packet.room = self.items();
        while packet.local.len() < packet.room {
            let Some((_, token)) = out.frontier.pop_first() else { break };
            packet.local.push(token);
        }
        drop(out);
        if packet.local.is_empty() { return false; }
        packet.local.reverse();
        while let Some(token) = packet.local.pop() {
            packet.room -= 1;
            if self.wanted(&token.block) { token.start(packet); }
        }
        true
    }

    pub(super) fn drive(&self, worker: &mut Worker, now: u64, dev: &mut dyn Device, debt: bool) -> Turned<'_> {
        let lane = worker.id % self.policy.config.workers;
        let elapsed = now.saturating_sub(worker.since);
        match worker.current {
            Some(Role::Cpu) => self.cpu.finish(lane, elapsed),
            Some(Role::Io) => self.io.finish(lane, elapsed),
            Some(Role::Landing) => self.landed.finish(lane, elapsed),
            _ => (),
        }
        let mut key = None;
        let mut tried = false;
        loop {
            let retry = key.is_some() && (!tried || self.sleep.granted())
                && (self.refused() > 0 || !self.blocked.lock().counted().unwrap().is_empty());
            let Some(view) = self.view(key.is_some(), retry) else { return Turned::Done };
            let Some(role) = view.next(worker.current).run else {
                worker.current = None;
                if let Some(key) = key { return Turned::Idle(key); }
                key = Some(self.sleep.register(worker.id));
                continue;
            };
            let mut packet = Packet { scan: self, cpu: vec![], requests: vec![], local: vec![], room: 0, lane };
            let did = match role {
                Role::Explore => self.explore(&mut packet),
                Role::Landing => {
                    let Some(items) = self.landed.pop(lane) else { continue };
                    self.signal();
                    for item in items { packet.settle(item); }
                    true
                }
                Role::Cpu => {
                    let Some(items) = self.cpu.pop(lane) else { continue };
                    self.signal();
                    for token in items {
                        if self.wanted(&token.block) { token.run(&mut packet, debt); }
                    }
                    true
                }
                Role::Io => {
                    let requests = self.io.pop(lane);
                    if requests.is_none() && !retry { continue; }
                    self.signal();
                    tried = true;
                    let Some(table) = self.output.lock().counted().unwrap().reads.clone() else { return Turned::Done };
                    let mut progress = packet.issue(&table, requests.unwrap_or_default(), lane, now, dev, debt);
                    let blocked = mem::take(&mut *self.blocked.lock().counted().unwrap());
                    if !blocked.is_empty() { Self::evict(&table); }
                    for token in blocked {
                        if let Some(t) = token.publish(&mut packet, debt) {
                            self.blocked.lock().counted().unwrap().push(t);
                        } else { progress = true; }
                    }
                    progress
                }
            };
            if !did { worker.current = None; continue; }
            drop(key);
            worker.current = Some(role);
            worker.since = now;
            if !packet.requests.is_empty() { self.io.push(lane, packet.requests); }
            if !packet.cpu.is_empty() {
                self.cpu.push(lane, packet.cpu);
                if self.head().is_none() { self.cpu.clear(); }
            }
            self.signal();
            return Turned::Did;
        }
    }
}
