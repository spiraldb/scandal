//! The rule of choice in virtual time: one thread, no clock, and the arithmetic a worker would do.
//!
//! `choice` prints one line per scan: the rule against the best fixed roles for the same scan.
//! A packet is one millisecond of a worker's time. An explorer finds one packet of surviving
//! decode work at a time, its read is submitted when the device and memory take it, a landed read
//! is ready, a worker decodes it, and the host takes the output. See docs/next/queues.md.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, VecDeque};

const TAU: u64 = 1_000_000;
const TURN: f64 = 0.618_033_988_749_895;

/// Variants under comparison: the horizon over which a queue's error is made good, and the lead.
#[derive(Clone, Copy, PartialEq)]
struct Knobs {
    packet_horizon: bool,
    median: bool,
    landed_only: bool,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    workers: usize,
    latency: u64,
    packets: u64,
    explore: u64,
    slots: usize,
    host: u64,
    ordered: bool,
    straggler: Option<(u64, u64)>,
    memory: usize,
}

#[derive(Clone, Copy, PartialEq)]
enum Policy {
    Rule(Knobs),
    Fixed(usize, usize),
    Eager(usize),
}

#[derive(Clone, Copy, PartialEq)]
enum Doing {
    Idle,
    Explore(u64),
    Work(u64),
}

#[derive(Default, Clone, Copy)]
struct Out {
    time: u64,
    hang: bool,
    starved: u64,
    idle: u64,
    switches: u64,
    start: usize,
    peak: [usize; 5],
    ahead: usize,
}

struct Sim {
    case: Case,
    policy: Policy,
    now: u64,
    tie: u64,
    events: BinaryHeap<Reverse<(u64, u64, u8, u64)>>,
    unexplored: u64,
    next: u64,
    exploring: usize,
    pending: BTreeSet<u64>,
    flying: usize,
    ready: BTreeSet<u64>,
    working: usize,
    done: BTreeSet<u64>,
    head: u64,
    delivered: u64,
    host_busy: bool,
    held: usize,
    doing: Vec<Doing>,
    role: Vec<u8>,
    budget: Vec<u64>,
    turns: Vec<u64>,
    // What the rule measures.
    latencies: VecDeque<u64>,
    landings: VecDeque<u64>,
    explore_cost: Option<f64>,
    host_time: Option<u64>,
    out: Out,
}

fn mix(seq: u64) -> u64 {
    let mut z = seq.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl Sim {
    fn new(case: Case, policy: Policy) -> Self {
        Sim {
            case,
            policy,
            now: 0,
            tie: 0,
            events: BinaryHeap::new(),
            unexplored: case.packets,
            next: 0,
            exploring: 0,
            pending: BTreeSet::new(),
            flying: 0,
            ready: BTreeSet::new(),
            working: 0,
            done: BTreeSet::new(),
            head: 0,
            delivered: 0,
            host_busy: false,
            held: 0,
            doing: vec![Doing::Idle; case.workers],
            role: vec![0; case.workers],
            budget: vec![0; case.workers],
            turns: vec![0; case.workers],
            latencies: VecDeque::new(),
            landings: VecDeque::new(),
            explore_cost: None,
            host_time: None,
            out: Out::default(),
        }
    }

    fn at(&mut self, after: u64, kind: u8, arg: u64) {
        self.tie += 1;
        self.events.push(Reverse((self.now + after, self.tie, kind, arg)));
    }

    /// A read takes half to one and a half times the device's latency, and one may straggle.
    fn latency(&self, seq: u64) -> u64 {
        match self.case.straggler {
            Some((slow, ns)) if slow == seq => ns,
            _ if self.case.latency == 0 => 0,
            _ => self.case.latency / 2 + mix(seq) % self.case.latency,
        }
    }

    fn admits(&self, seq: u64) -> bool {
        self.held < self.case.memory || (self.case.ordered && seq == self.head)
    }

    /// Output the host could take now.
    fn deliverable(&self) -> usize {
        if !self.case.ordered {
            return self.done.len();
        }
        let mut at = self.head;
        self.done.iter().take_while(|&&seq| (seq == at).then(|| at += 1).is_some()).count()
    }

    /// The lead time of a read in packet times: the longest of the last eight to land.
    fn lead(&self, knobs: Knobs) -> Option<f64> {
        let mut sorted: Vec<u64> = self.latencies.iter().copied().collect();
        sorted.sort_unstable();
        let at = if knobs.median { sorted.len() / 2 } else { sorted.len().saturating_sub(1) };
        let longest = *sorted.get(at)? as f64;
        // What the landed miss while slower reads are still in the air: those in the air times
        // the time between landings.
        let since = self.landings.front().map_or(0, |&first| self.now - first) as f64;
        let air = if knobs.landed_only { 0.0 } else { self.flying as f64 * since / self.landings.len() as f64 };
        Some(longest.max(air) / TAU as f64)
    }

    /// How many workers each queue wants for now: (explorers, decoders).
    ///
    /// A queue wants its drain supplied: faster while it would last less than its lead time and
    /// one packet time, slower while it would last longer. The drain is the least capacity
    /// downstream: the workers over the time a packet costs them, the host over its time for a
    /// packet, the device's slots over its latency once it is full. Before a read has landed the
    /// lead is unknown and the queue wants its drain and no more.
    fn wanted(&self, knobs: Knobs) -> (f64, f64) {
        let cost = self.explore_cost.unwrap_or(0.0);
        let host = match self.host_time {
            Some(ns) if ns > 0 => TAU as f64 / ns as f64,
            _ => f64::INFINITY,
        };
        let mut drain = (self.case.workers as f64 / (1.0 + cost)).min(host);
        let full = self.flying >= self.case.slots || !self.pending.is_empty();
        let flying = self.flying as f64;
        let stock = (self.exploring + self.pending.len() + self.flying + self.ready.len()) as f64;
        let supply = match (self.lead(knobs), full) {
            (None, false) => 2.0 * drain,
            (None, true) => 1.0 - (stock - flying),
            (Some(lead), _) => {
                if full && lead > 0.0 {
                    drain = drain.min(flying / lead);
                }
                if knobs.packet_horizon {
                    drain + drain * (lead + 1.0) - stock
                } else {
                    2.0 * drain - stock / (lead + 1.0)
                }
            }
        };
        let explorers = match self.explore_cost {
            None if supply > 0.0 => f64::INFINITY,
            _ => cost * supply,
        };
        let decoders = 2.0 * host - (self.deliverable() + self.working) as f64;
        (explorers, decoders)
    }

    fn decide(&mut self, worker: usize) {
        let workers = self.case.workers;
        let room = self.exploring + self.pending.len() + self.held < self.case.memory;
        let (explore, work) = match self.policy {
            Policy::Rule(knobs) => {
                // The worker a queue wants for part of its time takes turns; an idle one does not wait.
                let (explorers, decoders) = self.wanted(knobs);
                let share = explorers - (workers - 1 - worker) as f64;
                self.turns[worker] += 1;
                let turn = (self.turns[worker] as f64 * TURN).fract();
                let work = decoders > worker as f64 && !self.ready.is_empty();
                (if work && !knobs.packet_horizon { share > turn } else { share > 0.0 }, work)
            }
            Policy::Fixed(explorers, ahead) => {
                let stock = self.exploring + self.pending.len() + self.flying + self.ready.len();
                (worker < explorers && room && stock < ahead, worker >= explorers)
            }
            Policy::Eager(ahead) => {
                let stock = self.exploring + self.pending.len() + self.flying + self.ready.len();
                (room && stock < ahead, true)
            }
        };
        let role = if explore && self.unexplored > 0 {
            if self.role[worker] != 1 || self.budget[worker] < self.case.explore {
                self.budget[worker] = TAU.max(self.case.explore);
            }
            self.explore(worker);
            1
        } else if let Some(seq) = self.ready.first().copied().filter(|_| work) {
            self.ready.remove(&seq);
            self.working += 1;
            self.doing[worker] = Doing::Work(seq);
            self.at(TAU, 0, worker as u64);
            2
        } else {
            return;
        };
        if self.role[worker] != 0 && self.role[worker] != role {
            self.out.switches += 1;
        }
        self.role[worker] = role;
    }

    fn explore(&mut self, worker: usize) {
        let seq = self.next;
        self.next += 1;
        self.unexplored -= 1;
        self.exploring += 1;
        self.budget[worker] = self.budget[worker].saturating_sub(self.case.explore);
        self.doing[worker] = Doing::Explore(seq);
        self.at(self.case.explore, 0, worker as u64);
    }

    fn finish(&mut self, worker: usize) {
        match self.doing[worker] {
            Doing::Explore(seq) => {
                self.exploring -= 1;
                let cost = self.case.explore as f64 / TAU as f64;
                self.explore_cost = Some(self.explore_cost.map_or(cost, |old| old + (cost - old) / 8.0));
                self.pending.insert(seq);
                self.submit();
            }
            Doing::Work(seq) => {
                self.working -= 1;
                self.done.insert(seq);
                self.host();
            }
            Doing::Idle => {}
        }
        let explored = matches!(self.doing[worker], Doing::Explore(_));
        self.doing[worker] = Doing::Idle;
        // An explorer's turn is a packet of its time, unless its queue wants none of it any more.
        if let (true, Policy::Rule(knobs)) = (explored, self.policy) {
            let share = self.wanted(knobs).0 - (self.case.workers - 1 - worker) as f64;
            if self.budget[worker] >= self.case.explore && share > 0.0 && self.unexplored > 0 {
                self.turns[worker] -= 1;
                self.explore(worker);
            }
        }
    }

    /// The device takes the lowest pending read while it has a slot and the bank admits it.
    fn submit(&mut self) {
        while self.flying < self.case.slots {
            let Some(seq) = self.pending.first().copied().filter(|&seq| self.admits(seq)) else { break };
            self.pending.remove(&seq);
            self.held += 1;
            self.flying += 1;
            match self.latency(seq) {
                0 => self.land(seq),
                ns => self.at(ns, 1, seq),
            }
        }
    }

    fn land(&mut self, seq: u64) {
        self.flying -= 1;
        self.ready.insert(seq);
        self.latencies.push_back(self.latency(seq));
        if self.landings.is_empty() {
            self.landings.push_back(self.now - self.latency(seq));
        }
        self.landings.push_back(self.now);
        if self.latencies.len() > 8 {
            self.latencies.pop_front();
            self.landings.pop_front();
        }
    }

    fn host(&mut self) {
        while !self.host_busy {
            let Some(seq) = self.done.first().copied().filter(|&seq| !self.case.ordered || seq == self.head) else { break };
            self.done.remove(&seq);
            self.head += 1;
            self.delivered += 1;
            self.held -= 1;
            self.host_time = Some(self.case.host);
            if self.case.host > 0 {
                self.host_busy = true;
                self.at(self.case.host, 2, 0);
            }
        }
        self.submit();
    }

    fn account(&mut self, until: u64) {
        let span = until - self.now;
        let admitted = self.pending.first().is_some_and(|&seq| self.admits(seq));
        if self.flying < self.case.slots && admitted {
            self.out.starved += span;
        }
        self.out.idle += span * self.doing.iter().filter(|&&doing| doing == Doing::Idle).count() as u64;
        let withheld = self.done.len() - self.deliverable();
        let stocks = [self.pending.len(), self.flying, self.ready.len(), self.deliverable(), withheld];
        self.out.ahead = self.out.ahead.max(self.exploring + stocks[0] + stocks[1] + stocks[2]);
        if 2 * self.delivered < self.case.packets {
            self.out.start = self.out.start.max(stocks[0] + stocks[1] + stocks[2]);
            return;
        }
        for (peak, stock) in self.out.peak.iter_mut().zip(stocks) {
            *peak = (*peak).max(stock);
        }
    }

    fn wake(&mut self) {
        for worker in 0..self.case.workers {
            if self.doing[worker] == Doing::Idle {
                self.decide(worker);
            }
        }
    }

    fn run(mut self) -> Out {
        self.wake();
        while let Some(Reverse((time, _, kind, arg))) = self.events.pop() {
            self.account(time);
            self.now = time;
            match kind {
                0 => self.finish(arg as usize),
                1 => {
                    self.land(arg);
                    self.submit();
                }
                _ => {
                    self.host_busy = false;
                    self.host();
                }
            }
            self.wake();
            if self.delivered == self.case.packets {
                break;
            }
        }
        self.out.time = self.now;
        self.out.hang = self.delivered < self.case.packets;
        self.out
    }
}

/// The best fixed split of the workers into explorers and decoders; one worker alone takes turns.
fn fixed(case: Case, ahead: usize) -> (Out, usize) {
    if case.workers == 1 {
        return (Sim::new(case, Policy::Eager(ahead)).run(), 0);
    }
    let share = case.explore as f64 / (case.explore + TAU) as f64 * case.workers as f64;
    let near = share.round() as usize;
    let mut tries = vec![1, 2, 3, 4, 5, 6, 8, 10, 12, 16, 20, 24, 32, 40, 48, 56, near.max(2) - 1, near, near + 1];
    tries.retain(|&explorers| explorers >= 1 && explorers < case.workers);
    tries.sort_unstable();
    tries.dedup();
    let mut best = (Out { time: u64::MAX, ..Out::default() }, 0);
    for explorers in tries {
        let out = Sim::new(case, Policy::Fixed(explorers, ahead)).run();
        if !out.hang && out.time < best.0.time {
            best = (out, explorers);
        }
    }
    best
}

fn cases() -> Vec<Case> {
    let mut all = Vec::new();
    for latency in [0, 100_000, 30_000_000] {
        for workers in [1usize, 8, 32, 64] {
            let wide = workers as u64;
            let memory = 4 * (workers * (latency / TAU) as usize + 2 * workers) + 64;
            let base = Case {
                name: "plain",
                workers,
                latency,
                packets: 1000 * wide,
                explore: 50_000,
                slots: 4096,
                host: 0,
                ordered: false,
                straggler: None,
                memory,
            };
            all.push(base);
            all.push(Case { name: "short", packets: 50 * wide, ..base });
            all.push(Case { name: "filter", explore: TAU, packets: 500 * wide, ..base });
            all.push(Case { name: "slow host", host: 2 * (TAU + base.explore) / wide, packets: 500 * wide, ..base });
            all.push(Case { name: "ordered", ordered: true, ..base });
            if latency > 0 {
                let slow = (20 * latency).max(100 * TAU);
                all.push(Case { name: "straggler", ordered: true, straggler: Some((250 * wide, slow)), ..base });
                all.push(Case { name: "16 slots", slots: 16, ..base });
            }
        }
    }
    all
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let knobs = Knobs {
        packet_horizon: args.iter().any(|arg| arg == "packet"),
        median: args.iter().any(|arg| arg == "median"),
        landed_only: args.iter().any(|arg| arg == "landed"),
    };
    println!(
        "{:<10} {:>2} {:>4} | {:>8} {:>8} {:>2} {:>6} {:>6} {:>6} | {:>5} {:>5} | {:>5} {:>22} | {:>6} | verdict",
        "case", "W", "R ms", "rule ms", "fixed ms", "k", "ratio", "same", "bound", "starv", "idle%", "start",
        "pend/fly/ready/out/held", "sw/pkt"
    );
    let (mut failed, mut worst) = (0, 0.0f64);
    for case in cases() {
        let rule = Sim::new(case, Policy::Rule(knobs)).run();
        let (best, explorers) = fixed(case, usize::MAX);
        // Fixed roles that read no further ahead than the rule did.
        let (same, _) = fixed(case, rule.ahead.max(2));
        let ms = |ns: u64| ns as f64 / TAU as f64;
        let wide = case.workers as u64;
        let floor = (case.packets * (TAU + case.explore) / wide)
            .max(case.packets * case.host)
            .max(case.packets * case.latency / case.slots as u64)
            + case.latency / 2
            + TAU;
        let ratio = rule.time as f64 / best.time as f64;
        let pass = !rule.hang && ratio <= 1.02 && rule.starved == 0;
        failed += usize::from(!pass);
        worst = worst.max(ratio);
        let [pending, flying, ready, output, withheld] = rule.peak;
        println!(
            "{:<10} {:>2} {:>4.1} | {:>8.1} {:>8.1} {:>2} {:>6.3} {:>6.3} {:>6.3} | {:>5.2} {:>5.1} | {:>5} {:>22} | {:>6.3} | {}",
            case.name,
            case.workers,
            ms(case.latency),
            ms(rule.time),
            ms(best.time),
            explorers,
            ratio,
            rule.time as f64 / same.time as f64,
            rule.time as f64 / floor as f64,
            ms(rule.starved),
            100.0 * rule.idle as f64 / (rule.time.max(1) * wide) as f64,
            rule.start,
            format!("{pending}/{flying}/{ready}/{output}/{withheld}"),
            rule.switches as f64 / case.packets as f64,
            if rule.hang { "HANG" } else if pass { "pass" } else { "FAIL" },
        );
    }
    println!("{failed} failed, worst ratio {worst:.3}");
}
