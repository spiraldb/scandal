//! SCENARIO_SEED=N replays one pair. SCENARIO_CASES=M runs M consecutive seeds.
use std::env;
use std::panic::catch_unwind;

use super::*;

pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn pick(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 32) as usize % n
    }
}

#[derive(Clone, Copy, Debug)]
enum Source {
    Page,
    Dictionary,
    More,
    Room,
    Recheck,
    BadRead,
    BadDecode,
    BadEvidence,
}

#[derive(Clone, Copy, Debug)]
struct Piece {
    id: u32,
    rows: u64,
    source: Source,
}

impl Piece {
    fn at(self) -> u64 {
        u64::from(self.id) * 4
    }

    fn script(self) -> Job {
        let mut job = Job::batch(self.id, self.at()..self.at() + 4);
        job = match self.source {
            Source::Page | Source::BadRead => job.wants([need(self.id)]),
            Source::Dictionary => job.wants([Want::must(value(1))]),
            Source::More => job.wants([need(self.id)])
                .then(more([need(self.id), need(100 + self.id)])),
            Source::Room => job.room(self.id as usize % 5 + 1),
            Source::BadDecode => return job.then(Act::Fail(vec![], self.id)),
            Source::BadEvidence => job.wants([news(self.id)]),
            // A segment that rejects every row. New bounds prove that without a read.
            Source::Recheck => return job.rechecks()
                .then(Act::Bounds {
                    at_least: 1, then: vec![Act::Nothing], older: vec![more([need(self.id)])],
                })
                .then(Act::Bounds {
                    at_least: 1, then: vec![Act::Nothing],
                    older: vec![Act::On {
                        place: 0, ok: vec![Act::Nothing], failed: vec![Act::Fail(vec![], 501)],
                        missing: vec![Act::Fail(vec![], 502)],
                    }],
                }),
        };
        job.then(if self.rows == 0 { Act::Nothing } else { Act::Rows(self.rows) })
    }
}

#[derive(Clone, Debug)]
struct Plan {
    pieces: Vec<Piece>,
    limit: Option<u64>,
    workers: usize,
    reads: usize,
    tighten: u32,
}

impl Plan {
    fn generate(r: &mut Rng) -> Self {
        let limit = (r.pick(2) == 0).then(|| r.pick(9) as u64);
        let mut pieces = Vec::new();
        for id in 1..=1 + r.pick(5) as u32 {
            let source = match r.pick(10) {
                0 | 1 => Source::Dictionary,
                2 => Source::More,
                3 => Source::Room,
                4 if limit.is_none() => Source::Recheck,
                5 => Source::BadRead,
                6 => Source::BadDecode,
                7 => Source::BadEvidence,
                _ => Source::Page,
            };
            pieces.push(Piece { id, rows: r.pick(5) as u64, source });
        }
        Self {
            pieces, limit, workers: 1 + r.pick(2), reads: 1 + r.pick(3),
            tighten: if limit.is_none() { 1 + r.pick(2) as u32 } else { 0 },
        }
    }

    // No knowledge of jobs, scheduling, I/O, wants, or credit. Interpret in row order.
    fn serial(&self) -> (Vec<Delivered>, Ended) {
        let mut left = self.limit.unwrap_or(u64::MAX);
        let mut rows = vec![];
        for &p in &self.pieces {
            if left == 0 {
                break;
            }
            match p.source {
                Source::BadRead | Source::BadDecode => return (rows, Err(Stop::Failed(p.id))),
                Source::Recheck => continue,
                _ => {}
            }
            let n = left.min(p.rows);
            if n > 0 {
                rows.push(Delivered { tag: p.id, at: p.at(), rows: n, sequence: rows.len() as u64 });
                left -= n;
            }
        }
        (rows, Ok(()))
    }

    fn world(&self, bytes: usize, slots: usize) -> World {
        let mut cut: Vec<_> = self.pieces.iter().map(|p| p.script()).collect();
        if self.pieces.iter().any(|p| matches!(p.source, Source::Dictionary)) {
            cut.push(Job::make(50, 1).wants([need(50)])
                .then(more([need(50), need(51)])).then(Act::Made(1)));
        }
        let root = Job::explore(0, 0..24).then(Act::Explored(cut));
        let config = Config { limit: self.limit, packet: 1, ..Config::default() };
        let mut w = World::new(config, bytes, slots, self.workers, vec![root]);
        for p in &self.pieces {
            if matches!(p.source, Source::BadRead | Source::BadEvidence) {
                w.fail(span(p.id), p.id);
            }
        }
        w.tightenings = self.tighten;
        w.reads = self.reads;
        w.debts = true;
        w
    }

    // With no limit, time decides between errors. Observe the input event before applying
    // it, independently of the owner's idea of which users need it. Both sources are Must.
    fn failure(&self, w: &World, event: Event) -> Option<u32> {
        let failed = |id, read| self.pieces.iter().find_map(|p| {
            let bad = matches!((read, p.source), (true, Source::BadRead) | (false, Source::BadDecode));
            (p.id == id && bad).then_some(id)
        });
        match event {
            Event::Arrive(i) => failed(w.air[i].span.object, true),
            Event::Work(i) => {
                let Doing::Holding(tasks) = &w.workers[i].0 else { unreachable!() };
                tasks.iter().find_map(|task| failed(task.job.tag, false))
            }
            _ => None,
        }
    }

    fn compare(&self, w: &World, first: Option<u32>) {
        w.settled();
        let (expected, end) = self.serial();
        if self.limit.is_none() && end.is_err() {
            assert_eq!(w.ended(), Err(Stop::Failed(first.expect("no required failure observed"))));
            // Immediate failure may preempt even earlier rows. Already delivered rows form a prefix.
            assert!(expected.starts_with(&w.delivered), "{}", w.story());
        } else {
            assert_eq!(w.ended(), end, "{}", w.story());
            assert_eq!(w.delivered, expected, "{}", w.story());
        }
        for (span, version) in w.issued.iter().zip(&w.at_issue) {
            if self.pieces.iter().any(|p| p.id == span.object && matches!(p.source, Source::Recheck)) {
                assert_eq!(*version, 0, "issued after tightening");
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Case {
    plans: [Plan; 2],
    bytes: usize,
    slots: usize,
    schedule: u64,
}

impl Case {
    fn generate(seed: u64) -> Self {
        let mut r = Rng(seed);
        Self {
            plans: [Plan::generate(&mut r), Plan::generate(&mut r)],
            bytes: [1, 7, 8, 12, 16, 24, 48][r.pick(7)],
            slots: 1 + r.pick(3),
            schedule: r.0,
        }
    }

    fn run(&self) {
        let mut rng = Rng(self.schedule);
        let [a, b] = &self.plans;
        let mut pair = Pair::new(a.world(self.bytes, self.slots), b.world(self.bytes, self.slots));
        let mut first = [None; 2];
        for _ in 0..512 {
            let mut choices = vec![];
            // A refused step may wake another worker. Give debt a turn even then.
            for (i, w) in pair.scans.iter().enumerate() {
                for event in w.events() {
                    choices.push((i, event));
                    if let Event::Step(worker) = event {
                        choices.push((i, Event::Head(worker)));
                    }
                }
            }
            if choices.is_empty() {
                for (i, plan) in self.plans.iter().enumerate() {
                    plan.compare(pair.check_end(i), first[i]);
                }
                return;
            }
            let (i, e) = choices[rng.pick(choices.len())];
            first[i] = first[i].or_else(|| self.plans[i].failure(&pair.scans[i], e));
            let before = pair.bank().drawn();
            pair.apply(i, e);
            if !matches!(e, Event::Head(_)) {
                assert!(pair.bank().drawn() <= before.max(self.bytes), "unapproved debt");
            }
        }
        panic!("no progress after 512 events: {:?} {:?}", pair.scans[0].trace, pair.scans[1].trace);
    }

    fn failure(&self) -> Option<String> {
        // Reset the driver's drop guard if the previous replay unwound in a transition.
        locked(|| ());
        let payload = catch_unwind(|| self.run()).err()?;
        let msg = payload.downcast_ref::<String>().map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied()).unwrap_or("panic");
        Some(msg.lines().next().unwrap_or_default().to_owned())
    }

    fn shrink(&mut self, message: &str) {
        loop {
            let mut smaller = false;
            for i in 0..2 {
                for j in (0..self.plans[i].pieces.len()).rev() {
                    let removed = self.plans[i].pieces.remove(j);
                    if self.failure().as_deref() == Some(message) {
                        smaller = true;
                    } else {
                        self.plans[i].pieces.insert(j, removed);
                    }
                }
            }
            if !smaller {
                break;
            }
        }
    }
}

// 14, 32, 40–45, 52, 64, 90–91, 100–101, 108, 251, 259 — differential two-scan schedules.
#[test]
fn generated_pairs() {
    let seed = env::var("SCENARIO_SEED").ok().map(|s| s.parse::<u64>().unwrap());
    let count = env::var("SCENARIO_CASES").map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(if seed.is_some() { 1 } else { 512 });
    let mut failures = 0;
    for i in 0..count {
        let seed = seed.unwrap_or(0).wrapping_add(i);
        eprintln!("SCENARIO_SEED={seed}");
        let mut case = Case::generate(seed);
        if let Some(message) = case.failure() {
            failures += 1;
            eprintln!("FAILED_SEED={seed} {message}");
            if failures == 1 {
                case.shrink(&message);
                eprintln!("shrunk {case:#?}");
            }
        }
    }
    assert_eq!(failures, 0);
}
