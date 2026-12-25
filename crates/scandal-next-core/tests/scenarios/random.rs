//! SCENARIO_SEED=N replays one pair. SCENARIO_CASES=M runs M consecutive seeds.
use std::env;
use std::panic::catch_unwind;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use scandal_next_core::Plan as Tree;

#[derive(Debug, PartialEq)]
struct Delivered { tag: u32, at: u64, rows: u64, sequence: u64 }
#[derive(Debug, PartialEq)]
enum Stop { Failed(u32) }
type Ended = Result<(), Stop>;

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

    fn plan(self, dictionary: &Cell, first: Arc<AtomicU32>) -> Tree {
        let id = self.id;
        let deps = match self.source {
            Source::Dictionary => vec![Required(dictionary.clone())],
            Source::Room | Source::BadDecode => vec![],
            Source::BadEvidence => vec![Optional(read(id))],
            _ => vec![Bytes(span(id))],
        };
        let cell = Cell::new(deps, move |input| {
            match self.source {
                Source::BadDecode => {
                    let _ = first.compare_exchange(0, id, SeqCst, SeqCst);
                    return Err(id);
                }
                Source::BadEvidence => assert!(input.values[0].is_none()),
                Source::Dictionary => assert_eq!(input.values[0].unwrap().downcast_ref::<u64>(), Some(&50)),
                Source::More if input.bytes.len() == 1 => return Ok(Step::More(vec![span(100 + id)])),
                Source::More => assert_eq!(input.bytes.len(), 2),
                Source::Room => return Ok(Step::Ready(Arc::new(u64::from(id)), id as usize % 5 + 1)),
                _ => {}
            }
            ready(id.into())
        });
        let count = if matches!(self.source, Source::Recheck) { 0 } else { self.rows };
        let selection = Selection::new((count > 0).then_some(self.at()..self.at() + count));
        Tree::batch(self.at()+4, cell.under(selection))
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

    fn world(&self, bank: Budget, first: Arc<AtomicU32>) -> World {
        let dict = Cell::new([Bytes(span(50))], |input| {
            if input.bytes.len() == 1 { Ok(Step::More(vec![span(51)])) } else { ready(50) }
        });
        let mut plan = Tree::batch(4, empty(value(0, 0)));
        for piece in &self.pieces {
            plan = Tree::pair(plan, piece.plan(&dict, first.clone()));
        }
        if self.pieces.iter().any(|p| matches!(p.source, Source::Dictionary)) {
            plan = plan.holding(dict);
        }
        World::configured(plan, bank, self.limit, self.workers)
    }

    fn compare(&self, w: &World, first: Option<u32>) {
        let actual: Vec<_> = w.rows.iter().enumerate().map(|(i, &(at, rows))| Delivered {
            tag: w.values[i] as u32, at, rows, sequence: i as u64,
        }).collect();
        let ended = w.error.map_or(Ok(()), |e| Err(Stop::Failed(e)));
        let (expected, end) = self.serial();
        if self.limit.is_none() && end.is_err() {
            assert_eq!(ended, Err(Stop::Failed(first.expect("no required failure observed"))));
            // Immediate failure may preempt even earlier rows. Already delivered rows form a prefix.
            assert!(expected.starts_with(&actual), "{actual:?}");
        } else {
            assert_eq!(ended, end);
            assert_eq!(actual, expected);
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
        let bank = budget(self.bytes, self.slots);
        let first = [Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0))];
        let mut worlds = [0, 1].map(|i| self.plans[i].world(bank.clone(), first[i].clone()));
        let mut tightened = [0; 2];
        for _ in 0..512 {
            if worlds.iter().all(|w| w.done && w.disk.air.is_empty()) {
                for (i, w) in worlds.iter().enumerate() {
                    let id = first[i].load(SeqCst);
                    self.plans[i].compare(w, (id != 0).then_some(id));
                }
                let b = bank.lock().unwrap();
                assert_eq!((b.drawn(), b.taken()), (0,0));
                return;
            }
            let mut i = rng.pick(2);
            if worlds[i].done && worlds[i].disk.air.is_empty() { i = 1-i; }
            let w = &mut worlds[i];
            let plan = &self.plans[i];
            let worker = rng.pick(plan.workers);
            let before = bank.lock().unwrap().drawn();
            let issued = w.disk.issued.len();
            let event = rng.pick(5);
            let debt = event == 1;
            if event == 0 && tightened[i] < plan.tighten {
                w.scan.tighten(Selection::new(plan.pieces.iter()
                    .filter(|p| !matches!(p.source, Source::Recheck)).map(|p| p.at()..p.at()+4)));
                tightened[i] += 1;
            } else if !w.disk.air.is_empty() && (event > 2 || w.disk.air.len() >= plan.reads) {
                let at = rng.pick(w.disk.air.len());
                let id = w.disk.air[at].span().object;
                let error = plan.pieces.iter().find(|p| p.id == id).and_then(|p| match p.source {
                    Source::BadRead => {
                        let _ = first[i].compare_exchange(0, id, SeqCst, SeqCst);
                        Some(id)
                    }
                    Source::BadEvidence => Some(id),
                    _ => None,
                });
                w.complete(at, error);
                w.turn(worker, false);
            } else {
                w.turn(worker, debt);
            }
            if tightened[i] != 0 {
                for read in &w.disk.issued[issued..] {
                    assert!(!plan.pieces.iter().any(|p| p.id == read.object && matches!(p.source, Source::Recheck)));
                }
            }
            let b = bank.lock().unwrap();
            assert!(b.taken() <= self.slots);
            if !debt { assert!(b.drawn() <= before.max(self.bytes), "unapproved debt"); }
        }
        panic!("no progress after 512 events");
    }

    fn failure(&self) -> Option<String> {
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
