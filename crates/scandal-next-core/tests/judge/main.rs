//! One experiment per seed, with a fixed catalogue covering every branch even on short runs.
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ops::Range;

use std::sync::{Arc, Mutex};
use scandal_next_core::seam::{Ask, Batch, Failure as Fault, Frontier, Kinds, Made, Region, Selection, Span, Source, Read, Name, Work};

struct Rng(u64);

impl Rng {
    fn pick(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 32) as usize % n
    }
}



use Trial::*;
use host::{Core, Rows, Test, Trace, threaded};
use reference::{Plant, Reference};
use script::Script;

mod host;
mod policy;
mod attacks;
mod threaded;
use threaded::Threaded;
mod reference;
mod script;
mod selection;
mod values;

#[derive(Debug, Clone, Copy, PartialEq)]
enum When { Before, During, After }

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cause { Evidence, Deletes, Bound }

#[derive(Debug, Clone, Copy, PartialEq)]
enum ErrorAt { Required, Optional, BeyondLimit }

#[derive(Debug, Clone, Copy, PartialEq)]
enum RetryOn { Memory, NewAsker, Head }

#[derive(Debug, Clone, Copy, PartialEq)]
enum Trial {
    Collision, Repeat(bool), Overlap(When), Shrink(Cause), Page(When), Failure(ErrorAt), Retry(RetryOn),
    Last(bool), Close(bool), Abandon, Leave(bool), Pressure, Divide(usize), Join(usize), Dictionary(usize),
    FailedCharge, JoinTiming(usize), Projection, RoundTrip, Rate(bool), Positions, Expression(i32), Remake(bool),
    Twice, Unaided, Equal, Stuck, Big,
}

#[derive(Debug, Default)]
struct Log {
    landed: usize, declarations: Vec<Work>,
    sources: BTreeMap<script::Id, Vec<Source>>, askers: BTreeMap<Source, u64>, head: u64,
    stuck: bool, selected: Option<u64>,
    errors: Vec<usize>, released: bool,
    rows: Vec<(u64, u64)>, // first position, count
    end: Option<Result<(), u32>>,
    wakes: usize,
    made_at: Vec<usize>, // number of landings at each format call
    given: Vec<u64>, // values actually received by consumers
    reads: Vec<(u32, Range<u64>)>, // revision, bytes, in issue order
    slices: Vec<Vec<u8>>, memory: Vec<usize>, closed: Vec<u64>,
    issued_before_close: usize, ended_before_landing: bool, refused: bool,
    projection: Vec<selection::Event>, decoded: Vec<u64>,
    batches: Vec<(Vec<u64>, Vec<u64>)>, // root positions and independently decoded values
    prices: Vec<u64>,
    evaluations: Vec<values::Call>,
    rebuilt: Vec<(u64, usize)>, // pass, piece
    parts: Vec<(u64, u64)>,
}

type Check = Result<(), &'static str>;

fn require(condition: bool, reason: &'static str) -> Check { condition.then_some(()).ok_or(reason) }

impl Trial {
    fn all(seed: u64) -> Vec<Self> {
        let mut r = Rng(seed);
        vec![
            Collision, Repeat(false), Repeat(true), Overlap(When::Before), Overlap(When::During),
            Overlap(When::After), Shrink(Cause::Evidence), Shrink(Cause::Deletes), Shrink(Cause::Bound),
            Page(When::Before), Page(When::During), Page(When::After),
            Failure(ErrorAt::Required), Failure(ErrorAt::Optional), Failure(ErrorAt::BeyondLimit),
            Retry(RetryOn::Memory), Retry(RetryOn::NewAsker), Retry(RetryOn::Head),
            Last(false), Last(true), Close(false), Close(true), Abandon, Leave(true), Leave(false), Pressure,
            Divide(1), Divide(2 + r.pick(7)), Join(105), Join(2 + r.pick(12)), Dictionary(2 + r.pick(10)),
            FailedCharge, JoinTiming(2 + Rng(seed).pick(104)), Projection, RoundTrip,
            Rate(true), Rate(false), Positions, Expression(-1), Expression(0), Expression(1),
            Remake(false), Remake(true), Twice, Unaided, Equal, Stuck, Big, Dictionary(105),
        ]
    }

    fn generated(seed: u64) -> Self {
        let cases = Self::all(seed);
        cases[seed as usize % cases.len()]
    }

    fn workers(self, seed: u64) -> usize {
        if let Divide(n) = self { return n; }
        env::var("SCENARIO_WORKERS").map_or_else(|_| 1 + Rng(seed).pick(8),
            |s| s.parse::<std::num::NonZeroUsize>().unwrap().get())
    }

    fn order(self, seed: u64) -> Vec<u32> {
        let (Join(n) | JoinTiming(n) | Dictionary(n)) = self else { return vec![] };
        let mut order: Vec<_> = (0..n as u32).collect();
        shuffle(&mut order, seed);
        order
    }

    fn check(self, seed: u64, log: &Log) -> Check {
        let (n, cut) = shape(seed);
        let mut rows = vec![(0, 1)];
        let mut end = Ok(());
        // Even abandoned or still flying bytes count. These scenarios never retry.
        let mut physical = BTreeSet::new();
        if matches!(self, Overlap(_) | Close(_) | Abandon) {
            for (v, r) in &log.reads {
                require(r.clone().all(|i| physical.insert((*v, i))), "overlap read twice")?;
            }
        }
        match self {
            Projection | Positions => return selection::check(self, seed, log),
            RoundTrip | Rate(_) => {
                let (delay, rate) = link(seed);
                let prior = rate * 1_000_000;
                rows.clear();
                match self {
                    Rate(b) => require(log.prices == [prior, prior, if b { 4_096_000_000 } else { 64_000_000 }], "wrong rate threshold")?,
                    _ => require(log.prices == [delay * rate; 2], "wrong round trip price")?,
                }
            }
            Expression(_) | Remake(_) => return values::check(self, seed, log),
            Twice | Unaided => {
                if self == Unaided { require(log.memory == [8, 0], "scope credit outlived siblings")?; }
                let mut given = log.given.clone();
                given.sort_unstable();
                return require(given == [n, n, n+1, n+1] && log.made_at.len() == 2 && log.covers(n),
                    "shared declarations remade or lost");
            }
            Stuck => return require(log.stuck && log.rows.is_empty(), "illegal wait accepted"),
            Big => return require(log.memory == [n as usize; 2] && log.refused &&
                log.reads == [(1, 0..n), (2, 0..n)] && log.covers(2), "oversize draw failed or bypassed head"),
            Collision => {
                // An inconsistent description can also fail before the first consumer.
                if matches!(log.end, Some(Err(_))) && log.rows.is_empty() && log.given.is_empty() { return Ok(()); }
                require(log.given == [n, n+1], "key returned another recipe")?;
            }
            Equal | Repeat(_) | Page(_) => {
                require(log.made_at.len() == 1 && log.given == [n, n], "repeated work or wrong value")?;
                if matches!(self, Page(_)) { return require(log.covers(n), "cut lost or repeated rows"); }
            }
            Overlap(_) => {
                rows.push((1, 1));
                let asks = ranges(seed);
                let expected: Vec<Vec<_>> = asks.iter().map(|(v, r)| r.clone().map(|i| byte(*v, i)).collect()).collect();
                require(log.slices == expected, "wrong bytes or revision")?;
                require(asks.iter().all(|(v, r)| r.clone().all(|i| physical.contains(&(*v, i)))), "unread bytes")?;
            }
            Shrink(cause) => {
                let small = mask(cause, n, cut);
                require(log.selected.is_none_or(|bits| bits == small) && log.given == [(1 << n) - 1, small], "stale selection")?;
                rows = vec![(0, u64::from(small.count_ones()))];
            }
            FailedCharge | Failure(ErrorAt::Required) => {
                if self == FailedCharge { require(log.reads == [(2, 0..8)] && log.memory == [8, 0], "failed read leaked charge")?; }
                else { require(log.reads.len() == 2, "missing outstanding sibling")?; }
                rows.clear();
                end = Err(42);
            }
            Failure(ErrorAt::Optional) => require(log.reads.iter().any(|(v, _)| *v == 1), "skipped exact fallback")?,
            Failure(ErrorAt::BeyondLimit) => require(log.reads.iter().any(|(v, _)| *v == 2), "missing late failure")?,
            Retry(on) => {
                if on == RetryOn::Head { rows = vec![(1, 1)]; }
                // Revision 9 holds the head back while the other region is refused.
                let work = log.reads.iter().filter(|(v, _)| *v != 9);
                require(log.refused && work.eq([(1, 0..8)].iter()), "lost refused read")?;
            }
            Last(empty) => {
                require(!log.ended_before_landing, "premature end")?;
                if empty { rows.clear(); }
                require(log.made_at == [1], "last landing unprocessed")?;
            }
            Close(early) => {
                let issued = log.issued_before_close;
                require(log.reads[..issued].iter().any(|(v, _)| *v == 2) == early, "wrong speculative window")?;
                require(log.reads[issued..].iter().all(|(v, _)| *v != 2), "issued for closed rows")?;
                require(log.closed == [0, 1], "closed twice or missed close")?;
                rows = vec![(1, 1)];
            }
            Abandon => {
                require(log.reads.iter().filter(|(v, _)| *v == 2).count() == 1 && log.given == [n], "orphan bytes lost")?;
                rows = vec![(1, 1)];
            }
            Leave(running) => require(log.memory == [8, if running { 8 } else { 0 }, 0], "wrong lifetime at exit")?,
            Pressure => {
                require(log.memory == [12, 8, 0] && log.given == [n] && log.reads == [(1, 0..4)],
                    "evicted live or retained unused")?;
                rows = vec![(1, 1)];
            }
            Divide(workers) => {
                let (n, cut) = (n << 18, cut << 18);
                let expected = if workers == 1 { vec![(0, n)] } else { vec![(0, cut), (cut, n - cut)] };
                require(log.parts == expected, "wrong division")?;
                return require(log.covers(n), "division lost or repeated rows");
            }
            Join(_) => require(log.wakes == 1, "expected one join wake")?,
            JoinTiming(n) => require(log.made_at == [n], "join delivered before all inputs")?,
            Dictionary(_) => {
                let landed = self.order(seed).iter().position(|&i| i == 0).unwrap() + 1;
                require(log.made_at == [landed], "dictionary waited for sibling")?;
            }
        }
        require(log.rows == rows && log.end == Some(end), "wrong output or end")
    }
}

impl Log {
    // One output can contain multiple pieces of work or just part of one.
    fn covers(&self, n: u64) -> bool {
        self.end == Some(Ok(())) && self.rows.iter().try_fold(0, |next, &(at, count)|
            (at == next && count != 0).then_some(next + count)) == Some(n)
    }
}

fn shape(seed: u64) -> (u64, u64) {
    let mut r = Rng(seed);
    let n = 4 + r.pick(28);
    (n as u64, 1 + r.pick(n - 1) as u64)
}

fn mask(cause: Cause, n: u64, cut: u64) -> u64 {
    let full = (1 << n) - 1;
    match cause {
        Cause::Evidence => full << cut & full,
        Cause::Deletes => full ^ (1 << cut),
        Cause::Bound => (1 << cut) - 1,
    }
}

// Microseconds and bytes per microsecond. Each sample stream crosses one threshold
// on its last byte or microsecond, with the preceding sample just below it.
fn link(seed: u64) -> (u64, u64) {
    let mut r = Rng(seed);
    (1 + r.pick(50_000) as u64, 100 + r.pick(3_900) as u64)
}

fn samples(bytes_first: bool) -> [(u64, u64); 3] {
    let (bytes, time) = if bytes_first { (2 << 20, 512) } else { (64_000, 1_000) };
    let unit = bytes / time;
    [(unit, 1), (bytes - 2 * unit, time - 2), (unit, 1)]
}

fn byte(revision: u32, offset: u64) -> u8 { (offset as u8) ^ (revision as u8 * 73) }

fn ranges(seed: u64) -> [(u32, Range<u64>); 3] {
    let (n, cut) = shape(seed);
    let mut asks = [(1, 0..n), (1, cut..n + cut), (2, 0..n)];
    if seed & 1 == 1 { asks.swap(0, 1); }
    asks
}

fn shuffle<T>(items: &mut [T], seed: u64) {
    if seed == 0 { return; }
    if seed == 1 { return items.reverse(); }
    let mut r = Rng(seed);
    for i in (1..items.len()).rev() { items.swap(i, r.pick(i + 1)); }
}

// Run the same scripts and assertions on any Core.
fn judge<C: Core>(t: Trial, seed: u64) {
    let log = t.run::<C>(seed, t.workers(seed), Plant::Clean, None);
    assert_eq!(t.check(seed, &log), Ok(()), "{t:?} seed={seed} {log:?}");
}

#[test]
fn reference_contracts() {
    for seed in seeds(16) {
        for t in Trial::all(seed) { judge::<Reference>(t, seed); }
    }
}

fn seeds(default: u64) -> impl ExactSizeIterator<Item = u64> {
    let start = env::var("SCENARIO_SEED").ok().map(|s| s.parse::<u64>().unwrap());
    let count = env::var("SCENARIO_CASES").map_or(if start.is_some() { 1 } else { default }, |s| s.parse().unwrap());
    (0..count as usize).map(move |i| start.unwrap_or(0).wrapping_add(i as u64))
}

#[test]
fn generated_reference() { generated::<Reference>(); }

fn generated<C: Core>() {
    for seed in seeds(128) { judge::<C>(Trial::generated(seed), seed); }
}

#[test]
fn threaded_reference() {
    threaded::<Reference>();
}

#[test]
fn generated_contracts() { generated::<Threaded>(); }

#[test]
fn threaded_catalogue() {
    let mut failures = BTreeMap::new();
    for seed in seeds(16) {
        for t in Trial::all(seed) {
            let log = t.run::<Threaded>(seed,t.workers(seed),Plant::Clean,None);
            if let Err(reason) = t.check(seed,&log) {
                failures.entry(format!("{t:?}")).or_insert((seed,reason,log));
            }
        }
    }
    assert!(failures.is_empty(),"{failures:?}");
}

#[test]
fn value_orders() {
    for seed in [0,1] {
        for t in [Join(105), Dictionary(105)] { judge::<Threaded>(t,seed); }
    }
}

#[test]
fn concurrent_catalogue() { threaded::<Threaded>(); }
