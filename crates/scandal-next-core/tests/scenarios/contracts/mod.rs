//! One experiment per seed, with a fixed catalogue covering every branch even on short runs.
//! The same observations judge the scripted frontier and the old present/ bridge.
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ops::Range;

use std::sync::{Arc, Mutex};
use scandal_next_core::seam::{Ask, Batch, Failure as Fault, Frontier, Kinds, Made, Region, Selection, Span, Work};

use super::random::Rng;
use Trial::*;
use host::{Core, Rows, Test, Trace};
use reference::Plant;
use script::{Facts, Script};

mod attacks;
mod host;
mod policy;
mod present;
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
    Twice, Unaided, Equal, Stuck, Big,
    FailedCharge,
    JoinTiming(usize),
    Projection,
    RoundTrip,
    Rate(bool), // reach the byte or the time threshold first
    Positions,
    Expression(i32), // selected rows minus entries
    Remake(bool), // whole scope released
    Collision,
    Repeat(bool), // second request delayed
    Overlap(When),
    Shrink(Cause),
    Page(When),
    Failure(ErrorAt),
    Retry(RetryOn),
    Last(bool), // final rows rejected
    Close(bool), // speculative data already in flight
    Abandon,
    Leave(bool), // consumer still running at exit
    Pressure,
    Divide(usize),
    Join(usize),
    Dictionary(usize),
}

#[derive(Debug, Default)]
struct Log {
    landed: usize,
    declarations: Vec<Work>,
    sample: bool,
    stuck: bool,
    selected: Option<u64>,
    rows: Vec<(u64, u64)>, // first position, count
    end: Option<Result<(), u32>>,
    wakes: usize,
    made_at: Vec<usize>, // number of landings at each format call
    given: Vec<u64>, // values actually received by consumers
    reads: Vec<(u32, Range<u64>)>, // revision, bytes, in issue order
    slices: Vec<Vec<u8>>,
    memory: Vec<usize>,
    closed: Vec<u64>,
    issued_before_close: usize,
    ended_before_landing: bool,
    refused: bool,
    projection: Vec<selection::Event>,
    decoded: Vec<u64>,
    batches: Vec<(Vec<u64>, Vec<u64>)>, // root positions and independently decoded values
    prices: Vec<u64>,
    evaluations: Vec<values::Call>,
    rebuilt: Vec<(u64, usize)>, // pass, piece
    parts: Vec<(u64, u64)>,
}

type Check = Result<(), &'static str>;

fn require(condition: bool, reason: &'static str) -> Check {
    condition.then_some(()).ok_or(reason)
}

impl Trial {
    fn catalogue(seed: u64) -> Vec<Self> {
        let mut r = Rng(seed);
        vec![
            Collision, Repeat(false), Repeat(true), Overlap(When::Before), Overlap(When::During),
            Overlap(When::After), Shrink(Cause::Evidence), Shrink(Cause::Deletes), Shrink(Cause::Bound),
            Page(When::Before), Page(When::During), Page(When::After),
            Failure(ErrorAt::Required), Failure(ErrorAt::Optional), Failure(ErrorAt::BeyondLimit),
            Retry(RetryOn::Memory), Retry(RetryOn::NewAsker), Retry(RetryOn::Head),
            Last(false), Last(true), Close(false), Close(true), Abandon, Leave(true), Leave(false), Pressure,
            Divide(1), Divide(2 + r.pick(7)), Join(105), Join(2 + r.pick(12)), Dictionary(2 + r.pick(10)),
        ]
    }

    // Keep bridge replays stable until it can supply these observations.
    fn all(seed: u64) -> Vec<Self> {
        let mut trials = Self::catalogue(seed);
        trials.extend([
            FailedCharge, JoinTiming(2 + Rng(seed).pick(104)), Projection, RoundTrip,
            Rate(true), Rate(false), Positions, Expression(-1), Expression(0), Expression(1),
            Remake(false), Remake(true), Twice, Unaided, Equal, Stuck, Big,
        ]);
        trials
    }

    fn generated(seed: u64) -> Self {
        let cases = Self::all(seed);
        cases[seed as usize % cases.len()]
    }

    fn order(self, seed: u64) -> Vec<u32> {
        let n = match self {
            Join(n) | JoinTiming(n) | Dictionary(n) => n,
            _ => unreachable!(),
        };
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
            RoundTrip | Rate(_) => return policy::check(self, seed, log),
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
                if self == FailedCharge {
                    require(log.reads == [(2, 0..8)] && log.memory == [8, 0], "failed read leaked charge")?;
                } else {
                    require(log.reads.len() == 2, "missing outstanding sibling")?;
                }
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
                require(log.memory != [12, 12, 12] || log.end.is_some(), "unused bytes blocked the read")?;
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
        let mut next = 0;
        for &(at, count) in &self.rows {
            if at != next || count == 0 {
                return false;
            }
            next += count;
        }
        next == n && self.end == Some(Ok(()))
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

fn byte(revision: u32, offset: u64) -> u8 {
    (offset as u8) ^ (revision as u8 * 73)
}

fn ranges(seed: u64) -> [(u32, Range<u64>); 3] {
    let (n, cut) = shape(seed);
    let mut asks = [(1, 0..n), (1, cut..n + cut), (2, 0..n)];
    if seed & 1 == 1 {
        asks.swap(0, 1);
    }
    asks
}

fn shuffle<T>(items: &mut [T], seed: u64) {
    match seed {
        0 => {}
        1 => items.reverse(),
        _ => {
            let mut r = Rng(seed);
            for i in (1..items.len()).rev() {
                items.swap(i, r.pick(i + 1));
            }
        }
    }
}

// Forward, reverse and shuffled. Force every planting to fail at least once.
#[test]
fn reference_contracts() {
    for seed in 0..16 {
        for t in Trial::all(seed) {
            let good = t.reference(seed, Plant::Clean);
            assert_eq!(t.check(seed, &good), Ok(()), "{t:?} seed={seed} {good:?}");
            if seed == 0 {
                let bad = t.reference(seed, Plant::Primary);
                assert!(t.check(seed, &bad).is_err(), "missed {t:?} {bad:?}");
            }
        }
    }
}

#[test]
fn independent_faults() {
    let mut missed = vec![];
    for (t, fault, expected) in [
        (Overlap(When::Before), Plant::AliasRevision, "wrong bytes or revision"),
        (Overlap(When::During), Plant::BadSlice, "wrong bytes or revision"),
        (Last(true), Plant::EarlyEnd, "premature end"),
        (Positions, Plant::DecodeGap, "decoded page outside requested rows"),
        (Positions, Plant::LocalRows, "wrong root position or value"),
        (Expression(0), Plant::PrivateTable, "missing or repeated dictionary range"),
        (Remake(false), Plant::BadRebuild, "changed after rebuild"),
    ] {
        let log = t.reference(0, fault);
        if t.check(0, &log) != Err(expected) {
            missed.push((fault, log));
        }
    }
    assert!(missed.is_empty(), "{missed:?}");
}

fn seeds() -> (u64, u64) {
    let seed = env::var("SCENARIO_SEED").ok().map(|s| s.parse::<u64>().unwrap());
    let count = env::var("SCENARIO_CASES").map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(if seed.is_some() { 1 } else { 128 });
    (seed.unwrap_or(0), count)
}

#[test]
fn generated_reference() {
    let (start, count) = seeds();
    for i in 0..count {
        let seed = start.wrapping_add(i);
        let t = Trial::generated(seed);
        let log = t.reference(seed, Plant::Clean);
        assert_eq!(t.check(seed, &log), Ok(()), "{t:?} seed={seed} {log:?}");
    }
}

#[test]
fn generated_contracts() {
    let (start, count) = seeds();
    let mut failures = BTreeMap::new();
    for i in 0..count {
        let seed = start.wrapping_add(i);
        let cases = Trial::catalogue(seed);
        let t = cases[seed as usize % cases.len()];
        assert_eq!(t.check(seed, &t.reference(seed, Plant::Clean)), Ok(()), "{t:?} seed={seed}");
        let result = std::panic::catch_unwind(|| {
            let log = t.present(seed);
            let result = t.check(seed, &log);
            if result.is_err() && count == 1 {
                eprintln!("{t:?} seed={seed} {log:?}");
            }
            result
        });
        let error = match result {
            Ok(Ok(())) => continue,
            Ok(Err(reason)) => reason.to_string(),
            Err(payload) => {
                let msg = payload.downcast_ref::<String>().map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied()).unwrap_or("panic");
                msg.lines().next().unwrap_or("panic").to_owned()
            }
        };
        let entry = failures.entry((format!("{t:?}"), error)).or_insert((0, seed));
        entry.0 += 1;
    }
    let total: u64 = failures.values().map(|&(count, _)| count).sum();
    assert!(failures.is_empty(), "{total}/{count} failed (count, first SCENARIO_SEED) {failures:?}");
}

#[test]
fn value_orders() {
    for seed in [0, 1] {
        for t in [Join(105), Dictionary(105)] {
            assert_eq!(t.check(seed, &t.present(seed)), Ok(()), "{t:?} seed={seed}");
        }
    }
    for t in Trial::catalogue(0) {
        if matches!(t, Repeat(_) | Page(_) | Shrink(_)) {
            t.all_orders(0);
        }
    }
}
