//! One experiment per seed, with a fixed catalogue covering every branch even on short runs.
//! Only the present/ bridge depends on the implementation under test.
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ops::Range;

use super::random::Rng;
use Trial::*;
use reference::Plant;

mod attacks;
mod policy;
mod present;
mod reference;
mod selection;
mod values;

#[derive(Debug, Clone, Copy)]
enum When { Before, During, After }

#[derive(Debug, Clone, Copy)]
enum Cause { Evidence, Deletes, Bound }

#[derive(Debug, Clone, Copy)]
enum ErrorAt { Required, Optional, BeyondLimit }

#[derive(Debug, Clone, Copy)]
enum RetryOn { Memory, NewAsker, Head }

#[derive(Debug, Clone, Copy)]
enum Trial {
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
    fn pending(seed: u64) -> Vec<Self> {
        vec![
            FailedCharge, JoinTiming(2 + Rng(seed).pick(104)), Projection, RoundTrip,
            Rate(true), Rate(false), Positions, Expression(-1), Expression(0),
            Expression(1), Remake(false), Remake(true),
        ]
    }

    fn all(seed: u64) -> Vec<Self> {
        let mut trials = Self::catalogue(seed);
        trials.extend(Self::pending(seed));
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
        // These trials never retry a failed read. Check all bytes across consumers,
        // including reads still in flight or no longer wanted.
        let mut physical = BTreeSet::new();
        if matches!(self, Overlap(_) | Close(_) | Abandon) {
            for (v, r) in &log.reads {
                for i in r.clone() {
                    if !physical.insert((*v, i)) {
                        return Err("overlap read twice");
                    }
                }
            }
        }
        match self {
            Projection | Positions => return selection::check(self, seed, log),
            RoundTrip | Rate(_) => return policy::check(self, seed, log),
            Expression(_) | Remake(_) => return values::check(self, seed, log),
            JoinTiming(n) => {
                if log.made_at != [n] {
                    return Err("join delivered before all inputs");
                }
            }
            FailedCharge => {
                if log.reads != [(2, 0..8)] || log.memory != [8, 0] {
                    return Err("failed read leaked charge");
                }
                rows.clear();
                end = Err(42);
            }
            Collision => {
                // Reject inconsistent descriptions, or keep both recipes distinct.
                if matches!(log.end, Some(Err(_))) && log.rows.is_empty() && log.given.is_empty() {
                    return Ok(());
                }
                if log.given != [n, n + 1] {
                    return Err("key returned another recipe");
                }
            }
            Repeat(_) => {
                if log.made_at.len() != 1 || log.given != [n, n] {
                    return Err("repeated work");
                }
            }
            Overlap(_) => {
                rows.push((1, 1));
                let asks = ranges(seed);
                let expected: Vec<Vec<_>> = asks.iter().map(|(v, r)| r.clone().map(|i| byte(*v, i)).collect()).collect();
                if log.slices != expected {
                    return Err("wrong bytes or revision");
                }
                if asks.iter().any(|(v, r)| r.clone().any(|i| !physical.contains(&(*v, i)))) {
                    return Err("unread bytes");
                }
            }
            Shrink(cause) => {
                let small = mask(cause, n, cut);
                if log.given != [(1 << n) - 1, small] {
                    return Err("stale selection");
                }
                rows = vec![(0, u64::from(small.count_ones()))];
            }
            Page(_) => {
                if log.given != [n, n] || log.made_at.len() != 1 {
                    return Err("page reopened across cut");
                }
                if !log.covers(n) {
                    return Err("cut lost or repeated rows");
                }
                return Ok(());
            }
            Failure(ErrorAt::Required) => {
                rows.clear();
                end = Err(42);
            }
            Failure(ErrorAt::Optional) => {
                if !log.reads.iter().any(|(v, _)| *v == 1) {
                    return Err("skipped exact fallback");
                }
            }
            Failure(ErrorAt::BeyondLimit) => {}
            Retry(on) => {
                if matches!(on, RetryOn::Head) {
                    rows = vec![(1, 1)];
                }
                if !log.refused || log.reads != [(1, 0..8)] {
                    return Err("lost refused read");
                }
            }
            Last(empty) => {
                if log.ended_before_landing {
                    return Err("premature end");
                }
                if empty {
                    rows.clear();
                }
                if log.made_at != [1] {
                    return Err("last landing unprocessed");
                }
            }
            Close(_) => {
                if log.reads[log.issued_before_close..].iter().any(|(v, _)| *v == 2) {
                    return Err("issued for closed rows");
                }
                if log.closed != [0, 1] {
                    return Err("closed twice or missed close");
                }
                rows = vec![(1, 1)];
            }
            Abandon => {
                if log.reads.iter().filter(|(v, _)| *v == 2).count() != 1 || log.given != [n] {
                    return Err("orphan bytes lost");
                }
                rows = vec![(1, 1)];
            }
            Leave(running) => {
                if log.memory != [8, if running { 8 } else { 0 }, 0] {
                    return Err("wrong lifetime at exit");
                }
            }
            Pressure => {
                if log.memory == [12, 12, 12] && log.end.is_none() {
                    return Err("unused bytes blocked the read");
                }
                if log.memory != [12, 8, 0] || log.given != [n] || log.reads != [(1, 0..4)] {
                    return Err("evicted live or retained unused");
                }
                rows = vec![(1, 1)];
            }
            Divide(workers) => {
                let (n, cut) = (n << 18, cut << 18);
                let expected = if workers == 1 { vec![(0, n)] } else { vec![(0, cut), (cut, n - cut)] };
                if log.parts != expected {
                    return Err("wrong division");
                }
                if !log.covers(n) {
                    return Err("division lost or repeated rows");
                }
                return Ok(());
            }
            Join(_) => {
                if log.wakes != 1 {
                    return Err("expected one join wake");
                }
            }
            Dictionary(_) => {
                let order = self.order(seed);
                let landed = order.iter().position(|&i| i == 0).unwrap() + 1;
                if log.made_at != [landed] {
                    return Err("dictionary waited for sibling");
                }
            }
        }
        if log.rows != rows || log.end != Some(end) {
            return Err("wrong output or end");
        }
        Ok(())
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
