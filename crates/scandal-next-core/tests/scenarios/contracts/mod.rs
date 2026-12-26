//! One generated description, two drivers and an independent interpreter.
use std::collections::{BTreeMap,BTreeSet};
use std::env;
use std::sync::mpsc::{self,RecvTimeoutError};
use std::ops::Range;
use std::sync::{Arc,Mutex};
use std::thread;
use std::time::Duration;

use scandal_next_core::seam::{Ask, Batch, Buffer, Failure as Fault, Frontier, Kinds, Made, Region, Selection, Span, Source, Name, Work};

type Read = scandal_next_core::seam::Read<Test>;
type Taken = scandal_next_core::seam::Taken<Test>;
use super::random::Rng;
use generate::*;
use ledger::*;

mod generate;
mod ledger;
mod host;
mod policy;
mod pair;
mod consumers;

#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
struct Test;
impl Kinds for Test {
    type Scratch = ();
    type Selection = Rows;
    type Error = u32;
    type Bytes = Bytes;
}

// Slices and joins keep the original allocations. Weak witnesses in the
// ledger count each backing once, even if only one byte of it survives.
#[derive(Clone,Default)]
struct Bytes(Vec<(Arc<[u8]>,Range<usize>)>);

impl From<Arc<[u8]>> for Bytes {
    fn from(data: Arc<[u8]>) -> Self {
        let n = data.len();
        Self(vec![(data,0..n)])
    }
}

impl Bytes {
    fn iter(&self) -> impl Iterator<Item=&u8> {
        self.0.iter().flat_map(|(data,r)| data[r.clone()].iter())
    }
}

impl Buffer for Bytes {
    fn len(&self) -> usize { self.0.iter().map(|(_,r)| r.len()).sum() }
    fn slice(&self, range: Range<usize>) -> Self {
        let mut offset = 0;
        let mut slices = vec![];
        for (data,r) in &self.0 {
            let start = r.start + range.start.saturating_sub(offset);
            let end = r.start + range.end.saturating_sub(offset).min(r.len());
            if start < end { slices.push((data.clone(),start..end)); }
            offset += r.len();
        }
        Self(slices)
    }
    fn concat(parts: &[Self]) -> Self {
        Self(parts.iter().flat_map(|p| p.0.iter().cloned()).collect())
    }
}

fn byte(revision: u32, offset: u64) -> u8 { (offset as u8) ^ (revision as u8 * 73) }
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub(super) struct Rows(pub Vec<Range<u64>>);

impl Rows {
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ { self.0.iter().cloned().flatten() }
    pub fn bits(bits: u64) -> Self { Self::from_rows((0..64).filter(|i| bits & (1 << i) != 0)) }
    pub fn from_rows(rows: impl Iterator<Item = u64>) -> Self {
        let mut runs: Vec<Range<u64>> = vec![];
        for row in rows {
            if let Some(last) = runs.last_mut().filter(|r| r.end == row) { last.end += 1; }
            else { runs.push(row..row+1); }
        }
        Self(runs)
    }
}

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self { Self(if rows.is_empty() { vec![] } else { vec![rows] }) }
    fn count(&self) -> u64 { self.0.iter().map(|r| r.end - r.start).sum() }
    fn first(&self, n: u64) -> Self { Self::from_rows(self.iter().take(n as usize)) }
    fn clip(&self, rows: &Range<u64>) -> Self {
        Self(self.0.iter().map(|r| r.start.max(rows.start)..r.end.min(rows.end)).filter(|r| !r.is_empty()).collect())
    }
    fn meets(&self, rows: &Range<u64>) -> bool { !self.clip(rows).0.is_empty() }
    fn and(&self, other: &Self) -> Self { Self(other.0.iter().flat_map(|r| self.clip(r).0).collect()) }
}

fn seeds(default: u64) -> impl Iterator<Item=u64> {
    let start = env::var("SCENARIO_SEED").ok().map(|s| s.parse::<u64>().unwrap());
    let count = env::var("SCENARIO_CASES").map_or(if start.is_some() { 1 } else { default }, |s| s.parse().unwrap());
    (0..count).map(move |i| start.unwrap_or(0).wrapping_add(i))
}

// Inject a real unwind without flooding the test log via the global panic hook.
fn unwind() -> ! { std::panic::resume_unwind(Box::new("injected")) }

type Run = fn(&Walk);

fn execute(run: Run, tape: &[u8]) -> BTreeSet<&'static str> {
    let case = Draws(tape,vec![]).case();
    let walk = Walk(Arc::new(case),Trace::default());
    run(&walk);
    std::mem::take(&mut walk.1.lock().unwrap().errors)
}

fn shrink(run: Run, mut tape: Vec<u8>, error: &str, limit: usize) -> Vec<u8> {
    let mut size = tape.len().next_power_of_two();
    let mut attempts = 0;
    while size > 0 {
        let mut start = 0;
        while start < tape.len() && attempts < limit {
            let mut smaller = tape.clone();
            smaller.drain(start..(start+size).min(tape.len()));
            attempts += 1;
            if execute(run,&smaller).contains(error) { tape = smaller; }
            else { start += size; }
        }
        size /= 2;
    }
    // Simplify remaining choices without changing the observed violation.
    for i in 0..tape.len() {
        if attempts >= limit { break; }
        if tape[i] == 0 { continue; }
        let old = std::mem::take(&mut tape[i]);
        attempts += 1;
        if !execute(run,&tape).contains(error) { tape[i] = old; }
    }
    while tape.last() == Some(&0) { tape.pop(); }
    let mut draws = Draws(&tape,vec![]);
    draws.case();
    draws.1.truncate(tape.len());
    draws.1
}

// The watchdog must not join a stuck worker, even during reduction.
fn judge(run: Run, name: &'static str, count: u64) {
    let (tx,rx) = mpsc::channel();
    let job = thread::spawn(move || sweep(run,name,count,tx));
    let mut last = 0;
    loop {
        match rx.recv_timeout(Duration::from_secs(20)) {
            Ok(seed) => last = seed,
            Err(RecvTimeoutError::Timeout) => panic!("{name} blocked at seed {last}"),
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    if let Err(e) = job.join() { std::panic::resume_unwind(e); }
}

fn sweep(run: Run, name: &str, count: u64, progress: mpsc::Sender<u64>) {
    let mut errors = BTreeMap::new();
    let mut examples = BTreeMap::new();
    for seed in seeds(count) {
        progress.send(seed).unwrap();
        let mut rng = Rng(seed);
        let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
        let mut draws = Draws(&tape,vec![]);
        let case = draws.case();
        let walk = Walk(Arc::new(case),Trace::default());
        walk.1.lock().unwrap().show = env::var("SCENARIO_SHOW").is_ok();
        run(&walk);
        let l = walk.1.lock().unwrap();
        for &e in &l.errors {
            let seeds = errors.entry(e).or_insert_with(Vec::new);
            if seeds.len()<8 { seeds.push(seed); }
            let example = examples.entry(e).or_insert_with(|| (seed,draws.1.clone()));
            if draws.1.len() < example.1.len() { *example = (seed,draws.1.clone()); }
        }
        if env::var("SCENARIO_SHOW").is_ok() { eprintln!("{seed} {:?} {:?}",walk.0,l.errors); }
    }
    for (i,(error,(seed,tape))) in examples.into_iter().enumerate() {
        progress.send(seed).unwrap();
        // Most races also have a serial witness. Use it for cheap
        // reduction, then verify the actual engine and original symptom.
        let race = name == "parallel";
        let mut small = if race && execute(host::scan,&tape).contains(error) {
            shrink(host::scan,tape.clone(),error,512)
        } else {
            shrink(run,tape.clone(),error,if race { 48 } else { 1024 })
        };
        if !execute(run,&small).contains(error) {
            eprintln!("// Schedule dependent, reduced case did not repeat");
            small = tape;
        }
        let case = Draws(&small,vec![]).case();
        eprintln!("// {error}, seed {seed}, {} rows, {:?} at {}",case.n,case.trouble,case.at);
        let module = if matches!(name,"parallel"|"reference"|"scan") { "host" } else { "consumers" };
        eprintln!("#[test] fn {name}_{i}() {{ assert!(!execute({module}::{name}, &{small:?}).contains({error:?})); }}");
        if env::var("SCENARIO_SHOW").is_ok() { eprintln!("{case:?}"); }
    }
    assert!(errors.is_empty(),"{errors:?}");
}

#[test]
fn generated_reference() { judge(host::reference,"reference",4096); }

#[test]
fn generated_scan() { judge(host::scan,"scan",4096); }

#[test]
fn generated_parallel() { judge(host::parallel,"parallel",64); }

#[test]
fn failed_ranges_release_their_inputs() {
    for seed in [16340,10272,463719014,872316665,872392007,872317984] {
        let mut rng = Rng(seed);
        let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
        for run in [host::scan,host::reference] {
            let errors = execute(run,&tape);
            assert!(errors.is_empty(),"seed {seed}: {errors:?}");
        }
    }
}

#[test]
fn a_private_failure_expires_before_more_in_another_region() {
    let mut rng = Rng(5660);
    let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
    assert!(execute(host::scan,&tape).is_empty());
}

#[test]
fn debt_belongs_to_the_head_before_a_racing_cut() {
    let mut rng = Rng(2002289);
    let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
    let mut case = Draws(&tape,vec![]).case();
    case.workers = 32;
    let walk = Walk(Arc::new(case),Trace::default());
    host::parallel(&walk);
    let ledger = walk.1.lock().unwrap();
    assert!(ledger.errors.is_empty(),"{:?}",ledger.errors);
}

#[test]
fn overlapping_more_and_last_close() {
    // Shared successful backing and a retired failure have different lifetimes.
    for seed in [148,1089,1211,1707,1834,2000,2339,2415,2692] {
        let mut rng = Rng(seed);
        let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
        let mut case = Draws(&tape,vec![]).case();
        case.workers = if seed == 1211 { 8 } else { 2 };
        let walk = Walk(Arc::new(case),Default::default());
        host::parallel(&walk);
        assert!(walk.1.lock().unwrap().errors.is_empty(),"seed {seed}");
    }
}

#[test]
fn rejected_submission_is_settled_on_the_next_reference_turn() {
    for seed in [872371012,872380173,872400055,872412025] {
        let mut rng = Rng(seed);
        let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
        let errors = execute(host::reference,&tape);
        assert!(errors.is_empty(),"seed {seed}: {errors:?}");
    }
}

#[test]
fn rejected_submission_can_immediately_fill_another_slot() {
    let mut rng = Rng(14708);
    let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
    assert!(execute(host::scan,&tape).is_empty());
}

#[test]
fn a_failed_read_goes_with_the_last_slot_that_asked_for_it() {
    // The slot is settled by the failure and nothing reads it: what is asked or wanted next
    // finds no failure to inherit, in either core.
    for (run,seed) in [(host::scan as Run,3006645),(host::scan,3087091),(host::reference,1058863),(host::reference,1043137)] {
        let mut rng = Rng(seed);
        let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
        assert!(execute(run,&tape).is_empty(),"seed {seed}");
    }
}

#[test]
fn generated_slow() { judge(consumers::slow,"slow",128); }
#[test]
fn generated_keep() { judge(consumers::keep,"keep",32); }
#[test]
fn generated_abandon() { judge(consumers::abandon,"abandon",32); }
#[test]
fn generated_pollers() { judge(consumers::pollers,"pollers",32); }
#[test]
fn generated_fifty() { judge(consumers::fifty,"fifty",32); }
