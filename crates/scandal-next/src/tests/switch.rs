//! The same queries on both engines, through nothing but what a host has: `Scan::open`, workers
//! that step, reads by number and one callback.

use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Duration;

use vortex_error::VortexError;

use super::*;
use crate::seam::{self, Object};

/// What a host hears through `notify`, with what the wait for it needs.
#[derive(Default)]
struct Bell { rung: Mutex<u64>, heard: Condvar }

impl Bell {
    fn ring(&self) {
        *self.rung.lock().unwrap() += 1;
        self.heard.notify_all();
    }
    fn count(&self) -> u64 { *self.rung.lock().unwrap() }
    /// Until it has rung since `count` was `seen`.
    fn wait(&self, seen: u64) {
        let rung = self.rung.lock().unwrap();
        let (_rung, timeout) = self.heard.wait_timeout_while(rung, Duration::from_secs(20), |rung| *rung == seen).unwrap();
        assert!(!timeout.timed_out(), "a worker was idle and never heard of anything");
    }
}

/// A device that hands each read to `with` at once.
fn device(with: impl Fn(seam::core::Taken<seam::Engine>) + Send + Sync + 'static) -> Arc<Bank> {
    Bank::new(1 << 20, 8, move |reads| reads.into_iter().for_each(|read| with(read.take(now()))))
}

fn answered() -> Arc<Bank> {
    device(|read| {
        let span = read.span();
        let bytes = answer(Span { object: u32::from(read.name().object[0]), offset: span.bytes.start, len: (span.bytes.end - span.bytes.start) as u32 });
        read.complete(Ok(seam::Bytes(bytes)), now());
    })
}

struct Case {
    plan: fn() -> Plan,
    filter: Option<Expression>,
    rows: Option<RowSet>,
    projection: Vec<usize>,
    ordered: bool,
    limit: Option<u64>,
    /// What the host says it has, and how many workers it then steps.
    seats: usize,
    workers: usize,
}

impl Case {
    fn new(plan: fn() -> Plan) -> Self {
        Self { plan, filter: None, rows: None, projection: vec![0, 1, 2], ordered: true, limit: None, seats: 1, workers: 1 }
    }

    fn open(&self, engine: Engine, bell: &Arc<Bell>) -> Scan { self.open_on(engine, bell, answered()) }

    fn open_on(&self, engine: Engine, bell: &Arc<Bell>, bank: Arc<Bank>) -> Scan {
        let plan = (self.plan)();
        let projection = self.projection.iter().map(|field| FieldOrdinal(*field).into()).collect();
        let query = Query {
            rows: self.rows.clone(),
            filter: self.filter.clone().map(|filter| filter.bind(plan.dtype()).unwrap()),
            emit: Path::project(plan.dtype(), projection).unwrap(),
            ordered: self.ordered,
            wanted: self.limit.map_or(Wanted::All, Wanted::First),
        };
        let bell = Arc::clone(bell);
        let config = Config {
            engine,
            bank: (engine == Engine::Cursor).then_some(bank),
            workers: self.seats,
            reads: 4,
            // Object `field` holds column `field`.
            objects: (0..3u8).map(|field| Object { name: vec![field], revision: vec![] }).collect(),
            notify: Arc::new(move || bell.ring()),
            ..Config::new(session())
        };
        Scan::open(Arc::new(plan), query, config).unwrap()
    }

    /// The rows in the order of the batches, the positions that the batches say, and the counters.
    /// Each worker is a thread that starts the reads it is handed and waits when it is idle.
    fn run(&self, engine: Engine) -> VortexResult<(Vec<Vec<i64>>, Vec<u64>, Stats)> {
        let bell = Arc::new(Bell::default());
        let scan = self.open(engine, &bell);
        let batches = Mutex::new(vec![]);
        let ends: Vec<VortexResult<()>> = thread::scope(|scope| {
            let workers: Vec<_> = (0..if engine == Engine::Cursor { self.workers.min(self.seats) } else { self.workers }).map(|_| {
                let (mut worker, bell, batches) = (scan.worker(), &bell, &batches);
                scope.spawn(move || loop {
                    let seen = bell.count();
                    match worker.step(now, 2)? {
                        Progress::Output(batch) => batches.lock().unwrap().push((batch.sequence, values(&batch), batch.positions())),
                        Progress::Reads(reads) => reads.into_iter().for_each(|read| serve(read, now())),
                        Progress::Continue => {}
                        Progress::Idle => bell.wait(seen),
                        Progress::Done => return Ok(()),
                    }
                })
            }).collect();
            workers.into_iter().map(|worker| worker.join().unwrap()).collect()
        });
        ends.into_iter().collect::<VortexResult<()>>()?;
        let mut batches = batches.into_inner().unwrap();
        batches.sort_by_key(|(sequence, ..)| *sequence);
        assert!(batches.iter().enumerate().all(|(at, (sequence, ..))| at as u64 == *sequence), "batches are not counted from zero without gaps");
        let (mut rows, mut positions) = (vec![], vec![]);
        for (_, values, at) in batches {
            rows.extend(values);
            positions.extend(at);
        }
        Ok((rows, positions, scan.stats()))
    }

    /// Both engines give `expected`, in order if the case is ordered, and say which rows they are.
    #[track_caller]
    fn check(&self, expected: Vec<Vec<i64>>, at: Vec<u64>) {
        for engine in [Engine::Present, Engine::Cursor] {
            let (mut rows, mut positions, stats) = self.run(engine).unwrap();
            if !self.ordered {
                rows.sort();
                positions.sort();
            }
            let mut expected = expected.clone();
            if !self.ordered { expected.sort() }
            assert!(rows == expected, "{engine:?}: {} rows and not the {} expected", rows.len(), expected.len());
            assert_eq!(positions, at, "{engine:?}");
            assert!(expected.is_empty() || stats.reads > 0 && stats.bytes_read > 0, "{engine:?}: {stats:?}");
        }
    }
}

fn two_groups() -> Plan { concat(vec![flat(0, 700, [100, 30, 7], false), flat(700, 300, [13, 1000, 500], false)]) }
fn many_pages() -> Plan { concat((0..20).map(|group| flat(group * 2000, 2000, [500, 128, 250], true)).collect()) }

#[test]
fn both_engines_filter_and_project_for_any_number_of_workers() {
    let filter = and(gte(col("a"), 100), and(lt(col("b"), 3), lt(col("a"), 903)));
    let keep = |row: u64| (100..903).contains(&row) && row % 10 < 3;
    for (seats, workers) in [(1, 1), (3, 3), (1, 3), (4, 2)] {
        let case = Case { filter: Some(filter.clone()), projection: vec![2, 0], seats, workers, ..Case::new(two_groups) };
        case.check(expect(1000, &[2, 0], keep), (0..1000).filter(|row| keep(*row)).collect());
    }
    for ordered in [true, false] {
        let filter = and(gte(col("a"), 3000), lt(col("b"), 5));
        let keep = |row: u64| row >= 3000 && row % 10 < 5;
        let case = Case { filter: Some(filter), ordered, seats: 4, workers: 4, ..Case::new(many_pages) };
        case.check(expect(40_000, &[0, 1, 2], keep), (0..40_000).filter(|row| keep(*row)).collect());
    }
}

#[test]
fn both_engines_stop_at_a_limit_and_read_the_rows_they_are_given() {
    let case = Case { limit: Some(250), filter: Some(lt(col("b"), 5)), seats: 2, workers: 2, ..Case::new(many_pages) };
    let keep = |row: u64| row % 10 < 5;
    case.check(expect(40_000, &[0, 1, 2], keep).into_iter().take(250).collect(), (0..40_000).filter(|row| keep(*row)).take(250).collect());
    let wanted = [3u64, 699, 700, 701, 999];
    let case = Case { rows: Some(RowSet::from_indices(wanted.to_vec()).unwrap()), projection: vec![0], ..Case::new(two_groups) };
    case.check(wanted.iter().map(|row| vec![*row as i64]).collect(), wanted.to_vec());
}

#[test]
fn both_engines_end_a_scan_that_has_nothing_to_emit() {
    let nothing = |case: Case| case.check(vec![], vec![]);
    nothing(Case { filter: Some(lt(col("a"), 0)), ..Case::new(two_groups) });
    nothing(Case { filter: Some(and(lt(col("b"), 1), gte(col("b"), 9))), seats: 3, workers: 3, ordered: false, ..Case::new(many_pages) });
    nothing(Case { limit: Some(0), ..Case::new(two_groups) });
    nothing(Case { rows: Some(RowSet::empty()), seats: 2, workers: 2, ..Case::new(two_groups) });
}

/// Steps one worker and serves its reads, but for the first that `fail` names.
fn until_error(scan: &Scan, fail: impl Fn(Read) -> Option<Read>) -> VortexError {
    let mut worker = scan.worker();
    for _ in 0..100_000 {
        match worker.step(now, 2) {
            Ok(Progress::Reads(reads)) => reads.into_iter().filter_map(&fail).for_each(|read| serve(read, now())),
            Ok(Progress::Done) => panic!("a scan with a failed read ended well"),
            Ok(_) => {}
            Err(error) => {
                // Every call after says the same, for every worker.
                assert!(worker.step(now, 2).is_err() && scan.worker().step(now, 2).is_err());
                return error;
            }
        }
    }
    panic!("no end")
}

#[test]
fn both_engines_fail_for_every_worker_when_the_host_fails() {
    let (case, bell) = (Case { seats: 2, ..Case::new(two_groups) }, Arc::new(Bell::default()));
    let present = |fail: fn(Read) -> Option<Read>| until_error(&case.open(Engine::Present, &bell), fail);
    let cursor = |fail: fn(seam::core::Taken<seam::Engine>)| until_error(&case.open_on(Engine::Cursor, &bell, device(fail)), Some);
    // A read that fails, and a read that the host lets go of.
    let bad = [present(|read| { read.complete(now(), Err(vortex_err!("bad read"))); None }),
        cursor(|read| read.complete(Err(vortex_err!("bad read")), now()))];
    for error in bad { assert!(error.to_string().contains("bad read"), "{error}") }
    present(|read| { drop(read); None });
    cursor(drop);
    for engine in [Engine::Present, Engine::Cursor] {
        let scan = case.open(engine, &bell);
        let mut worker = scan.worker();
        scan.cancel(vortex_err!("enough"));
        assert!(worker.step(now, 2).is_err_and(|error| error.to_string().contains("enough")), "{engine:?}");
    }
}

/// A host that could not do its own part with the last batch.
fn cancel_after_the_last_batch(engine: Engine) {
    let scan = Case { limit: Some(1), projection: vec![0], ..Case::new(two_groups) }.open(engine, &Arc::default());
    let mut worker = scan.worker();
    let last = (0..1000).find_map(|_| match worker.step(now, 2).unwrap() {
        Progress::Reads(reads) => { reads.into_iter().for_each(|read| serve(read, now())); None }
        Progress::Output(batch) => Some(batch),
        _ => None,
    });
    assert!(last.is_some());
    scan.cancel(vortex_err!("lost"));
    assert!(worker.step(now, 2).is_err());
}

#[test]
fn the_first_engine_fails_when_cancelled_after_its_last_batch() { cancel_after_the_last_batch(Engine::Present) }
#[test]
fn the_cursor_fails_when_cancelled_after_its_last_batch() { cancel_after_the_last_batch(Engine::Cursor) }

fn a_worker_outlives_its_scan(engine: Engine) {
    let scan = Case::new(two_groups).open(engine, &Arc::default());
    let mut worker = scan.worker();
    drop(scan);
    assert!((0..1000).any(|_| worker.step(now, 0).is_err()));
}

#[test]
fn a_worker_of_the_first_engine_fails_without_its_scan() { a_worker_outlives_its_scan(Engine::Present) }
#[test]
fn a_worker_of_the_cursor_fails_without_its_scan() { a_worker_outlives_its_scan(Engine::Cursor) }

#[test]
fn a_read_of_an_object_that_the_host_did_not_name_fails_on_the_cursor() {
    let plan = two_groups();
    let query = Query { rows: None, filter: None, emit: Path::project(plan.dtype(), vec![FieldOrdinal(2).into()]).unwrap(), ordered: true, wanted: Wanted::All };
    let objects = (0..2u8).map(|field| Object { name: vec![field], revision: vec![] }).collect();
    let config = Config { engine: Engine::Cursor, bank: Some(answered()), objects, workers: 2, ..Config::new(session()) };
    let scan = Scan::open(Arc::new(plan), query, config).unwrap();
    let error = until_error(&scan, Some);
    assert!(error.to_string().contains("object 2"), "{error}");
}

#[test]
fn cancellation_after_done_leaves_every_seat_done() {
    let scan = Case { seats: 2, ..Case::new(two_groups) }.open(Engine::Cursor, &Arc::default());
    let mut worker = scan.worker();
    while !matches!(worker.step(now, 0).unwrap(), Progress::Done) {}
    scan.cancel(vortex_err!("late"));
    assert!(matches!(worker.step(now, 0), Ok(Progress::Done)));
    assert!(matches!(scan.worker().step(now, 0), Ok(Progress::Done)));
}
