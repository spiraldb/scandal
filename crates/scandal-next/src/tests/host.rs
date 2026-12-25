//! The contract with hosts: real threads that look again only when they are woken.

use std::collections::BTreeMap;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::*;
use crate::sync::Mutex as BellMutex;

/// One ring lets one thread through.
#[derive(Default)]
struct Bell { rings: Mutex<usize>, heard: Condvar }

impl Bell {
    fn ring(&self) {
        *self.rings.lock() += 1;
        self.heard.notify_one();
    }
    fn wait(&self) {
        let mut rings = self.rings.lock();
        while *rings == 0 {
            assert!(!self.heard.wait_for(&mut rings, Duration::from_secs(20)).timed_out(), "nobody woke this thread");
        }
        *rings -= 1;
    }
}

/// Takes at most `max` reads at a time, on `readers` threads or else on the workers.
pub(super) fn threads(scan: &Scan, workers: usize, readers: usize, max: usize) -> Vec<Vec<i64>> {
    let (stepping, reading) = (Arc::new(Bell::default()), Arc::new(Bell::default()));
    let bells = (Arc::clone(&stepping), Arc::clone(&reading));
    scan.set_wake(Arc::new(move |wake| if wake == Wake::Reads && readers > 0 { bells.1.ring() } else { bells.0.ring() }));
    let (out, left) = (Mutex::new(BTreeMap::new()), AtomicUsize::new(workers));
    let read = || {
        let reads = scan.take_reads(max);
        let any = !reads.is_empty();
        reads.into_iter().for_each(|read| scan.complete(read.id, Ok(answer(read))));
        any
    };
    std::thread::scope(|scope| {
        for _ in 0..readers {
            scope.spawn(|| while left.load(SeqCst) > 0 {
                if !read() {
                    reading.wait();
                }
            });
        }
        for _ in 0..workers {
            scope.spawn(|| {
                let mut ctx = ExecutionCtx::new(session());
                loop {
                    let progress = scan.step(&mut ctx).unwrap();
                    let read = readers == 0 && read();
                    match progress {
                        Progress::Batch(batch) => assert!(out.lock().insert(batch.sequence, (batch.start, values(&batch))).is_none()),
                        Progress::Idle if !read => stepping.wait(),
                        Progress::Done => break,
                        _ => {}
                    }
                }
                if left.fetch_sub(1, SeqCst) == 1 {
                    (0..readers).for_each(|_| reading.ring());
                }
            });
        }
    });
    let out = out.into_inner();
    assert!(out.keys().copied().eq(0..out.len() as u64), "gaps in {:?}", out.keys());
    assert_eq!(scan.stats().leaves_reopened, 0);
    out.into_values().flat_map(|(_, rows)| rows).collect()
}

#[test]
fn threads_agree_whoever_reads() {
    for round in 0..40 {
        let (ordered, small, readers) = (round % 2 == 0, round % 4 > 1, [0, 1, 0, 3, 1][round % 5]);
        let memory = if small { 20_000 } else { 1 << 30 };
        let filter = Some(and(lt(col("b"), 5), gte(col("a"), 777)));
        let plan = concat((0..40).map(|i| flat(i * 2000, 2000, [1000, 300, 70], round % 3 == 0)).collect());
        let scan = open(plan, Setup { filter, ordered, workers: 4, memory, ..Default::default() });
        let mut rows = threads(&scan, 4, readers, 1 + round % 3);
        if !ordered {
            rows.sort_unstable();
        }
        same(rows, expect(80_000, &[0, 1, 2], |row| row % 10 < 5 && row >= 777));
    }
}

/// A host that has room for one read at a time must hear that there are more.
#[test]
fn reads_left_behind_are_announced() {
    let scan = open(flat(0, 1000, [100; 3], false), Setup { lookahead: Lookahead::Fixed(1 << 30), ..Default::default() });
    let wakes = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let count = Arc::clone(&wakes);
    scan.set_wake(Arc::new(move |wake| { count[usize::from(wake == Wake::Reads)].fetch_add(1, SeqCst); }));
    let mut ctx = ExecutionCtx::new(session());
    while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
    let announced = || wakes[1].swap(0, SeqCst) > 0;
    assert!(announced(), "queued by a step");
    assert!(scan.take_reads(0).is_empty() && !announced(), "a thread without room learns nothing new");
    // Neighbours are read together, so there is one for each column.
    let mut more = true;
    for taken in 0.. {
        let read = scan.take_reads(1);
        assert_eq!(!read.is_empty(), more, "after {taken} reads");
        if !more {
            assert_eq!(taken, 3);
            break;
        }
        more = announced();
    }
    assert_eq!(wakes[0].load(SeqCst), 0, "taking reads wakes no worker that could not step");
}

/// Batches of one group share the leaf of `a`, so workers wait for each other to open it.
#[test]
fn workers_wait_for_a_leaf_that_another_opens() {
    let codec: Arc<dyn ErasedCodec> = Arc::new(Plain { spin: 200, ..Default::default() });
    let group = |g: u64| structure(vec![leaf(&codec, 0, g * 64, 64), pages(&codec, 1, g * 64, 64, 8, false)]);
    for _ in 0..30 {
        let setup = Setup { filter: Some(gte(col("a"), 0)), projection: vec![0, 1], workers: 16, lookahead: Lookahead::Fixed(1 << 20), ..Default::default() };
        let scan = open(concat((0..200).map(group).collect()), setup);
        same(threads(&scan, 16, 0, 8), expect(200 * 64, &[0, 1], |_| true));
    }
}

/// Outcomes are published without the registry lock, between the two looks that a worker takes at
/// its leaves. One leaf is slow and many are open already.
#[test]
fn a_leaf_may_open_while_a_worker_looks() {
    let (rows, wide) = (64 * 100, 100);
    for round in 0..30 {
        let slow: Arc<dyn ErasedCodec> = Arc::new(Plain { spin: 5 + round % 40, ..Default::default() });
        let codec = plain();
        let mut fields = vec![pages(&slow, 0, 0, rows, 64, false)];
        fields.extend((1..wide).map(|field| leaf(&codec, field, 0, rows)));
        let setup = Setup { projection: (0..wide).collect(), workers: 8, lookahead: Lookahead::Fixed(1 << 20), ..Default::default() };
        let scan = open(structure(fields), setup);
        assert_eq!(threads(&scan, 8, 0, 8).len() as u64, rows);
    }
}

/// Four reads ready one task each before any of the workers has answered.
#[test]
fn a_task_wakes_one_worker() {
    let codec = plain();
    let plan = concat((0..4).map(|i| structure(vec![leaf(&codec, 0, i * 1_000_000, 100_000)])).collect());
    let scan = open(plan, Setup { projection: vec![0], workers: 8, lookahead: Lookahead::Fixed(1 << 30), ..Default::default() });
    let wakes = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&wakes);
    scan.set_wake(Arc::new(move |wake| { count.fetch_add(usize::from(wake == Wake::Step), SeqCst); }));
    let mut ctx = ExecutionCtx::new(session());
    while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
    (0..7).for_each(|_| assert!(matches!(scan.step(&mut ctx), Ok(Progress::Idle))));
    let reads = scan.take_reads(8);
    assert_eq!((reads.len(), wakes.swap(0, SeqCst)), (4, 0));
    reads.into_iter().for_each(|read| scan.complete(read.id, Ok(answer(read))));
    assert_eq!(wakes.load(SeqCst), 4);
}

/// Another thread may ring, or use the scan, while one is still in the callback.
#[test]
fn wakes_do_not_wait_for_each_other() {
    let scan = Arc::new(open(flat(0, 1000, [1000; 3], false), Setup::default()));
    let (weak, free) = (Arc::downgrade(&scan), Arc::new(AtomicUsize::new(0)));
    let count = Arc::clone(&free);
    scan.set_wake(Arc::new(move |_| {
        let (scan, (send, heard)) = (weak.upgrade().unwrap(), std::sync::mpsc::channel());
        std::thread::spawn(move || { scan.set_wake(Arc::new(|_| {})); let _ = send.send(()); });
        count.fetch_add(usize::from(heard.recv_timeout(Duration::from_secs(5)).is_ok()), SeqCst);
    }));
    let mut ctx = ExecutionCtx::new(session());
    while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
    assert_eq!(free.load(SeqCst), 1);
}

/// A single read serves two batches. A host may keep only one pending notification.
pub(super) fn merging_host() -> (Arc<Scan>, Arc<BellMutex<bool>>, Read) {
    let plan = concat((0..2).map(|i| structure(vec![leaf(&plain(), 0, i * 8, 8)])).collect());
    let scan = Arc::new(open(plan, Setup { projection: vec![0], workers: 3, ..Default::default() }));
    let pending = Arc::new(BellMutex::default());
    let bell = Arc::clone(&pending);
    scan.set_wake(Arc::new(move |wake| if wake == Wake::Step { *bell.lock() = true }));
    let mut ctx = ExecutionCtx::new(session());
    for _ in 0..3 {
        while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
    }
    let mut reads = scan.take_reads(8);
    assert_eq!(reads.len(), 1);
    (scan, pending, reads.pop().unwrap())
}

#[test]
fn delivery_renews_merged_wakes() {
    let (scan, pending, read) = merging_host();
    scan.complete(read.id, Ok(answer(read)));
    let mut ctx = ExecutionCtx::new(session());
    for _ in 0..2 {
        assert!(std::mem::take(&mut *pending.lock()), "missing wake for batch");
        assert!(matches!(scan.step(&mut ctx), Ok(Progress::Batch(_))));
    }
}

#[test]
fn splitting_the_frontier_announces_the_remainder_once() {
    let groups = concat((0..4).map(|i| structure(vec![leaf(&plain(), 0, i * 32768, 32768)])).collect());
    let input = Need::Bytes(Span { object: METADATA, offset: 0, len: 8 });
    let groups = Arc::new(groups);
    let plan = Plan::unopened(groups.rows, root(1), Cell::new(vec![input], move |_| Ok(Step::Ready(Arc::clone(&groups), 8))));
    let scan = open(plan, Setup { projection: vec![0], workers: 8, lookahead: Lookahead::Fixed(1 << 20), ..Default::default() });
    let wakes = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&wakes);
    scan.set_wake(Arc::new(move |wake| if wake == Wake::Step { count.fetch_add(1, SeqCst); }));
    let mut ctx = ExecutionCtx::new(session());
    for _ in 0..8 {
        while !matches!(scan.step(&mut ctx).unwrap(), Progress::Idle) {}
    }
    for read in scan.take_reads(1) { scan.complete(read.id, Ok(answer(read))) }
    // The metadata, the first remainder, then the remainder left by splitting it.
    for _ in 0..3 {
        assert_eq!(wakes.swap(0, SeqCst), 1);
        assert!(matches!(scan.step(&mut ctx), Ok(Progress::Continue)));
    }
}
