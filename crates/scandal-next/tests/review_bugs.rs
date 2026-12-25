//! Review scratch tests. A failing test here demonstrates a defect.
#![allow(dead_code)]
#[path = "review/kit.rs"]
mod kit;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::*};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use kit::*;
use parking_lot::{Condvar, Mutex};
use scandal::kernel::RowSet;
use scandal_next::plan::*;
use scandal_next::scan::*;
use smallvec::smallvec;
use vortex_expr::and;

/// Runs `scan` on real threads. Reads complete on the thread that takes them.
fn threads(scan: &Scan, workers: usize) -> Result<Vec<i64>, String> {
    let signal = Arc::new((Mutex::new(0_u64), Condvar::new()));
    let notify = Arc::clone(&signal);
    scan.set_wake(Arc::new(move || { *notify.0.lock() += 1; notify.1.notify_all(); }));
    let (out, error, stop) = (Mutex::new(vec![]), Mutex::new(None), AtomicBool::new(false));
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                let mut c = ctx();
                while !stop.load(SeqCst) {
                    let seen = *signal.0.lock();
                    let progress = scan.step(&mut c);
                    loop {
                        let reads = scan.take_reads(8);
                        if reads.is_empty() { break }
                        for read in reads { scan.complete(read.id, Ok(answer(read))) }
                    }
                    match progress {
                        Err(e) => { error.lock().get_or_insert(e.to_string()); stop.store(true, SeqCst); }
                        Ok(Progress::Batch(b)) => out.lock().extend(values(&b.array).swap_remove(0)),
                        Ok(Progress::Done) => break,
                        Ok(Progress::Continue) => {}
                        Ok(Progress::Idle) => {
                            let mut now = signal.0.lock();
                            let mut waited = 0;
                            while *now == seen && !stop.load(SeqCst) {
                                if signal.1.wait_for(&mut now, Duration::from_millis(100)).timed_out() { waited += 1 }
                                if waited > 50 { error.lock().get_or_insert("hang".into()); stop.store(true, SeqCst); }
                            }
                        }
                    }
                }
            });
        }
    });
    if let Some(e) = error.into_inner() { return Err(e) }
    let mut out = out.into_inner();
    out.sort_unstable();
    Ok(out)
}

/// Batches of one group share the leaf of c0, so several workers wait for the same open.
#[test]
fn shared_leaf_opened_by_another_worker() {
    let rounds = std::env::var("ROUNDS").map_or(200, |v| v.parse().unwrap());
    let mut errors = std::collections::BTreeMap::new();
    for _ in 0..rounds {
        let codec = Arc::new(Plain { spin: 200, ..Default::default() });
        let groups = 200;
        let plan = concat((0..groups).map(|g| structure(64, vec![leaf(&codec, 0, g * 64, 64), pages(&codec, 1, g * 64, 64, 8, 0)])).collect());
        // c1 is resident at once and never waited for: the filter reads only c0.
        let scan = open(plan, Setup { filter: Some(gte(0, 0)), projection: vec![0, 1], workers: 16, ordered: false, lookahead: Lookahead::Fixed(1 << 20), ..Default::default() });
        match threads(&scan, 16) {
            Ok(rows) => assert_eq!(rows.len() as u64, groups * 64),
            Err(e) => *errors.entry(e).or_insert(0) += 1,
        }
    }
    assert!(errors.is_empty(), "of {rounds} scans: {errors:?}");
}

/// One leaf that is being opened, among many that are open already. `drive` looks twice at every slot
/// under the registry lock, but outcomes are published without it.
#[test]
fn a_leaf_opened_between_the_two_passes_of_drive() {
    let rounds = std::env::var("ROUNDS").map_or(30, |v| v.parse().unwrap());
    let mut errors = std::collections::BTreeMap::new();
    for round in 0..rounds {
        let slow = Arc::new(Plain { spin: 5 + round % 40, ..Default::default() });
        let codec = Arc::new(Plain::default());
        let (rows, wide) = (64 * 400, 200);
        let big: Arc<dyn Codec> = Arc::<Plain>::clone(&codec);
        let cut = |i: u64| Leaf { part: 0, inputs: smallvec![Need::Bytes(Span { object: 1, offset: i << 20, len: 300_000 })], likely: smallvec![], codec: Arc::clone(&big) };
        let cuts = concat((0..rows / 8).map(|i| node(8, int(), Some(Shape::Leaf(cut(i))))).collect());
        let mut fields = vec![pages(&slow, 0, 0, rows, 64, 0), cuts];
        fields.extend((2..wide).map(|f| leaf(&codec, f, 0, rows)));
        let mut projection = vec![0];
        projection.extend(2..wide);
        // c1 only cuts the batches. It is demanded by a condition that evidence proves.
        let mut plan = structure(rows, fields);
        plan.evidence = vec![zones(vec![(1, Cell::ready(table(1, 0, vec![rows])))])];
        let scan = open(plan, Setup { filter: Some(gte(1, 0)), projection, workers: 8, ordered: false, lookahead: Lookahead::Fixed(1 << 20), memory: 1 << 40, ..Default::default() });
        match threads(&scan, 8) {
            Ok(out) => assert_eq!(out.len() as u64, rows),
            Err(e) => *errors.entry(e).or_insert(0) += 1,
        }
    }
    assert!(errors.is_empty(), "of {rounds} scans: {errors:?}");
}

/// c0 has resident statistics that exclude all but one group. c1 has some that cost a large read.
#[test]
fn resident_evidence_applies_although_other_evidence_is_not_worth_reading() {
    let codec = Arc::new(Plain::default());
    let group = |g: u64| {
        let mut plan = structure(1000, vec![leaf(&codec, 0, g * 1000, 1000), leaf(&codec, 1, g * 1000, 1000)]);
        let costly = Cell::new(vec![Need::Bytes(Span { object: 7, offset: g << 24, len: 1 << 20 })], move |_| Ok(Step::Ready(table(1, g * 1000, vec![1000]), 8)));
        plan.evidence = vec![zones(vec![(0, Cell::ready(table(0, g * 1000, vec![1000]))), (1, costly)])];
        plan
    };
    let filter = and(lt(0, 1000), lt(1, 5));
    let scan = open(concat((0..50).map(group).collect()), Setup { filter: Some(filter), projection: vec![0], ..Default::default() });
    let (rows, _, reads) = drain(&scan).unwrap();
    assert_eq!(rows.len(), 500);
    let data: u64 = reads.iter().filter(|r| r.span.object < 2).map(|r| u64::from(r.span.len)).sum();
    assert!(data <= 16_000, "read {data} bytes of data, one group is 16000");
}

/// The filter column is proven true above the struct and not projected, so nothing of it is needed.
#[test]
fn a_column_whose_condition_is_proven_is_not_opened() {
    let codec = Arc::new(Plain::default());
    let inner = Arc::clone(&codec);
    let mut unopened = node(1000, int(), None);
    unopened.refine = Some(Cell::new(vec![Need::Bytes(Span { object: 7, offset: 0, len: 4096 })], move |_| {
        Ok(Step::Ready(Arc::new(leaf(&inner, 0, 0, 1000)), 8))
    }));
    let mut plan = structure(1000, vec![unopened, leaf(&codec, 1, 0, 1000)]);
    plan.evidence = vec![zones(vec![(0, Cell::ready(table(0, 0, vec![1000])))])];
    let scan = open(plan, Setup { filter: Some(gte(0, 0)), projection: vec![1], ..Default::default() });
    let (rows, _, reads) = drain(&scan).unwrap();
    assert_eq!(rows.len(), 1000);
    assert_eq!(touching(&reads, 7, 0..4096), 0, "metadata of a column that nobody needs was read");
}

/// All rows are deleted, and the deletes are resident.
#[test]
fn resident_deletes_avoid_reads() {
    let codec = Arc::new(Plain::default());
    let mut plan = structure(1000, vec![pages(&codec, 0, 0, 1000, 100, 0)]);
    plan.deletes = Some(Cell::ready(RowSet::from_range(0..900)));
    let (rows, _, reads) = drain(&open(plan, Setup::default())).unwrap();
    assert_eq!(rows, (900..1000).collect::<Vec<_>>());
    let bytes: u32 = reads.iter().map(|r| r.span.len).sum();
    assert!(bytes <= 800, "read {bytes} bytes, one page of 800 survives");
}

#[test]
fn deletes_on_a_field_are_applied_or_refused() {
    let codec = Arc::new(Plain::default());
    let mut field = leaf(&codec, 0, 0, 100);
    field.deletes = Some(Cell::ready(RowSet::from_range(0..50)));
    match drain(&open(structure(100, vec![field]), Setup::default())) {
        Ok((rows, ..)) => assert_eq!(rows.len(), 50, "deletes were ignored silently"),
        Err(_) => {}
    }
}

/// A field with fewer rows than its struct, as from a corrupt footer.
#[test]
fn a_short_field_is_an_error() {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let codec = Arc::new(Plain::default());
        let plan = structure(100, vec![leaf(&codec, 0, 0, 100), leaf(&codec, 1, 0, 60)]);
        let _ = tx.send(drain(&open(plan, Setup { projection: vec![0, 1], ..Default::default() })).map(|r| r.0.len()).map_err(|e| e.to_string()));
    });
    match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(result) => assert!(result.is_err(), "{result:?}"),
        Err(e) => panic!("no answer: {e}"),
    }
}

/// Opened leaves are 50 times their input. Workers explore on input sizes.
#[test]
fn memory_limit_holds_for_compressed_pages() {
    let codec = Arc::new(Plain { inflate: 50, ..Default::default() });
    // One page of c0 spans the group, so opened leaves stay for many batches.
    let plan = concat((0..200).map(|g| structure(800, vec![leaf(&codec, 0, g * 800, 800), pages(&codec, 1, g * 800, 800, 100, 0)])).collect());
    let memory = 2_000_000;
    let scan = open(plan, Setup { projection: vec![0, 1], workers: 8, ordered: true, memory, lookahead: Lookahead::Fixed(1 << 30), ..Default::default() });
    // Eight workers whose steps interleave, and a device that answers in reverse order.
    let mut c = ctx();
    let mut done = false;
    while !done {
        for _ in 0..8 { if let Progress::Done = scan.step(&mut c).unwrap() { done = true } }
        let mut reads = scan.take_reads(1024);
        reads.reverse();
        for read in reads { scan.complete(read.id, Ok(answer(read))) }
    }
    let stats = scan.stats();
    let task = 800 * 8 * 50 * 2;
    assert!(stats.peak_bytes <= memory + task, "peak {} for a limit of {memory} and a task of {task}", stats.peak_bytes);
}

/// Values of cells are not counted: a dictionary for every group.
#[test]
fn memory_limit_counts_cells() {
    struct Dict(Arc<AtomicUsize>, usize);
    impl Drop for Dict { fn drop(&mut self) { self.0.fetch_sub(self.1, SeqCst); } }
    struct WithDict(Arc<Plain>);
    impl Codec for WithDict {
        fn open(&self, part: u32, inputs: &Inputs) -> vortex_error::VortexResult<Step<Opened>> { self.0.open(part, inputs) }
        fn decode(&self, run: &[Piece], c: &mut vortex_array::ExecutionCtx) -> vortex_error::VortexResult<vortex_array::ArrayRef> { self.0.decode(run, c) }
    }
    let (live, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let codec: Arc<dyn Codec> = Arc::new(WithDict(Arc::new(Plain::default())));
    let weight = 1 << 20;
    let group = |g: u64| {
        let (live, peak) = (Arc::clone(&live), Arc::clone(&peak));
        let dict = Cell::new(vec![Need::Bytes(Span { object: 7, offset: g << 10, len: 512 })], move |_| {
            peak.fetch_max(live.fetch_add(weight, SeqCst) + weight, SeqCst);
            Ok(Step::Ready(Dict(Arc::clone(&live), weight), weight))
        });
        let shape = Shape::Leaf(Leaf { part: 0, inputs: smallvec![Need::Bytes(span(0, g * 100, 100)), Need::Value(dict.erase())], likely: smallvec![], codec: Arc::clone(&codec) });
        structure(100, vec![node(100, int(), Some(shape))])
    };
    let memory = 4 << 20;
    let scan = open(concat((0..300).map(group).collect()), Setup { memory, workers: 4, ..Default::default() });
    drain(&scan).unwrap();
    let peak = peak.load(SeqCst);
    assert!(peak <= 2 * memory, "{} MiB of dictionaries alive under a limit of {} MiB, stats report a peak of {} bytes", peak >> 20, memory >> 20, scan.stats().peak_bytes);
}

/// A codec panic unwinds one worker. The others must not wait for ever.
#[test]
fn a_panicking_codec_does_not_strand_other_workers() {
    let codec = Arc::new(Plain { panic_at: Some(10), ..Default::default() });
    let scan = open(structure(100, vec![leaf(&codec, 0, 0, 100)]), Setup { workers: 2, ..Default::default() });
    let mut c = ctx();
    for _ in 0..1000 {
        for read in scan.take_reads(8) { scan.complete(read.id, Ok(answer(read))) }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scan.step(&mut c))) {
            Err(_) => {
                // The second worker.
                let next = scan.step(&mut c);
                assert!(!matches!(next, Ok(Progress::Idle)), "Idle, and nothing will ever wake it");
                return;
            }
            Ok(p) => { p.unwrap(); }
        }
    }
    panic!("no panic");
}

/// The host has room for exactly the reads it is given, then asks again and gets none.
#[test]
fn a_full_take_still_wakes_idle_workers() {
    let codec = Arc::new(Plain::default());
    let plan = || structure(1 << 20, vec![pages(&codec, 0, 0, 1 << 20, 1 << 10, 0)]);
    let woken = |max: usize| {
        let scan = open(plan(), Setup::default());
        let count = Arc::new(AtomicI64::new(0));
        let n = Arc::clone(&count);
        scan.set_wake(Arc::new(move || { n.fetch_add(1, SeqCst); }));
        let mut c = ctx();
        while !matches!(scan.step(&mut c).unwrap(), Progress::Idle) {}
        let mut taken = 0;
        loop { let r = scan.take_reads(max); if r.is_empty() { break } taken += r.len() }
        (taken, count.load(SeqCst))
    };
    let (roomy, exact) = (woken(1024), woken(1));
    assert_eq!(roomy.1, exact.1, "reads and wakes: {roomy:?} when asked for many, {exact:?} when asked one at a time");
}

/// Zones of a fixed length, whose last one ends past its chunk. The first use clips them.
#[test]
fn a_recheck_stays_within_its_node() {
    use scandal_next::condition::{Conditions, Zone, ZoneTable};
    use vortex_array::scalar_fn::builtin::operators::CompareOperator;
    let codec = Arc::new(Plain::default());
    let zone = |min: i64, max: i64| Zone { min: Some(min.into()), max: Some(max.into()), null_count: Some(0), min_exact: true, max_exact: true, ..Default::default() };
    // Rows 0..100 of the chunk hold -2..=-101, and rows past its end say 500.
    let long = ZoneTable::from_zones(int(), vec![100, 200].into(), &[zone(-101, -2), zone(500, 500)], &mut ctx()).unwrap();
    let mut first = leaf(&codec, 2, 0, 100);
    first.evidence = vec![zones(vec![(2, Cell::ready(long))])];
    // c0 is one leaf over both chunks, so one batch covers both.
    let plan = structure(200, vec![leaf(&codec, 0, 0, 200), leaf(&codec, 1, 0, 200), concat(vec![first, leaf(&codec, 2, 100, 100)])]);
    let bound = Arc::new(AtomicI64::new(1000));
    let live = Arc::clone(&bound);
    let filter = vortex_functions::expr::dynamic(CompareOperator::Lt, move || Some(live.load(SeqCst).into()), int(), true, vortex_expr::col("c2")).bind(&root(3)).unwrap();
    let conditions = Arc::new(Conditions::compile(&root(3), Some(&filter), &session()).unwrap());
    let query = Query { conditions, projection: vec![scandal::plan::FieldOrdinal(0), scandal::plan::FieldOrdinal(2)], ordered: true, limit: None };
    let scan = Scan::open(Arc::new(plan), query, Config { workers: 1, memory: 1 << 30, lookahead: Lookahead::Adaptive, clock: Arc::new(|| 0), retainer: None, link: None }).unwrap();
    let mut c = ctx();
    while !matches!(scan.step(&mut c).unwrap(), Progress::Idle) {}
    // Every value is negative, so this excludes nothing.
    bound.store(100, SeqCst);
    let (rows, ..) = drain(&scan).unwrap();
    assert_eq!(rows.len(), 200, "rows lost although all are below the bound");
}
