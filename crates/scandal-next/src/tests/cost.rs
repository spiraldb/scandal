//! Costs that must follow the work, and the memory limit.

use std::time::Instant;

use super::*;

/// Doubles a size and returns the exponent by which the time grows, from the best of a few runs.
fn growth(size: u64, run: impl Fn(u64)) -> f64 {
    let time = |n: u64| (0..3).map(|_| { let start = Instant::now(); run(n); start.elapsed().as_secs_f64() }).fold(f64::MAX, f64::min);
    let (small, large) = (time(size), time(size * 4));
    println!("{size}: {:.1} ms, {}: {:.1} ms", small * 1e3, size * 4, large * 1e3);
    (large / small).log2() / 2.0
}

fn count(scan: &Scan) -> (u64, u64) {
    let mut ctx = ExecutionCtx::new(session());
    let (mut rows, mut batches) = (0, 0);
    loop {
        let progress = scan.step(&mut ctx).unwrap();
        for read in scan.take_reads(1024) {
            scan.complete(read.id, Ok(answer(read)));
        }
        match progress {
            Progress::Batch(batch) => { rows += batch.array.len() as u64; batches += 1 }
            Progress::Done => return (rows, batches),
            _ => {}
        }
    }
}

/// One table over all groups decides every second one true and the others false.
#[test]
fn groups_under_one_table_cost_the_same_each() {
    let run = |n: u64| {
        let codec = plain();
        let ends: Arc<[u64]> = (1..=n).map(|i| i * 10).collect();
        let stats: Vec<_> = (0..n).map(|i| if i % 2 == 0 { zone(5, 5) } else { zone(-5, -5) }).collect();
        let table = ZoneTable::from_zones(int(), Arc::clone(&ends), &stats, &mut ExecutionCtx::new(session())).unwrap();
        let children = Children::new(move |i| Ok(Arc::new(structure(vec![leaf(&codec, 0, i as u64 * 10, 10)]))));
        let mut plan = node(n * 10, root(1), Some(Shape::Concat { row_ends: ends, children }));
        plan.evidence = evidence(vec![(0, Cell::ready(table))]);
        assert_eq!(count(&open(plan, Setup { filter: Some(gte(col("a"), 0)), projection: vec![], ..Default::default() })).0, n * 5);
    };
    let exponent = growth(4_000, run);
    assert!(exponent < 1.4, "{exponent:.2}");
}

/// One delete set for a file that is not the first of the scan.
#[test]
fn deletes_of_a_large_file_cost_the_same_per_row() {
    let run = |rows: u64| {
        let codec = plain();
        let mut plan = structure(vec![staggered(&codec, 0, 64, rows, 1 << 12, 1 << 12)]);
        plan.deletes = Some(Cell::ready(RowSet::from_indices((0..rows / 64).map(|i| i * 64).collect()).unwrap()));
        let plan = concat(vec![structure(vec![leaf(&codec, 0, 0, 64)]), plan]);
        // Small batches, or the cost of each would hide the cost of cutting it.
        let setup = Setup { projection: vec![], filter: Some(gte(col("a"), 0)), ..Default::default() };
        assert_eq!(count(&open(plan, setup)).0, 64 + rows - rows / 64);
    };
    let exponent = growth(1 << 18, run);
    assert!(exponent < 1.4, "{exponent:.2}");
}

/// Sixteen thousand rows a page, and 256 columns that all cut elsewhere.
#[test]
fn staggered_pages_do_not_make_slivers() {
    let (rows, page, wide) = (1 << 16, 1 << 14, 256);
    let codec = plain();
    let fields = (0..wide).map(|field| staggered(&codec, field as usize, 0, rows, 1 + field * (page - 1) / wide, page)).collect();
    let (all, batches) = count(&open(structure(fields), Setup { projection: (0..wide as usize).collect(), workers: 8, ..Default::default() }));
    assert_eq!(all, rows);
    assert!(rows / batches >= 1024, "{batches} batches");
}

/// A million rows a leaf, which is read and opened once however many batches share it.
#[test]
fn a_large_leaf_is_divided_between_batches() {
    let rows = 1 << 20;
    let scan = open(structure(vec![leaf(&plain(), 0, 0, rows), leaf(&plain(), 1, 0, rows)]), Setup { projection: vec![0, 1], ..Default::default() });
    let (all, batches) = count(&scan);
    let stats = scan.stats();
    assert_eq!((all, stats.leaves_opened, stats.leaves_reopened, stats.reads), (rows, 2, 0, 2));
    assert!((8..64).contains(&batches), "{batches} batches");
}

/// Opened leaves are 50 times their input, and one leaf of `a` spans its group. Steps of eight
/// workers interleave, and the device answers in reverse order.
#[test]
fn memory_limit_holds_for_compressed_pages() {
    let codec: Arc<dyn Codec> = Arc::new(Plain { inflate: 50, ..Default::default() });
    let group = |g: u64| structure(vec![leaf(&codec, 0, g * 800, 800), pages(&codec, 1, g * 800, 800, 100, false)]);
    let memory = 2_000_000;
    let setup = Setup { projection: vec![0, 1], workers: 8, memory, lookahead: Lookahead::Fixed(1 << 30), ..Default::default() };
    let scan = open(concat((0..200).map(group).collect()), setup);
    let mut ctx = ExecutionCtx::new(session());
    while (0..8).all(|_| !matches!(scan.step(&mut ctx).unwrap(), Progress::Done)) {
        for read in scan.take_reads(1024).into_iter().rev() {
            scan.complete(read.id, Ok(answer(read)));
        }
    }
    let task = 800 * 8 * 50 * 2;
    assert!(scan.stats().peak_bytes <= memory + task, "{:?}", scan.stats());
}

/// Every group has a dictionary that nobody needs once its batches are done.
#[test]
fn memory_limit_counts_shared_values() {
    struct Dictionary(Arc<AtomicUsize>);
    impl Drop for Dictionary { fn drop(&mut self) { self.0.fetch_sub(1, SeqCst); } }
    let (live, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let codec = plain();
    let weight = 1 << 20;
    let group = |g: u64| {
        let (live, peak) = (Arc::clone(&live), Arc::clone(&peak));
        let dictionary = Cell::new(vec![Need::Bytes(Span { object: METADATA, offset: g << 10, len: 512 })], move |_| {
            peak.fetch_max(live.fetch_add(1, SeqCst) + 1, SeqCst);
            Ok(Step::Ready(Dictionary(Arc::clone(&live)), weight))
        });
        let inputs = smallvec![Need::Bytes(span(0, g * 100, 100)), Need::Value(dictionary.erase())];
        structure(vec![node(100, int(), Some(Shape::Leaf(Leaf { part: 0, inputs, likely: smallvec![], codec: Arc::clone(&codec) })))])
    };
    let scan = open(concat((0..300).map(group).collect()), Setup { projection: vec![0], memory: 4 * weight, workers: 4, ..Default::default() });
    same(run(&scan), expect(300 * 100, &[0], |_| true));
    let peak = peak.load(SeqCst);
    assert!(peak <= 8, "{peak} dictionaries at once, and 4 fit: {:?}", scan.stats());
}
