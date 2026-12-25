//! Cost growth. Each test doubles one size and fails if the time grows much faster than it.
#![allow(dead_code)]
#[path = "review/kit.rs"]
mod kit;
use std::sync::Arc;
use std::time::Instant;
use std::sync::atomic::Ordering::Relaxed;

use kit::*;
use scandal::kernel::RowSet;
use scandal_next::condition::{ZoneColumns, ZoneTable};
use scandal_next::plan::*;
use scandal_next::scan::*;
use smallvec::smallvec;
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_mask::Mask;

fn growth(name: &str, sizes: &[u64], mut run: impl FnMut(u64) -> String) -> f64 {
    let mut times = vec![];
    for &n in sizes {
        let start = Instant::now();
        let note = run(n);
        times.push(start.elapsed().as_secs_f64());
        println!("{name} n={n}: {:.1} ms {note}", times.last().unwrap() * 1e3);
    }
    // Exponent over the last doubling.
    let k = times.len();
    (times[k - 1] / times[k - 2]).log2()
}

/// Root statistics decide every second group true and the others false. No I/O at all.
fn groups(n: u64, alternate: bool) -> Plan {
    let codec = Arc::new(Plain::default());
    let children = Children::new(move |i| Ok(Arc::new(structure(10, vec![leaf(&codec, 0, i as u64 * 10, 10)]))));
    let ends: Arc<[u64]> = (1..=n).map(|i| i * 10).collect();
    let mut plan = node(n * 10, root(1), Some(Shape::Concat { row_ends: Arc::clone(&ends), children }));
    let bound = move |i: u64| if alternate && i % 2 == 1 { -5_i64 } else { 5 };
    let column = || Some(PrimitiveArray::from_iter((0..n).map(bound)).into_array());
    let columns = ZoneColumns {
        min: column(), max: column(), null_count: Some(PrimitiveArray::from_iter((0..n).map(|_| 0_u64)).into_array()), nan_count: None,
        min_exact: Mask::new_true(n as usize), max_exact: Mask::new_true(n as usize),
    };
    let table = Cell::ready(ZoneTable::try_new(int(), ends, columns, &mut ctx()).unwrap());
    plan.evidence = vec![zones(vec![(0, table)])];
    plan
}

fn count(scan: &Scan) -> usize {
    let mut c = ctx();
    let mut rows = 0;
    loop {
        match scan.step(&mut c).unwrap() { Progress::Batch(b) => rows += b.array.len(), Progress::Done => return rows, Progress::Idle => panic!("no I/O"), _ => {} }
    }
}

#[test]
fn groups_under_one_table() {
    let sizes = [4_000, 8_000, 16_000, 32_000];
    let even = growth("all groups proven", &sizes, |n| { count(&open(groups(n, false), Setup { filter: Some(gte(0, 0)), projection: vec![], ..Default::default() })).to_string() });
    let odd = growth("every second group proven", &sizes, |n| { count(&open(groups(n, true), Setup { filter: Some(gte(0, 0)), projection: vec![], ..Default::default() })).to_string() });
    assert!(even < 1.5 && odd < 1.5, "exponents {even:.2} {odd:.2}");
}

fn busy(scan: &Scan) -> (f64, u64, u64) {
    let mut c = ctx();
    let (mut batches, mut rows, mut busy) = (0, 0, 0.0);
    loop {
        let start = Instant::now();
        let p = scan.step(&mut c).unwrap();
        busy += start.elapsed().as_secs_f64();
        for r in scan.take_reads(1024) { scan.complete(r.id, Ok(answer(r))) }
        match p { Progress::Batch(b) => { batches += 1; rows += b.array.len() as u64 } Progress::Done => return (busy * 1e3, batches, rows), _ => {} }
    }
}

/// One delete set for the file, one row in 64. The file is not the first of the scan.
#[test]
fn deletes_of_a_large_file() {
    let mut times = vec![];
    for deletes in [false, true] {
        for rows in [1 << 21, 1 << 22, 1 << 23, 1 << 24_u64] {
            let codec = Arc::new(Plain::default());
            let mut plan = structure(rows, vec![pages(&codec, 0, 64, rows, 1 << 14, 0)]);
            if deletes { plan.deletes = Some(Cell::ready(RowSet::from_indices((0..rows / 64).map(|i| i * 64).collect()).unwrap())); }
            let (ms, batches, n) = busy(&open(concat(vec![structure(64, vec![leaf(&codec, 0, 0, 64)]), plan]), Setup { projection: vec![0], ..Default::default() }));
            println!("deletes={deletes} rows={rows}: {ms:.1} ms in step, {batches} batches, {n} rows");
            times.push(ms);
        }
    }
    let extra = |i: usize| times[4 + i] - times[i];
    let e = (extra(3) / extra(2)).log2();
    assert!(e < 1.5, "exponent of the extra time {e:.2}");
}

/// Sixteen thousand rows a page, as writers make them, and page cuts that differ by column.
#[test]
fn batches_of_a_wide_table() {
    let mut worst = u64::MAX;
    for wide in [16_u64, 64, 256] {
        for aligned in [true, false] {
            let (rows, page) = (1 << 17, 1 << 14);
            let codec = Arc::new(Plain::default());
            let fields = (0..wide).map(|f| pages(&codec, f as usize, 0, rows, page, if aligned { 0 } else { 1 + f * (page - 1) / wide })).collect();
            let (ms, batches, n) = busy(&open(structure(rows, fields), Setup { projection: (0..wide as usize).collect(), workers: 8, ..Default::default() }));
            println!("columns={wide} aligned={aligned}: {batches} batches of {} rows, {} decode calls, {ms:.1} ms in step", n / batches, codec.decodes.load(Relaxed));
            worst = worst.min(n / batches);
        }
    }
    assert!(worst >= 1024, "batches of {worst} rows");
}

/// Every column has its own page cuts, 32 pages of 1024 rows.
#[test]
fn columns_with_different_page_cuts() {
    let mut last = 0.0;
    let mut shape = String::new();
    for aligned in [true, false] {
        last = growth(if aligned { "aligned" } else { "staggered" }, &[32, 64, 128, 256], |wide| {
            let rows = 1 << 15;
            let codec = Arc::new(Plain::default());
            let fields = (0..wide).map(|f| pages(&codec, f as usize, 0, rows, 1024, if aligned { 0 } else { 1 + f * 1023 / wide })).collect();
            let scan = open(structure(rows, fields), Setup { projection: (0..wide as usize).collect(), workers: 8, ..Default::default() });
            let mut c = ctx();
            let (mut batches, mut busy) = (0, 0.0);
            loop {
                let start = Instant::now();
                let p = scan.step(&mut c).unwrap();
                busy += start.elapsed().as_secs_f64();
                for r in scan.take_reads(1024) { scan.complete(r.id, Ok(answer(r))) }
                match p { Progress::Batch(_) => batches += 1, Progress::Done => break, _ => {} }
            }
            shape = format!("{batches} batches of {} rows, {} decode calls for {} pages, {:.1} ms in step", rows / batches, codec.decodes.load(Relaxed), wide * 32, busy * 1e3);
            shape.clone()
        });
    }
    assert!(last < 1.5, "exponent {last:.2}, {shape}");
}

/// A chunk with no offset index whose page headers only its own bytes reveal. The only way to get
/// pages is a refinement that takes the chunk as an input.
#[test]
fn a_chunk_that_describes_itself() {
    let codec = Arc::new(Plain::default());
    struct Slice;
    impl Codec for Slice {
        fn open(&self, part: u32, inputs: &Inputs) -> vortex_error::VortexResult<Step<Opened>> {
            let chunk = inputs.value::<Vec<i64>>(0);
            let from = part as usize * 100;
            Ok(Step::Ready(Arc::new(chunk[from..from + 100].to_vec()), 800))
        }
        fn decode(&self, run: &[Piece], c: &mut vortex_array::ExecutionCtx) -> vortex_error::VortexResult<vortex_array::ArrayRef> { Plain::default().decode(run, c) }
    }
    let chunk = |g: u64| {
        let bytes = Cell::new(vec![Need::Bytes(span(2, g * 1000, 1000))], |inputs| {
            let v: Vec<i64> = inputs.bytes(0).chunks_exact(8).map(|v| i64::from_le_bytes(v.try_into().unwrap())).collect();
            Ok(Step::Ready(v, 8000))
        });
        let again = bytes.clone();
        let mut plan = node(1000, int(), None);
        plan.refine = Some(Cell::new(vec![Need::Value(bytes.erase())], move |_| {
            let codec: Arc<dyn Codec> = Arc::new(Slice);
            Ok(Step::Ready(Arc::new(concat((0..10).map(|part| node(100, int(), Some(Shape::Leaf(Leaf {
                part, inputs: smallvec![Need::Value(again.erase())], likely: smallvec![], codec: Arc::clone(&codec) })))).collect())), 8))
        }));
        plan
    };
    let plan = concat((0..20).map(|g| structure(1000, vec![leaf(&codec, 0, g * 1000, 1000), leaf(&codec, 1, 0, 1000), chunk(g)])).collect());
    // Nothing survives the filter, so no chunk of c2 is needed.
    let scan = open(plan, Setup { filter: Some(lt(0, -1)), projection: vec![2], ..Default::default() });
    let (rows, _, reads) = drain(&scan).unwrap();
    assert!(rows.is_empty());
    let read: u64 = reads.iter().filter(|r| r.span.object == 2).map(|r| u64::from(r.span.len)).sum();
    assert_eq!(read, 0, "bytes of an output column read before its filter ran");
}
