//! Costs of a directory: ranges of rows 2^40 apart must cost what they hold, not what they span, and
//! files what each of them holds.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::kernel::RowSet;
use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::{
    Cell as Shared, Children, Codec, Directory, Evidence, Opening, Plan, Run as Pieces, Span, Step,
};
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{col, compare_with_mode, lit};
use vortex_mask::Mask;

struct Counting;

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    /// Now, and at most.
    static LIVE: Cell<(isize, isize)> = const { Cell::new((0, 0)) };
}

fn live(change: isize) {
    let _ = LIVE.try_with(|live| {
        let (now, most) = live.get();
        live.set((now + change, most.max(now + change)));
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATED.try_with(|sum| sum.set(sum.get() + layout.size()));
        live(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        live(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const FILES: u64 = 200;
const ROWS: u64 = 512;

/// The same rows of every file, with the files `stride` apart.
fn spread(stride: u64, rows: impl Fn(u64) -> bool) -> Vec<u64> {
    (0..FILES)
        .flat_map(|file| (0..ROWS).map(move |row| (file, row)))
        .filter(|(_, row)| rows(*row))
        .map(|(file, row)| file * stride + row)
        .collect()
}

/// By representation: one range a file, few points, and many points.
fn sets(stride: u64) -> Vec<(&'static str, RowSet)> {
    vec![
        (
            "runs",
            RowSet::from_ranges((0..FILES).map(|file| file * stride..file * stride + ROWS)),
        ),
        (
            "points",
            RowSet::from_indices(spread(stride, |row| row % 256 == 7)).unwrap(),
        ),
        (
            "many points",
            RowSet::from_indices(spread(stride, |row| row % 3 == 0)).unwrap(),
        ),
    ]
}

/// Nanoseconds this thread has run, which other work on the machine disturbs less than the time of day.
fn running() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/schedstat").expect("Linux");
    stat.split_whitespace().next().unwrap().parse().unwrap()
}

/// Bytes allocated, and the least time of a few runs.
fn cost(run: &dyn Fn() -> u64) -> (u64, usize, f64) {
    let before = ALLOCATED.get();
    let answer = run();
    let bytes = ALLOCATED.get() - before;
    let time = (0..3)
        .map(|_| {
            let start = running();
            std::hint::black_box(run());
            (running() - start) as f64
        })
        .fold(f64::MAX, f64::min);
    (answer, bytes, time)
}

#[test]
fn row_sets_cost_by_ranges_and_not_by_span() {
    // Too far apart for one bitmap, and more rows in a range than a bitmap of the points could hold, so
    // the representations are the same as at the stride.
    const NEAR: u64 = 1 << 23;
    let measure = |stride: u64| {
        let mut out = vec![];
        let mut add = |name: String, run: &dyn Fn() -> u64| out.push((name, cost(run)));
        let sets = sets(stride);
        let whole = RowSet::from_range(0..FILES * stride);
        let one = 100 * stride..101 * stride;
        for (a, left) in &sets {
            add(format!("shift {a}"), &|| {
                left.shifted_forward(stride).unwrap().len()
            });
            add(format!("clip {a} to a file"), &|| {
                left.intersect(&RowSet::from_range(one.clone())).len()
            });
            add(format!("take {a} from all addresses"), &|| {
                whole.difference(left).to_runs_vec().len() as u64
            });
            add(format!("mask of {a}"), &|| {
                (0..FILES)
                    .filter_map(|file| left.slice_to_mask(file * stride..file * stride + ROWS))
                    .map(|mask| mask.true_count() as u64)
                    .sum()
            });
            let mask = Mask::from_iter((0..left.len()).map(|rank| rank % 5 != 0));
            add(format!("rank {a}"), &|| {
                left.try_intersect_by_rank(&mask).unwrap().len()
            });
            for (b, right) in &sets {
                add(format!("{a} and {b}"), &|| left.intersect(right).len());
                add(format!("{a} or {b}"), &|| left.union(right).len());
                add(format!("{a} without {b}"), &|| left.difference(right).len());
            }
            add(format!("{a} or a file"), &|| {
                left.union(&RowSet::from_range(one.clone())).len() % stride
            });
            add(format!("{a} without a file"), &|| {
                left.difference(&RowSet::from_range(one.clone())).len()
            });
        }
        out
    };
    let mut worst = (0.0, 0.0);
    for ((name, near), (_, far)) in measure(NEAR).into_iter().zip(measure(Directory::STRIDE)) {
        assert_eq!(near.0 % NEAR, far.0 % NEAR, "{name}");
        let (bytes, time) = (
            (far.1 + 4096) as f64 / (near.1 + 4096) as f64,
            far.2 / near.2.max(1e5),
        );
        println!(
            "{name:<40} {:>10} bytes allocated, {bytes:.2} times the near one, {time:.1} times the time",
            far.1
        );
        worst = (f64::max(worst.0, bytes), f64::max(worst.1, time));
    }
    // By span the factor would be 2^17.
    assert!(worst.0 < 4.0 && worst.1 < 20.0, "{worst:?}");
}

struct Numbers;

impl Codec for Numbers {
    type Inputs = Span;
    type Opened = ByteBuffer;
    fn dtype(&self) -> DType {
        DType::Primitive(PType::I64, Nullability::NonNullable)
    }
    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(bytes.clone(), 80))
    }
    fn decode(
        &self,
        run: Pieces<'_, Self::Opened>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let values = run.iter().flat_map(|piece| {
            let value = i64::from(piece.opened[0]);
            std::iter::repeat_n(value, piece.mask.true_count())
        });
        Ok(PrimitiveArray::from_iter(values.collect::<Vec<_>>()).into_array())
    }
}

struct Run {
    built: u64,
    rows: u64,
    footers: u64,
    reads: u64,
    time: f64,
    construction: isize,
    scan: isize,
    peak: isize,
}

/// Ten rows a file. The device answers whatever is asked for between two steps.
fn directory(
    files: usize,
    ordered: bool,
    limit: Option<u64>,
    filter: Option<i64>,
    catalog: bool,
) -> Run {
    let session = scandal_next::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let baseline = LIVE.get().0;
    LIVE.set((baseline, baseline));
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = DType::Struct(
        StructFields::new(FieldNames::from(["a"]), vec![int.clone()]),
        Nullability::NonNullable,
    );
    let footers = Arc::new(AtomicU64::new(0));
    let codec = Arc::new(Numbers);
    let built = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&built);
    let parsed = Arc::clone(&footers);
    let dtype = root.clone();
    let mut plan = Directory::lazy(root.clone(), files, move |file| {
        count.fetch_add(1, Relaxed);
        let object = file as u32;
        let (root, footers, codec) = (dtype.clone(), Arc::clone(&parsed), Arc::clone(&codec));
        Shared::read(
            Span {
                object,
                offset: 1 << 20,
                len: 1000,
            },
            move |_| {
                footers.fetch_add(1, Relaxed);
                let leaf = codec.leaf(
                    0,
                    Span {
                        object,
                        offset: 0,
                        len: 80,
                    },
                );
                let leaf = Arc::new(Plan::leaf(10, leaf));
                Ok(Step::Ready(
                    Arc::new(
                        Plan::structure(10, root.clone(), Children::resident(vec![leaf]), None)
                            .unwrap(),
                    ),
                    1000,
                ))
            },
        )
    });
    if catalog {
        // Every second file may match.
        let zones: Vec<_> = (0..files as i64)
            .map(|file| Zone {
                min: Some((file % 2).into()),
                upper: Some(InclusiveUpper((file % 2).into())),
                null_count: Some(0),
                ..Default::default()
            })
            .collect();
        let table = Shared::ready(
            ZoneTable::from_zones(int, Directory::row_ends(files), &zones, &mut ctx).unwrap(),
        );
        plan = plan.with_evidence(Evidence::Zones(Arc::new(move |_| Some(table.clone()))));
    }
    let (resident, high) = LIVE.get();
    LIVE.set((resident, resident));
    let filter = filter.map(|value| {
        compare_with_mode(
            CompareOperator::Eq,
            CompareMode::TOTAL_ORDER,
            col("a"),
            lit(value),
        )
        .bind(&root)
        .unwrap()
    });
    let query = Query {
        rows: None,
        filter,
        emit: scandal_next::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])
            .unwrap(),
        ordered,
        wanted: limit.map_or(Wanted::All, Wanted::First),
    };
    let (start, before) = (Instant::now(), running());
    let now = || start.elapsed().as_nanos() as u64;
    let scan = Scan::open(
        Arc::new(plan),
        query,
        Config {
            memory: 1 << 20,
            ..Config::new(session)
        },
    )
    .unwrap();
    // One of eight, and the others never step.
    let mut workers: Vec<_> = (0..8).map(|_| scan.worker()).collect();
    let mut rows = 0;
    loop {
        let action = workers[0].step(now).unwrap();
        if matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(now())
        {
            let bytes = ByteBuffer::from(vec![
                (read.span().object % 2) as u8;
                read.span().len as usize
            ]);
            read.complete(now(), Ok(bytes));
            continue;
        }
        match action {
            Progress::Output(batch) => rows += batch.array.len() as u64,
            Progress::Done => break,
            _ => {}
        }
    }
    Run {
        built: built.load(Relaxed),
        rows,
        footers: footers.load(Relaxed),
        reads: scan.stats().reads,
        time: (running() - before) as f64,
        construction: high - baseline,
        scan: LIVE.get().1 - resident,
        peak: high.max(LIVE.get().1) - baseline,
    }
}

/// `FILES` is the number of files, and 100,000 take minutes without optimization.
#[test]
fn a_file_costs_the_same_among_many() {
    let few = std::env::var("FILES").map_or(20_000, |files| files.parse().expect("FILES")) / 10;
    let cases = [
        ("unordered", false, None, None, false),
        ("ordered", true, None, None, false),
        (
            "ordered limit that is not met",
            true,
            Some(10),
            Some(5),
            false,
        ),
        (
            "unordered limit that is not met",
            false,
            Some(10),
            Some(5),
            false,
        ),
        ("statistics of files", false, None, Some(1), true),
    ];
    for (name, ordered, limit, filter, catalog) in cases {
        let run = |files: usize| {
            let run = (0..2)
                .map(|_| directory(files, ordered, limit, filter, catalog))
                .min_by(|a, b| a.time.total_cmp(&b.time))
                .unwrap();
            let opened = if catalog {
                (1..files).step_by(2).count()
            } else {
                files
            } as u64;
            assert_eq!(
                (run.rows, run.footers),
                (if limit.is_some() { 0 } else { opened * 10 }, opened),
                "{name}"
            );
            run
        };
        let (small, large) = (run(few), run(few * 10));
        println!(
            "{name}: construction {}, scan +{}, combined peak {} bytes",
            large.construction, large.scan, large.peak
        );
        let exponent = (large.time / small.time).log10();
        println!(
            "{name}: time grows by files^{exponent:.2}, {} reads, {} KB live at most, {} KB for a tenth of the files",
            large.reads,
            large.peak >> 10,
            small.peak >> 10
        );
        assert!(exponent < 1.4, "{name}: {exponent:.2}");
        // A table entry for each cell, and what the memory limit allows.
        assert!(
            large.peak < 600 * 10 * few as isize + (8 << 20),
            "{name}: {} bytes",
            large.peak
        );
    }
}

#[test]
fn catalog_matches_decoded_files() {
    let decoded = directory(2, true, None, Some(1), false);
    let pruned = directory(2, true, None, Some(1), true);
    assert_eq!(decoded.rows, pruned.rows);
    assert_eq!(decoded.rows, 10);
}

#[test]
fn prefix_counts_directory_storage() {
    let files = 100_000;
    let run = directory(files, true, Some(1), None, false);
    assert_eq!(run.rows, 1);
    println!(
        "prefix: construction {}, scan +{}, combined peak {} bytes, {} cells, {} reads",
        run.construction, run.scan, run.peak, run.built, run.reads
    );
    assert!(run.construction >= (files * 8) as isize, "{}", run.peak);
}

#[test]
fn prefix_builds_only_visited_footers() {
    let run = directory(1000, true, Some(1), None, false);
    assert!(run.built < 1000, "{}", run.built);
}
