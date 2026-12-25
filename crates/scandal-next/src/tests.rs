//! The loop over a tiny in-memory plan whose reads are answered at once.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering::*};

use parking_lot::{Condvar, Mutex};
use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use smallvec::smallvec;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{Expression, and, binary, col, compare_with_mode, lit};
use vortex_functions::expr::dynamic;
use vortex_session::VortexSession;

use crate::condition::{Conditions, Zone, ZoneTable};
use crate::plan::*;
use crate::scan::*;

const NAMES: [&str; 3] = ["a", "b", "c"];
type Values = fn(u64) -> i64;
const VALUES: [Values; 3] = [|row| row as i64, |row| (row % 10) as i64, |row| -(row as i64)];

fn root() -> DType {
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    DType::Struct(StructFields::new(NAMES.into(), vec![int; 3]), Nullability::NonNullable)
}

fn int() -> DType { DType::Primitive(PType::I64, Nullability::NonNullable) }

/// Object `field` holds the values of a column, eight bytes each.
struct Plain;

impl Codec for Plain {
    fn open(&self, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let values: Vec<i64> = inputs.bytes(0).chunks_exact(8).map(|v| i64::from_le_bytes(v.try_into().unwrap())).collect();
        let weight = values.len() * 8;
        Ok(Step::Ready(Arc::new(values), weight))
    }
    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = vec![];
        for piece in run {
            let values = piece.opened.downcast_ref::<Vec<i64>>().unwrap();
            let rows = piece.rows.start as usize..piece.rows.end as usize;
            out.extend(values[rows].iter().zip(piece.mask.iter()).filter(|(_, keep)| *keep).map(|(v, _)| *v));
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}

fn span(field: usize, start: u64, rows: u64) -> Span { Span { object: field as u32, offset: start * 8, len: (rows * 8) as u32 } }

fn node(rows: u64, dtype: DType, shape: Option<Shape>) -> Plan {
    Plan { rows, dtype, shape, evidence: vec![], refine: None, deletes: None }
}

fn leaf(codec: &Arc<dyn Codec>, field: usize, start: u64, rows: u64) -> Plan {
    let shape = Leaf { part: 0, inputs: smallvec![Need::Bytes(span(field, start, rows))], likely: smallvec![], codec: Arc::clone(codec) };
    node(rows, int(), Some(Shape::Leaf(shape)))
}

fn zones(field: usize, start: u64, rows: u64, page: u64) -> ZoneTable {
    let mut ctx = ExecutionCtx::new(session());
    let ends: Vec<u64> = (1..=rows.div_ceil(page)).map(|i| (i * page).min(rows)).collect();
    let mut from = 0;
    let stats: Vec<_> = ends.iter().map(|&end| {
        let values = (std::mem::replace(&mut from, end)..end).map(|row| VALUES[field](start + row));
        Zone {
            min: Some(values.clone().min().unwrap().into()),
            max: Some(values.max().unwrap().into()),
            null_count: Some(0),
            min_exact: true,
            max_exact: true,
            ..Default::default()
        }
    }).collect();
    ZoneTable::from_zones(int(), ends.into(), &stats, &mut ctx).unwrap()
}

fn pages(codec: &Arc<dyn Codec>, field: usize, start: u64, rows: u64, page: u64, zoned: bool) -> Plan {
    let ends: Vec<u64> = (1..=rows.div_ceil(page)).map(|i| (i * page).min(rows)).collect();
    let codec = Arc::clone(codec);
    let children = Children::new(move |i| {
        let from = i as u64 * page;
        Ok(Arc::new(leaf(&codec, field, start + from, page.min(rows - from))))
    });
    let mut plan = node(rows, int(), Some(Shape::Concat { row_ends: ends.into(), children }));
    if zoned {
        let cell = Cell::ready(zones(field, start, rows, page));
        plan.evidence = vec![Evidence::Zones(Arc::new(move |f| (f.0 == field).then(|| cell.clone())))];
    }
    plan
}

/// One struct with a page size for each column.
fn flat(start: u64, rows: u64, page: [u64; 3], zoned: bool) -> Plan {
    let codec: Arc<dyn Codec> = Arc::new(Plain);
    let fields = (0..3).map(|field| Arc::new(pages(&codec, field, start, rows, page[field], zoned))).collect();
    node(rows, root(), Some(Shape::Struct { fields: Children::resident(fields) }))
}

fn groups(plans: Vec<Plan>) -> Plan {
    let mut end = 0;
    let row_ends: Vec<u64> = plans.iter().map(|plan| { end += plan.rows; end }).collect();
    node(end, root(), Some(Shape::Concat { row_ends: row_ends.into(), children: Children::resident(plans.into_iter().map(Arc::new).collect()) }))
}

fn session() -> VortexSession {
    static SESSION: std::sync::LazyLock<VortexSession> = std::sync::LazyLock::new(scandal::session::new_scan_session);
    SESSION.clone()
}
fn compare(op: CompareOperator, left: Expression, right: Expression) -> Expression { compare_with_mode(op, CompareMode::TOTAL_ORDER, left, right) }
fn lt(left: Expression, right: i64) -> Expression { compare(CompareOperator::Lt, left, lit(right)) }
fn gte(left: Expression, right: i64) -> Expression { compare(CompareOperator::Gte, left, lit(right)) }

struct Setup { filter: Option<Expression>, projection: Vec<usize>, ordered: bool, limit: Option<u64>, workers: usize, memory: usize }

impl Default for Setup {
    fn default() -> Self { Self { filter: None, projection: vec![0, 1, 2], ordered: true, limit: None, workers: 1, memory: 1 << 30 } }
}

fn open(plan: Plan, setup: Setup) -> Scan {
    let filter = setup.filter.map(|filter| filter.bind(&root()).unwrap());
    let conditions = Arc::new(Conditions::compile(&root(), filter.as_ref(), &session()).unwrap());
    let query = Query { conditions, projection: setup.projection.into_iter().map(FieldOrdinal).collect(), ordered: setup.ordered, limit: setup.limit };
    let start = std::time::Instant::now();
    let clock = Arc::new(move || start.elapsed().as_nanos() as u64);
    let config = Config { workers: setup.workers, memory: setup.memory, lookahead: Lookahead::Adaptive, clock, retainer: None, link: None };
    Scan::open(Arc::new(plan), query, config).unwrap()
}

fn answer(read: Read) -> ByteBuffer {
    let field = read.span.object as usize;
    if field >= 3 {
        return ByteBuffer::from(vec![0; read.span.len as usize]);
    }
    let first = read.span.offset / 8;
    let bytes: Vec<u8> = (first..first + u64::from(read.span.len) / 8).flat_map(|row| VALUES[field](row).to_le_bytes()).collect();
    ByteBuffer::from(bytes)
}

fn values(batch: &Batch) -> Vec<Vec<i64>> {
    let mut ctx = ExecutionCtx::new(session());
    let array = batch.array.clone().execute::<StructArray>(&mut ctx).unwrap();
    let columns: Vec<Vec<i64>> = array.iter_unmasked_fields()
        .map(|field| field.clone().execute::<PrimitiveArray>(&mut ctx).unwrap().as_slice::<i64>().to_vec())
        .collect();
    (0..array.len()).map(|row| columns.iter().map(|column| column[row]).collect()).collect()
}

/// One thread. `fail` picks reads that fail.
fn drain(scan: &Scan, fail: impl Fn(Read) -> bool) -> VortexResult<Vec<Vec<i64>>> {
    let mut ctx = ExecutionCtx::new(session());
    let mut out = vec![];
    for _ in 0..1_000_000 {
        let progress = scan.step(&mut ctx)?;
        let reads = scan.take_reads(64);
        assert!(!matches!(progress, Progress::Idle) || !reads.is_empty(), "stalled");
        for read in reads {
            scan.complete(read.id, if fail(read) { Err(vortex_err!("bad read")) } else { Ok(answer(read)) });
        }
        match progress {
            Progress::Batch(batch) => out.extend(values(&batch)),
            Progress::Done => return Ok(out),
            _ => {}
        }
    }
    panic!("no end")
}

fn run(scan: &Scan) -> Vec<Vec<i64>> {
    let out = drain(scan, |_| false).unwrap();
    assert_eq!(scan.stats().leaves_reopened, 0);
    out
}

#[track_caller]
fn same(left: Vec<Vec<i64>>, right: Vec<Vec<i64>>) {
    let at = left.iter().zip(&right).position(|(a, b)| a != b).unwrap_or(left.len().min(right.len()));
    assert!(left == right, "{} and {} rows, first difference at {at}: {:?} {:?}", left.len(), right.len(), left.get(at), right.get(at));
}

fn expect(rows: u64, projection: &[usize], keep: impl Fn(u64) -> bool) -> Vec<Vec<i64>> {
    (0..rows).filter(|row| keep(*row)).map(|row| projection.iter().map(|&field| VALUES[field](row)).collect()).collect()
}

#[test]
fn filters_and_projects_across_different_leaf_cuts() {
    for page in [[100, 30, 7], [1000, 1000, 1000], [13, 1000, 500]] {
        let filter = and(gte(col("a"), 100), and(lt(col("b"), 3), lt(col("a"), 903)));
        let plan = groups(vec![flat(0, 700, page, false), flat(700, 300, page, false)]);
        let scan = open(plan, Setup { filter: Some(filter), projection: vec![2, 0], ..Default::default() });
        same(run(&scan), expect(1000, &[2, 0], |row| (100..903).contains(&row) && row % 10 < 3));
        let stats = scan.stats();
        assert!(stats.bytes_read <= 3 * 8000, "{stats:?}");
        same(run(&open(flat(0, 1000, page, false), Setup::default())), expect(1000, &[0, 1, 2], |_| true));
        let count = open(flat(0, 1000, page, false), Setup { projection: vec![], ..Default::default() });
        let mut ctx = ExecutionCtx::new(session());
        let mut rows = 0;
        loop {
            match count.step(&mut ctx).unwrap() {
                Progress::Batch(batch) => rows += batch.array.len(),
                Progress::Done => break,
                Progress::Idle => panic!("a count reads nothing"),
                Progress::Continue => {}
            }
        }
        assert_eq!(rows, 1000);
    }
}

#[test]
fn refines_unopened_files_and_coarse_leaves() {
    let file = |start: u64| {
        let footer = Span { object: 9, offset: start, len: 4 };
        let refine = Cell::new(vec![Need::Bytes(footer)], move |inputs| {
            assert_eq!(inputs.bytes(0).len(), 4);
            let codec: Arc<dyn Codec> = Arc::new(Plain);
            let fields = (0..3).map(|field| {
                let mut chunk = leaf(&codec, field, start, 1000);
                let index = Span { object: 8, offset: start * 8 + field as u64 * 100, len: 8 };
                let table = Cell::new(vec![Need::Bytes(index)], move |_| Ok(Step::Ready(zones(field, start, 1000, 50), 8)));
                chunk.evidence = vec![Evidence::Zones(Arc::new(move |f| (f.0 == field).then(|| table.clone())))];
                let codec = Arc::clone(&codec);
                chunk.refine = Some(Cell::new(vec![Need::Bytes(index)], move |_| Ok(Step::Ready(Arc::new(pages(&codec, field, start, 1000, 50, false)), 8))));
                Arc::new(chunk)
            }).collect();
            Ok(Step::Ready(Arc::new(node(1000, root(), Some(Shape::Struct { fields: Children::resident(fields) }))), 4))
        });
        Plan { refine: Some(refine), ..node(1000, root(), None) }
    };
    let filter = and(gte(col("a"), 1200), lt(col("a"), 1260));
    let plan = groups((0..4).map(|i| file(i * 1000)).collect());
    let scan = open(plan, Setup { filter: Some(filter), projection: vec![0, 2], ..Default::default() });
    same(run(&scan), expect(4000, &[0, 2], |row| (1200..1260).contains(&row)));
    // Two pages of each column, footers and indexes.
    assert!(scan.stats().bytes_read < 5000, "{:?}", scan.stats());
    same(run(&open(groups((0..2).map(|i| file(i * 1000)).collect()), Setup::default())), expect(2000, &[0, 1, 2], |_| true));
}

#[test]
fn evidence_and_deletes_avoid_reads() {
    let filter = and(gte(col("a"), 500), lt(col("a"), 600));
    let mut plan = flat(0, 10_000, [100, 50, 20], true);
    plan.deletes = Some(Cell::ready(RowSet::from_ranges([0..10, 520..530])));
    let scan = open(plan, Setup { filter: Some(filter), projection: vec![1], ..Default::default() });
    same(run(&scan), expect(10_000, &[1], |row| (500..520).contains(&row) || (530..600).contains(&row)));
    // The filter is proven true where it is not false, so only the projected pages are read.
    assert_eq!(scan.stats().bytes_read, 800);
}

#[test]
fn a_guard_runs_before_what_it_guards() {
    let ratio = binary(NumericOperator::Div, lit(12_i64), col("b"));
    let filter = and(compare(CompareOperator::NotEq, col("b"), lit(0_i64)), compare(CompareOperator::Gt, ratio, lit(2_i64)));
    let scan = open(flat(0, 5000, [64, 100, 100], false), Setup { filter: Some(filter), projection: vec![0], ..Default::default() });
    same(run(&scan), expect(5000, &[0], |row| (1..=4).contains(&(row % 10))));
}

#[test]
fn ordered_limit_reads_little_and_ignores_later_failures() {
    let setup = || Setup { limit: Some(25), workers: 4, ..Default::default() };
    let plan = || flat(0, 100_000, [10, 10, 10], false);
    let scan = open(plan(), setup());
    same(run(&scan), expect(25, &[0, 1, 2], |_| true));
    assert_eq!(scan.stats().bytes_read, 3 * 30 * 8, "certain rows cover the limit");
    let filter = Some(gte(col("b"), 5));
    let scan = open(plan(), Setup { filter: filter.clone(), ..setup() });
    let expected: Vec<_> = expect(100, &[0, 1, 2], |row| row % 10 >= 5).into_iter().take(25).collect();
    same(run(&scan), expected.clone());
    assert!(scan.stats().bytes_read < 100_000, "{:?}", scan.stats());
    let scan = open(plan(), Setup { filter, ..setup() });
    same(drain(&scan, |read| read.span.offset >= 60 * 8).unwrap(), expected);
}

#[test]
fn an_error_surfaces_once() {
    let scan = open(flat(0, 1000, [100; 3], false), Setup::default());
    assert!(drain(&scan, |read| read.span.offset <= 5000 && read.span.offset + u64::from(read.span.len) > 5000).is_err());
    assert!(matches!(scan.step(&mut ExecutionCtx::new(session())), Ok(Progress::Done)));
    assert!(scan.take_reads(8).is_empty());
}

#[test]
fn one_byte_of_memory_still_finishes() {
    for ordered in [true, false] {
        let filter = Some(lt(col("b"), 3));
        let plan = groups((0..10).map(|i| flat(i * 1000, 1000, [100, 30, 7], false)).collect());
        let scan = open(plan, Setup { filter, ordered, memory: 1, workers: 3, ..Default::default() });
        same(run(&scan), expect(10_000, &[0, 1, 2], |row| row % 10 < 3));
        // One batch: a struct has 1000 rows of three columns.
        assert!(scan.stats().peak_bytes <= 24_000, "{:?}", scan.stats());
    }
}

#[test]
fn a_million_children_cost_what_is_visited() {
    let built = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&built);
    let children = Children::new(move |i| {
        count.fetch_add(1, Relaxed);
        Ok(Arc::new(flat(i as u64 * 10, 10, [10; 3], false)))
    });
    let mut plan = node(10_000_000, root(), Some(Shape::Concat { row_ends: (1..=1_000_000).map(|i| i * 10).collect(), children }));
    let ends: Arc<[u64]> = (1..=1_000_000).map(|i| i * 10).collect();
    let columns = crate::condition::ZoneColumns {
        min: Some(PrimitiveArray::from_iter((0..1_000_000_i64).map(|i| i * 10)).into_array()),
        max: Some(PrimitiveArray::from_iter((0..1_000_000_i64).map(|i| i * 10 + 9)).into_array()),
        null_count: None,
        nan_count: None,
        min_exact: vortex_mask::Mask::new_true(1_000_000),
        max_exact: vortex_mask::Mask::new_true(1_000_000),
    };
    let table = Cell::ready(ZoneTable::try_new(int(), ends, columns, &mut ExecutionCtx::new(session())).unwrap());
    plan.evidence = vec![Evidence::Zones(Arc::new(move |field| (field.0 == 0).then(|| table.clone())))];
    let filter = Some(gte(col("a"), 9_000_005));
    let scan = open(plan, Setup { filter, limit: Some(12), workers: 2, ..Default::default() });
    let expected: Vec<_> = (9_000_005..9_000_017).map(|row| VALUES.iter().map(|value| value(row)).collect::<Vec<_>>()).collect();
    same(run(&scan), expected);
    assert!(built.load(Relaxed) < 20, "{built:?} children built");
}

#[test]
fn a_tightening_bound_excludes_later_pages() {
    let bound = Arc::new(AtomicI64::new(i64::MAX));
    let live = Arc::clone(&bound);
    let filter = dynamic(CompareOperator::Lt, move || Some(live.load(SeqCst).into()), int(), true, col("a"));
    let scan = open(flat(0, 100_000, [1000; 3], true), Setup { filter: Some(filter), ..Default::default() });
    let mut ctx = ExecutionCtx::new(session());
    let mut rows = 0;
    loop {
        match scan.step(&mut ctx).unwrap() {
            Progress::Batch(batch) => {
                rows += batch.array.len();
                bound.store(1500, SeqCst);
            }
            Progress::Done => break,
            _ => {}
        }
        for read in scan.take_reads(1) {
            scan.complete(read.id, Ok(answer(read)));
        }
    }
    assert!((1500..70_000).contains(&rows), "{rows}");
    assert!(scan.stats().bytes_read < 2_000_000, "{:?}", scan.stats());
}

#[test]
fn four_threads_agree() {
    for (round, ordered) in [true, false].into_iter().cycle().take(20).enumerate() {
        let memory = if round % 4 < 2 { 1 << 30 } else { 20_000 };
        let page = [1000, 300, 70];
        let filter = Some(and(lt(col("b"), 5), gte(col("a"), 777)));
        let plan = groups((0..40).map(|i| flat(i * 2000, 2000, page, round % 3 == 0)).collect());
        let scan = open(plan, Setup { filter, ordered, workers: 4, memory, ..Default::default() });
        let signal = Arc::new((Mutex::new(0_usize), Condvar::new()));
        let notify = Arc::clone(&signal);
        scan.set_wake(Arc::new(move || {
            *notify.0.lock() += 1;
            notify.1.notify_one();
        }));
        let out = Mutex::new(BTreeMap::new());
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let mut ctx = ExecutionCtx::new(session());
                    let mut last = 0;
                    loop {
                        let progress = scan.step(&mut ctx).unwrap();
                        for read in scan.take_reads(3) {
                            scan.complete(read.id, Ok(answer(read)));
                        }
                        match progress {
                            Progress::Batch(batch) => {
                                assert!(!ordered || last <= batch.start);
                                last = batch.start;
                                assert!(out.lock().insert(batch.sequence, (batch.start, values(&batch))).is_none());
                            }
                            Progress::Done => break,
                            Progress::Continue => {}
                            Progress::Idle => {
                                let mut now = signal.0.lock();
                                while *now == 0 {
                                    let late = signal.1.wait_for(&mut now, std::time::Duration::from_secs(20));
                                    assert!(!late.timed_out(), "lost wake");
                                }
                                *now -= 1;
                            }
                        }
                    }
                });
            }
        });
        let out = out.into_inner();
        assert!(out.keys().copied().eq(0..out.len() as u64), "gaps in {:?}", out.keys());
        let mut batches: Vec<_> = out.into_values().collect();
        if !ordered {
            batches.sort_by_key(|(start, _)| *start);
        }
        let rows = batches.into_iter().flat_map(|(_, rows)| rows).collect();
        same(rows, expect(80_000, &[0, 1, 2], |row| row % 10 < 5 && row >= 777));
        assert_eq!(scan.stats().leaves_reopened, 0);
    }
}
