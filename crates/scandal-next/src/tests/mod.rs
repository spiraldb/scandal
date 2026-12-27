//! The loop over tiny in-memory plans whose reads are answered at once.

mod aggregates;
mod cost;
mod dict;
mod ending;
mod faults;
mod grouping;
mod host;
mod implications;
mod incremental;
#[cfg(all(loom, feature = "loom"))]
mod models;
mod nested;
mod pruning;
mod row_fetch;
mod slots;
mod switch;

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering::*};
use std::time::Instant;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use smallvec::smallvec;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{Expression, and, binary, col, compare_with_mode, lit, not, or};
use vortex_functions::expr::dynamic;
use vortex_session::VortexSession;

use crate::condition::{Advice, InclusiveUpper, Zone, ZoneTable};
use crate::fields::Path;
use crate::plan::*;
use crate::reads::Lend;
use crate::scan::*;

/// Object `field` holds column `field`, eight bytes a value. `a` ascends, `b` cycles through ten
/// values and the others descend.
fn value(field: usize, row: u64) -> i64 {
    match field {
        0 => row as i64,
        1 => (row % 10) as i64,
        _ => -(row as i64),
    }
}
/// Objects from here on hold metadata, which reads as zeros.
const METADATA: u32 = 1000;

fn int() -> DType {
    DType::Primitive(PType::I64, Nullability::NonNullable)
}
fn root(fields: usize) -> DType {
    let names: FieldNames = (0..fields)
        .map(|field| match field {
            0..26 => char::from(b'a' + field as u8).to_string(),
            _ => format!("c{field}"),
        })
        .collect();
    DType::Struct(
        StructFields::new(names, vec![int(); fields]),
        Nullability::NonNullable,
    )
}

#[derive(Default)]
struct Plain {
    null_zero: bool,
    /// Multiplies the reported weight, if it is not zero.
    inflate: usize,
    /// Makes opening take longer.
    spin: usize,
    /// Opening a leaf that holds this value panics.
    panic_at: Option<i64>,
}

impl Codec for Plain {
    type Inputs = Span;
    type Opened = Vec<i64>;
    fn dtype(&self) -> DType {
        if self.null_zero {
            int().as_nullable()
        } else {
            int()
        }
    }

    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        (0..self.spin).for_each(|_| std::hint::spin_loop());
        let values: Vec<i64> = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|v| i64::from_le_bytes(*v))
            .collect();
        assert!(
            !self.panic_at.is_some_and(|at| values.contains(&at)),
            "codec panic"
        );
        let weight = values.len() * 8 * self.inflate.max(1);
        Ok(Step::Ready(values, weight))
    }
    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = vec![];
        for piece in run.iter() {
            let values = piece.opened;
            let rows = piece.rows.start as usize..piece.rows.end as usize;
            out.extend(
                values[rows]
                    .iter()
                    .zip(piece.mask.iter())
                    .filter(|(_, keep)| *keep)
                    .map(|(v, _)| *v),
            );
        }
        if self.null_zero {
            return Ok(PrimitiveArray::from_option_iter(
                out.into_iter().map(|v| (v != 0).then_some(v)),
            )
            .into_array());
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}

fn plain() -> Arc<dyn ErasedCodec> {
    Arc::new(Plain::default())
}

fn span(field: usize, start: u64, rows: u64) -> Span {
    Span {
        object: field as u32,
        offset: start * 8,
        len: (rows * 8) as u32,
    }
}

fn leaf(codec: &Arc<dyn ErasedCodec>, field: usize, start: u64, rows: u64) -> ColumnPlan {
    let leaf = Leaf {
        layout: 0,
        part: 0,
        inputs: smallvec![Need::Bytes(span(field, start, rows))],
        likely: smallvec![],
        codec: Arc::clone(codec),
    };
    Plan::leaf(rows, leaf)
}

fn indexed(
    field: usize,
    start: u64,
    rows: u64,
    entries: u64,
    values: Cell<ArrayRef>,
    dtype: DType,
) -> ColumnPlan {
    let keys = Plan::array(
        rows,
        DType::Primitive(PType::U32, Nullability::NonNullable),
        span(field, start, rows),
        move |_| {
            Ok(PrimitiveArray::from_iter((0..rows).map(|row| (row % entries) as u32)).into_array())
        },
    );
    ColumnPlan::dict(Arc::new(keys), ColumnPlan::deferred_array(dtype, values)).unwrap()
}

fn structure<const R: bool>(fields: Vec<ColumnPlan>) -> Plan<R> {
    let rows = fields[0].rows();
    let names = root(fields.len()).as_struct_fields().names().clone();
    let types = fields.iter().map(|f| f.dtype().clone()).collect();
    let dtype = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
    Plan::structure(
        rows,
        dtype,
        Children::resident(fields.into_iter().map(Arc::new).collect()),
        None,
    )
    .unwrap()
}

fn deleting(plan: Plan, cell: Cell<RowSet>) -> Plan {
    Plan::deleting(Arc::new(plan), cell).unwrap()
}

fn concat<const R: bool>(plans: Vec<Plan<R>>) -> Plan<R> {
    let dtype = plans[0].dtype().clone();
    Plan::concat(dtype, plans.into_iter().map(Arc::new).collect()).unwrap()
}

fn zones(field: usize, start: u64, rows: u64, page: u64) -> ZoneTable {
    let mut ctx = ExecutionCtx::new(session());
    let ends: Vec<u64> = (1..=rows.div_ceil(page))
        .map(|i| (i * page).min(rows))
        .collect();
    let mut from = 0;
    let stats: Vec<_> = ends
        .iter()
        .map(|&end| {
            let values =
                (std::mem::replace(&mut from, end)..end).map(|row| value(field, start + row));
            zone(values.clone().min().unwrap(), values.max().unwrap())
        })
        .collect();
    ZoneTable::from_zones(int(), ends.into(), &stats, &mut ctx).unwrap()
}

fn zone(min: i64, max: i64) -> Zone {
    Zone {
        min: Some(min.into()),
        upper: Some(InclusiveUpper(max.into())),
        null_count: Some(0),
        ..Default::default()
    }
}

/// Of a struct, by field.
fn evidence(tables: Vec<(usize, Cell<ZoneTable>)>) -> Evidence {
    let find = move |field: FieldOrdinal| {
        tables
            .iter()
            .find(|(other, _)| *other == field.0)
            .map(|(_, table)| table.clone())
    };
    Evidence::Zones(Arc::new(move |path| {
        if let [field] = path {
            find(*field)
        } else {
            None
        }
    }))
}

/// Of a column.
/// Pages that end at `first` and then every `page` rows.
fn staggered(
    codec: &Arc<dyn ErasedCodec>,
    field: usize,
    start: u64,
    rows: u64,
    first: u64,
    page: u64,
) -> ColumnPlan {
    let ends: Arc<[u64]> = (0..)
        .map(|i| first + i * page)
        .take_while(|&end| end < rows)
        .chain([rows])
        .collect();
    let (codec, cuts) = (Arc::clone(codec), Arc::clone(&ends));
    let children = move |i| {
        let from = if i == 0 { 0 } else { cuts[i - 1] };
        Ok(Arc::new(leaf(&codec, field, start + from, cuts[i] - from)))
    };
    Plan::lazy(int(), ends, children).unwrap()
}

fn pages(
    codec: &Arc<dyn ErasedCodec>,
    field: usize,
    start: u64,
    rows: u64,
    page: u64,
    zoned: bool,
) -> ColumnPlan {
    let mut plan = staggered(codec, field, start, rows, page, page);
    if zoned {
        plan = plan.with_evidence(Evidence::zones(Cell::ready(zones(
            field, start, rows, page,
        ))));
    }
    plan
}

/// One struct with a page size for each column.
fn flat(start: u64, rows: u64, page: [u64; 3], zoned: bool) -> Plan {
    let codec = plain();
    structure(
        (0..3)
            .map(|field| pages(&codec, field, start, rows, page[field], zoned))
            .collect(),
    )
}

fn session() -> VortexSession {
    static SESSION: std::sync::LazyLock<VortexSession> =
        std::sync::LazyLock::new(scandal::session::new_scan_session);
    SESSION.clone()
}
fn compare(op: CompareOperator, left: Expression, right: Expression) -> Expression {
    compare_with_mode(op, CompareMode::TOTAL_ORDER, left, right)
}
fn lt(left: Expression, right: i64) -> Expression {
    compare(CompareOperator::Lt, left, lit(right))
}
fn gte(left: Expression, right: i64) -> Expression {
    compare(CompareOperator::Gte, left, lit(right))
}

struct Setup {
    rows: Option<RowSet>,
    filter: Option<Expression>,
    advice: Vec<Expression>,
    projection: Vec<usize>,
    ordered: bool,
    limit: Option<u64>,
    workers: usize,
    memory: usize,
    lookahead: Lookahead,
    link: LinkEstimate,
    /// Reads take no time.
    frozen: bool,
    resident: Option<Lend>,
    notify: Arc<dyn Fn() + Send + Sync>,
}

// Arrival-order tests serve tiny metadata cells directly from memory.
// Exposing even a local-disk trip for those would favour exact evaluation.
pub(crate) const MEMORY_LINK: LinkEstimate = LinkEstimate {
    latency_ns: 0,
    bytes_per_s: 100_000_000_000,
};

impl Default for Setup {
    fn default() -> Self {
        Self {
            rows: None,
            filter: None,
            advice: vec![],
            projection: vec![0, 1, 2],
            ordered: true,
            limit: None,
            workers: 1,
            memory: 1 << 30,
            lookahead: Lookahead::Adaptive,
            link: LinkEstimate::LOCAL_DISK,
            frozen: false,
            resident: None,
            notify: Arc::new(|| {}),
        }
    }
}

/// A scan with all workers of its setup. One thread steps the first.
struct Rig {
    scan: Scan,
    workers: RefCell<Vec<Worker>>,
    frozen: bool,
}

impl std::ops::Deref for Rig {
    type Target = Scan;
    fn deref(&self) -> &Scan {
        &self.scan
    }
}

impl Rig {
    fn step(&self) -> VortexResult<Progress> {
        self.step_as(0)
    }
    fn step_as(&self, worker: usize) -> VortexResult<Progress> {
        self.workers.borrow_mut()[worker].step(|| self.now(), 0)
    }
    fn now(&self) -> u64 {
        if self.frozen { 0 } else { now() }
    }
    fn reads(&self, max: usize) -> Vec<Read> {
        (0..max)
            .map_while(|_| self.workers.borrow_mut()[0].issue(|| self.now(), 1).pop())
            .collect()
    }
    fn serve(&self, read: Read) {
        serve(read, self.now())
    }
    fn until_idle(&self) {
        while !matches!(self.step().unwrap(), Progress::Idle) {}
    }
}

fn now() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_nanos() as u64
}

fn open(plan: Plan, setup: Setup) -> Rig {
    let projection = setup
        .projection
        .iter()
        .map(|field| FieldOrdinal(*field).into())
        .collect();
    open_paths(plan, setup, projection)
}

/// With this projection in place of the one in `setup`.
fn open_paths(plan: Plan, setup: Setup, projection: Vec<Path>) -> Rig {
    let bind = |expr: Expression| expr.bind(plan.dtype()).unwrap();
    let advice: Vec<_> = setup
        .advice
        .into_iter()
        .map(|advice| Advice::new(bind(advice)).unwrap())
        .collect();
    let wanted = match setup.limit {
        Some(rows) => {
            assert!(advice.is_empty());
            Wanted::First(rows)
        }
        None => {
            if advice.is_empty() {
                Wanted::All
            } else {
                Wanted::Candidates(advice)
            }
        }
    };
    let query = Query {
        rows: setup.rows,
        filter: setup.filter.map(bind),
        emit: crate::fields::Path::project(plan.dtype(), projection).unwrap(),
        ordered: setup.ordered,
        wanted,
    };
    let config = Config {
        memory: setup.memory,
        lookahead: setup.lookahead,
        link: setup.link,
        resident: setup.resident,
        notify: setup.notify,
        ..Config::new(session())
    };
    let scan = Scan::open(Arc::new(plan), query, config).unwrap();
    let workers = (0..setup.workers).map(|_| scan.worker()).collect();
    Rig {
        scan,
        workers: RefCell::new(workers),
        frozen: setup.frozen,
    }
}

fn answer(span: Span) -> ByteBuffer {
    if span.object >= METADATA {
        return ByteBuffer::from(vec![0; span.len as usize]);
    }
    let first = span.offset / 8;
    let rows = first..first + u64::from(span.len) / 8;
    ByteBuffer::from(
        rows.flat_map(|row| value(span.object as usize, row).to_le_bytes())
            .collect::<Vec<u8>>(),
    )
}

fn serve(read: Read, now: u64) {
    let bytes = answer(read.span());
    read.complete(now, Ok(bytes));
}

fn values(batch: &Batch) -> Vec<Vec<i64>> {
    let mut ctx = ExecutionCtx::new(session());
    let array = batch
        .array
        .clone()
        .execute::<StructArray>(&mut ctx)
        .unwrap();
    let columns: Vec<Vec<i64>> = array
        .iter_unmasked_fields()
        .map(|field| {
            field
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)
                .unwrap()
                .as_slice::<i64>()
                .to_vec()
        })
        .collect();
    (0..array.len())
        .map(|row| columns.iter().map(|column| column[row]).collect())
        .collect()
}

/// One thread. `fail` picks reads that fail.
fn drain(scan: &Rig, fail: impl Fn(&Read) -> bool) -> VortexResult<Vec<Vec<i64>>> {
    let mut out = vec![];
    for _ in 0..1_000_000 {
        let progress = scan.step()?;
        let reads = scan.reads(64);
        assert!(
            !matches!(progress, Progress::Idle) || !reads.is_empty(),
            "stalled"
        );
        for read in reads {
            if fail(&read) {
                read.complete(scan.now(), Err(vortex_err!("bad read")))
            } else {
                scan.serve(read)
            }
        }
        match progress {
            Progress::Output(batch) => out.extend(values(&batch)),
            Progress::Done => return Ok(out),
            _ => {}
        }
    }
    panic!("no end")
}

fn run(scan: &Rig) -> Vec<Vec<i64>> {
    let out = drain(scan, |_| false).unwrap();
    assert_eq!(scan.stats().leaves_reopened, 0);
    out
}

#[track_caller]
fn same(left: Vec<Vec<i64>>, right: Vec<Vec<i64>>) {
    let at = left
        .iter()
        .zip(&right)
        .position(|(a, b)| a != b)
        .unwrap_or(left.len().min(right.len()));
    assert!(
        left == right,
        "{} and {} rows, first difference at {at}: {:?} {:?}",
        left.len(),
        right.len(),
        left.get(at),
        right.get(at)
    );
}

fn expect(rows: u64, projection: &[usize], keep: impl Fn(u64) -> bool) -> Vec<Vec<i64>> {
    (0..rows)
        .filter(|row| keep(*row))
        .map(|row| projection.iter().map(|&field| value(field, row)).collect())
        .collect()
}

#[test]
fn filters_and_projects_across_different_leaf_cuts() {
    for page in [[100, 30, 7], [1000, 1000, 1000], [13, 1000, 500]] {
        let filter = and(gte(col("a"), 100), and(lt(col("b"), 3), lt(col("a"), 903)));
        let plan = concat(vec![flat(0, 700, page, false), flat(700, 300, page, false)]);
        let scan = open(
            plan,
            Setup {
                filter: Some(filter),
                projection: vec![2, 0],
                ..Default::default()
            },
        );
        same(
            run(&scan),
            expect(1000, &[2, 0], |row| {
                (100..903).contains(&row) && row % 10 < 3
            }),
        );
        let stats = scan.stats();
        assert!(stats.bytes_read <= 3 * 8000, "{stats:?}");
        same(
            run(&open(flat(0, 1000, page, false), Setup::default())),
            expect(1000, &[0, 1, 2], |_| true),
        );
        let count = open(
            flat(0, 1000, page, false),
            Setup {
                projection: vec![],
                ..Default::default()
            },
        );
        let mut rows = 0;
        loop {
            match count.step().unwrap() {
                Progress::Output(batch) => rows += batch.array.len(),
                Progress::Done => break,
                Progress::Idle | Progress::Reads(_) => panic!("a count reads nothing"),
                Progress::Continue => {}
            }
        }
        assert_eq!(rows, 1000);
    }
}

#[test]
fn refines_unopened_files_and_coarse_leaves() {
    let file = |start: u64| {
        let footer = Span {
            object: METADATA,
            offset: start,
            len: 4,
        };
        let refine = Cell::read(footer, move |bytes| {
            assert_eq!(bytes.len(), 4);
            let codec = plain();
            let fields = (0..3)
                .map(|field| {
                    let mut chunk = leaf(&codec, field, start, 1000);
                    let index = Span {
                        object: METADATA + 1,
                        offset: start * 8 + field as u64 * 100,
                        len: 8,
                    };
                    let table = Cell::new(vec![Need::Bytes(index)], move |_| {
                        Ok(Step::Ready(zones(field, start, 1000, 50), 8))
                    });
                    chunk = chunk.with_evidence(Evidence::zones(table));
                    let codec = Arc::clone(&codec);
                    chunk = chunk
                        .with_refine(Cell::new(vec![Need::Bytes(index)], move |_| {
                            Ok(Step::Ready(
                                Arc::new(pages(&codec, field, start, 1000, 50, false)),
                                8,
                            ))
                        }))
                        .unwrap();
                    Arc::new(chunk)
                })
                .collect();
            Ok(Step::Ready(
                Arc::new(Plan::structure(1000, root(3), Children::resident(fields), None).unwrap()),
                4,
            ))
        });
        Plan::unopened(1000, root(3), refine)
    };
    let filter = and(gte(col("a"), 1200), lt(col("a"), 1260));
    let plan = concat((0..4).map(|i| file(i * 1000)).collect());
    let scan = open(
        plan,
        Setup {
            link: MEMORY_LINK,
            filter: Some(filter),
            projection: vec![0, 2],
            ..Default::default()
        },
    );
    same(
        run(&scan),
        expect(4000, &[0, 2], |row| (1200..1260).contains(&row)),
    );
    // Two pages of each column, footers and indexes.
    assert!(scan.stats().bytes_read < 5000, "{:?}", scan.stats());
    same(
        run(&open(
            concat((0..2).map(|i| file(i * 1000)).collect()),
            Setup::default(),
        )),
        expect(2000, &[0, 1, 2], |_| true),
    );
}

#[test]
fn evidence_and_deletes_avoid_reads() {
    let filter = and(gte(col("a"), 500), lt(col("a"), 600));
    let plan = deleting(
        flat(0, 10_000, [100, 50, 20], true),
        Cell::ready(RowSet::from_ranges([0..10, 520..530])),
    );
    let scan = open(
        plan,
        Setup {
            filter: Some(filter),
            projection: vec![1],
            ..Default::default()
        },
    );
    same(
        run(&scan),
        expect(10_000, &[1], |row| {
            (500..520).contains(&row) || (530..600).contains(&row)
        }),
    );
    // The filter is proven true where it is not false, so only the projected pages are read.
    assert_eq!(scan.stats().bytes_read, 800);
}

#[test]
fn a_guard_runs_before_what_it_guards() {
    let ratio = binary(NumericOperator::Div, lit(12_i64), col("b"));
    let filter = and(
        compare(CompareOperator::NotEq, col("b"), lit(0_i64)),
        compare(CompareOperator::Gt, ratio, lit(2_i64)),
    );
    let scan = open(
        flat(0, 5000, [64, 100, 100], false),
        Setup {
            filter: Some(filter),
            projection: vec![0],
            ..Default::default()
        },
    );
    same(
        run(&scan),
        expect(5000, &[0], |row| (1..=4).contains(&(row % 10))),
    );
}

#[test]
fn ordered_limit_reads_little_and_ignores_later_failures() {
    let setup = || Setup {
        limit: Some(25),
        workers: 4,
        ..Default::default()
    };
    let plan = || flat(0, 100_000, [10, 10, 10], false);
    let scan = open(plan(), setup());
    same(run(&scan), expect(25, &[0, 1, 2], |_| true));
    assert_eq!(
        scan.stats().bytes_read,
        3 * 30 * 8,
        "certain rows cover the limit"
    );
    let filter = Some(gte(col("b"), 5));
    let scan = open(
        plan(),
        Setup {
            filter: filter.clone(),
            ..setup()
        },
    );
    let expected: Vec<_> = expect(100, &[0, 1, 2], |row| row % 10 >= 5)
        .into_iter()
        .take(25)
        .collect();
    same(run(&scan), expected.clone());
    assert!(scan.stats().bytes_read < 100_000, "{:?}", scan.stats());
    let scan = open(plan(), Setup { filter, ..setup() });
    same(
        drain(&scan, |read| read.span().offset >= 60 * 8).unwrap(),
        expected,
    );
}

#[test]
fn one_byte_of_memory_still_finishes() {
    for ordered in [true, false] {
        let filter = Some(lt(col("b"), 3));
        let plan = concat(
            (0..10)
                .map(|i| flat(i * 1000, 1000, [100, 30, 7], false))
                .collect(),
        );
        let scan = open(
            plan,
            Setup {
                filter,
                ordered,
                memory: 1,
                workers: 3,
                ..Default::default()
            },
        );
        same(run(&scan), expect(10_000, &[0, 1, 2], |row| row % 10 < 3));
        // One batch: a struct has 1000 rows of three columns.
        assert!(scan.stats().peak_bytes <= 24_000, "{:?}", scan.stats());
    }
}

#[test]
fn a_million_children_cost_what_is_visited() {
    let built = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&built);
    let children = move |i| {
        count.fetch_add(1, Relaxed);
        Ok(Arc::new(flat(i as u64 * 10, 10, [10; 3], false)))
    };
    let ends: Arc<[u64]> = (1..=1_000_000).map(|i| i * 10).collect();
    let mut plan = Plan::lazy(root(3), Arc::clone(&ends), children).unwrap();
    let columns = crate::condition::ZoneColumns {
        min: Some(PrimitiveArray::from_iter((0..1_000_000_i64).map(|i| i * 10)).into_array()),
        upper: Some(InclusiveUpper(
            PrimitiveArray::from_iter((0..1_000_000_i64).map(|i| i * 10 + 9)).into_array(),
        )),
        null_count: None,
        ..Default::default()
    };
    let table = Cell::ready(
        ZoneTable::try_new(int(), ends, columns, &mut ExecutionCtx::new(session())).unwrap(),
    );
    plan = plan.with_evidence(evidence(vec![(0, table)]));
    let filter = Some(gte(col("a"), 9_000_005));
    let scan = open(
        plan,
        Setup {
            filter,
            limit: Some(12),
            workers: 2,
            ..Default::default()
        },
    );
    let expected: Vec<_> = (9_000_005..9_000_017)
        .map(|row| (0..3).map(|field| value(field, row)).collect::<Vec<_>>())
        .collect();
    same(run(&scan), expected);
    assert!(built.load(Relaxed) < 20, "{built:?} children built");
}

#[test]
fn a_tightening_bound_excludes_later_pages() {
    let bound = Arc::new(AtomicI64::new(i64::MAX));
    let live = Arc::clone(&bound);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Some(live.load(SeqCst).into()),
        int(),
        true,
        col("a"),
    );
    let scan = open(
        flat(0, 100_000, [1000; 3], true),
        Setup {
            advice: vec![filter],
            ..Default::default()
        },
    );
    let mut rows = 0;
    loop {
        match scan.step().unwrap() {
            Progress::Output(batch) => {
                rows += batch.array.len();
                bound.store(1500, SeqCst);
            }
            Progress::Done => break,
            _ => {}
        }
        for read in scan.reads(1) {
            scan.serve(read);
        }
    }
    assert!((1500..70_000).contains(&rows), "{rows}");
    assert!(scan.stats().bytes_read < 2_000_000, "{:?}", scan.stats());
}

#[test]
fn whole_array_reuses_opening_and_filters_in_slice_coordinates() {
    let descriptor = span(0, 0, 1);
    let plan = ColumnPlan::array(
        6,
        int(),
        (Some(Cell::ready(10i64)), vec![None, Some(descriptor), None]),
        |(base, data)| {
            let offset = *base.unwrap();
            let values = data.flat_map(|buffer| match buffer {
                Some(bytes) => vec![offset, i64::from(bytes[0]), offset + 2, offset + 3],
                None => vec![-1],
            });
            Ok(PrimitiveArray::from_iter(values.collect::<Vec<_>>()).into_array())
        },
    );
    let Shape::Leaf(leaf) = plan.shape() else {
        unreachable!()
    };
    assert_eq!(leaf.inputs().len(), 2);
    let inputs = [
        Input::Value(Arc::new(10i64)),
        Input::Bytes(ByteBuffer::from(vec![11u8])),
    ];
    let Step::Ready(opened, _) = leaf.open(&Inputs(&inputs)).unwrap() else {
        unreachable!()
    };
    let mut ctx = ExecutionCtx::new(session());
    let first = Piece {
        opened: opened.clone(),
        rows: 1..5,
        mask: vortex_mask::Mask::from_indices(4, [0, 2]),
    };
    let second = Piece {
        opened,
        rows: 4..6,
        mask: vortex_mask::Mask::new_true(2),
    };
    let selected = leaf
        .codec
        .decode_erased(&[first, second], &mut ctx)
        .unwrap();
    assert_eq!(
        selected
            .execute::<PrimitiveArray>(&mut ctx)
            .unwrap()
            .as_slice::<i64>(),
        &[10, 12, 13, -1]
    );
}

#[test]
fn parallel_split_at_the_last_address() {
    let rows = crate::policy::BATCH_ROWS;
    let empty = structure(vec![leaf(&plain(), 0, 0, 0)]);
    let gap = Plan::unopened(u64::MAX - rows - 1, root(1), Cell::ready(Arc::new(empty)));
    let tail = structure(vec![pages(&plain(), 0, 0, rows + 1, rows, false)]);
    let scan = open(
        concat(vec![gap, tail]),
        Setup {
            workers: 2,
            projection: vec![0],
            memory: 1,
            ..Default::default()
        },
    );
    same(run(&scan), expect(rows + 1, &[0], |_| true));
}

#[test]
fn wrong_whole_length() {
    let plan = ColumnPlan::array(2, int(), Vec::<Span>::new(), |_| {
        Ok(PrimitiveArray::from_iter([10i64, 20, 30]).into_array())
    });
    let scan = open(
        structure(vec![plan]),
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    assert!(
        drain(&scan, |_| false).is_err(),
        "extra row was sliced away"
    );
}

#[test]
fn wrong_whole_type() {
    let plan = ColumnPlan::array(2, int(), Vec::<Span>::new(), |_| {
        Ok(PrimitiveArray::from_iter([10i32, 20]).into_array())
    });
    let Shape::Leaf(leaf) = plan.shape() else {
        unreachable!()
    };
    assert!(leaf.open(&Inputs(&[])).is_err(), "opened i32 as i64");
}

#[test]
fn wrong_codec_type() {
    struct Wrong;
    impl Codec for Wrong {
        type Inputs = Vec<Span>;
        type Opened = ();
        fn dtype(&self) -> DType {
            int()
        }
        fn open(&self, _: u32, _: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
            Ok(Step::Ready((), 0))
        }
        fn decode(&self, _: Run<'_, ()>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
            Ok(PrimitiveArray::from_option_iter([None, Some(1i64)]).into_array())
        }
    }
    let plan = Plan::leaf(2, Arc::new(Wrong).leaf(0, vec![]));
    let scan = open(
        structure(vec![plan]),
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    let err = drain(&scan, |_| false).unwrap_err();
    assert!(err.to_string().contains("codec returned"), "{err}");
}

#[test]
fn held_tail_on_restart() {
    let cell = Cell::read((span(0, 2, 4), Vec::<Span>::new()), |(_, mut more)| {
        if more.len() == 0 {
            return Ok(Step::More(vec![span(0, 3, 1), span(0, 0, 4)]));
        }
        assert_eq!(more.next().unwrap().as_slice(), &3i64.to_le_bytes());
        let expected: Vec<_> = (0i64..4).flat_map(i64::to_le_bytes).collect();
        assert_eq!(more.next().unwrap().as_slice(), expected);
        Ok(Step::Ready(
            Arc::new(structure(vec![leaf(&plain(), 1, 0, 1)])),
            0,
        ))
    });
    let plan = Plan::unopened(1, root(1), cell);
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    assert_eq!(run(&scan), vec![vec![0]]);
    assert_eq!(scan.stats().bytes_read, 7 * 8);
}

#[test]
fn held_tail_from_a_buffer_cell() {
    let tail = Cell::read(span(0, 2, 4), |bytes| {
        Ok(Step::Ready(bytes.clone(), bytes.len()))
    });
    let file = Cell::read(tail.clone(), |_| {
        let column = concat(vec![leaf(&plain(), 0, 0, 4), leaf(&plain(), 0, 4, 2)]);
        Ok(Step::Ready(Arc::new(structure(vec![column])), 0))
    });
    let plan = Plan::unopened(6, root(1), file).holding(&tail);
    let scan = open(
        plan,
        Setup {
            projection: vec![0],
            ..Default::default()
        },
    );
    assert_eq!(run(&scan), (0..6).map(|i| vec![i]).collect::<Vec<_>>());
    assert_eq!(scan.stats().bytes_read, 6 * 8);
}

pub(crate) mod work;
// StructFields compares the full schema only when the backing allocations differ.
thread_local! { static COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub(crate) fn compare_schema(actual: &DType, expected: &DType) {
    if let (DType::Struct(a, _), DType::Struct(b, _)) = (actual, expected)
        && !std::ptr::eq(a.names(), b.names())
    {
        COMPARISONS.set(COMPARISONS.get() + 1);
    }
}
