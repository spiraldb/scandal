//! The loop over tiny in-memory plans whose reads are answered at once.

mod host;

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Instant;

use crate::kernel::RowSet;
use crate::plan::FieldOrdinal;
use smallvec::smallvec;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{Expression, and, col, compare_with_mode, lit};
use vortex_session::VortexSession;

use crate::condition::{Advice, InclusiveUpper, Zone, ZoneTable};
use crate::fields::Path;
use crate::plan::*;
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
        codec: Arc::clone(codec),
    };
    Plan::leaf(rows, leaf)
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
        plan = plan.with_zones(Cell::ready(zones(field, start, rows, page)));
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
        std::sync::LazyLock::new(crate::session::new_scan_session);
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
    link: LinkEstimate,
    /// Reads take no time.
    frozen: bool,
    resident: Option<Lend>,
    notify: Arc<dyn Fn() + Send + Sync>,
}

// Arrival-order tests serve tiny metadata cells directly from memory.
// Exposing even a local-disk trip for those would favour exact evaluation.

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
        self.workers.borrow_mut()[worker].step(|| self.now())
    }
    fn now(&self) -> u64 {
        if self.frozen { 0 } else { now() }
    }
    fn reads(&self, max: usize) -> Vec<Read> {
        (0..max).map_while(|_| self.next_read(self.now())).collect()
    }
    fn serve(&self, read: Read) {
        serve(read, self.now())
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
    drain(scan, |_| false).unwrap()
}

#[track_caller]
fn expect(rows: u64, projection: &[usize], keep: impl Fn(u64) -> bool) -> Vec<Vec<i64>> {
    (0..rows)
        .filter(|row| keep(*row))
        .map(|row| projection.iter().map(|&field| value(field, row)).collect())
        .collect()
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

mod chunk;

#[test]
fn directory_statistics_count_records_without_changing_exclusion_coordinates() {
    let session = session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = int().as_nullable();
    let zones = ZoneTable::from_zones(
        dtype.clone(),
        Directory::row_ends(2),
        &[
            Zone {
                null_count: Some(Directory::STRIDE),
                ..Default::default()
            },
            Zone {
                null_count: Some(1),
                ..zone(2, 4)
            },
        ],
        &mut ctx,
    )
    .unwrap();

    let zones = Cell::ready(zones);
    let plan = Directory::lazy(root(1), 2, |_| panic!("opened a file"))
        .with_counts(vec![crate::plan::Count::new(2), crate::plan::Count::new(4)])
        .unwrap()
        .with_field_zones(move |path| (path == [FieldOrdinal(0)]).then(|| zones.clone()));
    let field = FieldOrdinal(0);
    let table = plan.resident_zones(field, &session).unwrap();
    let facts = table.column_facts(&dtype, &mut ctx);
    let values = [None, None, Some(2), None, Some(3), Some(4)];
    assert_eq!(plan.count(&session).exact(), Some(values.len() as u64));
    let nulls = values.iter().filter(|v| v.is_none()).count();
    assert_eq!(facts.null_count(), Some(nulls as u64));
    assert_eq!(facts.integer_bounds(), Some((2, 4)));
    let proof = plan.resident_path(&[field], &session).unwrap();
    assert!(proof.covers(plan.rows()));
    assert_eq!(proof.null_counts().unwrap()[0], Some(Directory::STRIDE));
}

#[test]
fn shared_directory_derivation_preserves_lazy_layout_and_independent_facts() {
    let session = session();
    let original = Arc::new(
        Directory::lazy(root(1), 2, |_| panic!("opened a file"))
            .with_counts(vec![Count::new(3), Count::new(1)])
            .unwrap(),
    );
    let cached = original.clone();
    let object = Object {
        name: b"a".to_vec(),
        revision: vec![1],
    };
    let named = Arc::unwrap_or_clone(original)
        .with_objects([(7, object.clone())])
        .unwrap();
    let updated = named
        .clone()
        .with_counts(vec![Count::new(3), Count::new(6)])
        .unwrap();
    assert_eq!(named.count(&session).exact(), Some(4));
    assert_eq!(updated.count(&session).exact(), Some(9));
    assert_eq!(updated.objects().as_ref(), &[(7, object.clone())]);
    assert!(cached.objects().is_empty());
    let Shape::Concat {
        row_ends: a,
        children: Children::Lazy(left),
    } = cached.shape()
    else {
        panic!()
    };
    let Shape::Concat {
        row_ends: b,
        children: Children::Lazy(right),
    } = updated.shape()
    else {
        panic!()
    };
    assert!(Arc::ptr_eq(a, b) && Arc::ptr_eq(left, right));
    assert!(
        updated
            .clone()
            .with_objects([(7, object.clone()), (7, object)])
            .is_err()
    );
    for count in [
        Count {
            physical: 2,
            lower: 2,
            upper: 1,
        },
        Count {
            physical: 2,
            lower: 1,
            upper: 3,
        },
        Count::new(Directory::STRIDE + 1),
    ] {
        assert!(
            updated
                .clone()
                .with_counts(vec![Count::new(3), count])
                .is_err()
        );
    }
}
