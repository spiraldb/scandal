//! Random columns, predicates and scans, for the readers of any format.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::*;
use arrow_schema::{DataType, Field, TimeUnit};
use bytes::Bytes;
use scandal_next::compile::apply_bound_rebound;
use scandal_next::fields::Path;
use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Directory, Object, Plan, Span};
use scandal_next::scan::{Batch, Config, Progress, Query, Scan, Stats, Wanted};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray as VortexStruct};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{
    Expression, and, col, eq, gt, gt_eq, is_not_null, lit, lt, lt_eq, not, not_eq, or,
};
use vortex_session::VortexSession;

pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    pub fn pick<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())].clone()
    }
}

pub fn types() -> Vec<DataType> {
    use DataType::*;
    vec![
        Int32,
        Int64,
        Int8,
        UInt16,
        UInt64,
        Float32,
        Float64,
        Boolean,
        Utf8,
        Binary,
        FixedSizeBinary(5),
        Date32,
        Timestamp(TimeUnit::Microsecond, None),
        Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        Decimal128(7, 2),
        Decimal128(15, 2),
        Decimal128(30, 5),
    ]
}

/// Values that rise with the row, so that pages differ, or that do not.
pub fn column(rng: &mut Rng, dtype: &DataType, rows: usize, nullable: bool) -> ArrayRef {
    let nulls = if nullable {
        rng.pick(&[0, 1, 50, 97, 100])
    } else {
        0
    };
    let (sorted, distinct) = (rng.below(2) == 0, rng.pick(&[1_i64, 5, 100, 100_000]));
    let ints: Int64Array = (0..rows)
        .map(|row| {
            let noise = (rng.next() % distinct as u64) as i64;
            let value = if sorted {
                row as i64 / 10 + noise % 3
            } else {
                noise
            };
            (rng.below(100) >= nulls).then_some(value)
        })
        .collect();
    match dtype {
        DataType::Float32 | DataType::Float64 => {
            let odd = rng.below(2) == 0;
            let floats: Float64Array = ints
                .iter()
                .map(|v| {
                    v.map(|v| match rng.below(if odd { 40 } else { 1 }) {
                        1 => f64::NAN,
                        2 => -0.0,
                        3 => f64::NEG_INFINITY,
                        _ => v as f64 * 0.5 - 7.0,
                    })
                })
                .collect();
            arrow_cast::cast(&floats, dtype).unwrap()
        }
        DataType::Boolean => Arc::new(
            ints.iter()
                .map(|v| v.map(|v| v % 3 == 0))
                .collect::<BooleanArray>(),
        ),
        DataType::Utf8 | DataType::Binary => {
            // Some are too long for a statistic or a string view.
            let text = |v: i64| {
                format!(
                    "{}{v:06}",
                    if v % 7 == 0 {
                        "é".repeat(60)
                    } else {
                        String::new()
                    }
                )
            };
            let strings: StringArray = ints.iter().map(|v| v.map(text)).collect();
            arrow_cast::cast(&strings, dtype).unwrap()
        }
        DataType::FixedSizeBinary(5) => {
            let bytes = ints
                .iter()
                .map(|v| v.map(|v| format!("{:05}", v % 100_000).into_bytes()));
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes, 5).unwrap())
        }
        DataType::Decimal128(precision, scale) => {
            let values: Decimal128Array = ints
                .iter()
                .map(|v| v.map(|v| i128::from(v % 90_000) - 40))
                .collect();
            Arc::new(values.with_precision_and_scale(*precision, *scale).unwrap())
        }
        DataType::Int8 => arrow_cast::cast(
            &ints
                .iter()
                .map(|v| v.map(|v| v % 100 - 50))
                .collect::<Int64Array>(),
            dtype,
        )
        .unwrap(),
        DataType::UInt16 => arrow_cast::cast(
            &ints
                .iter()
                .map(|v| v.map(|v| v % 60_000))
                .collect::<Int64Array>(),
            dtype,
        )
        .unwrap(),
        DataType::Date32 => {
            arrow_cast::cast(&arrow_cast::cast(&ints, &DataType::Int32).unwrap(), dtype).unwrap()
        }
        _ => arrow_cast::cast(&ints, dtype).unwrap(),
    }
}

pub fn predicate(
    rng: &mut Rng,
    batch: &RecordBatch,
    session: &VortexSession,
    depth: usize,
) -> Expression {
    if depth > 0 && rng.below(3) > 0 {
        let sides = (
            predicate(rng, batch, session, depth - 1),
            predicate(rng, batch, session, depth - 1),
        );
        return if rng.below(3) == 0 {
            or(sides.0, sides.1)
        } else {
            and(sides.0, sides.1)
        };
    }
    let field = rng.below(batch.num_columns());
    comparison(
        rng,
        col(batch.schema().field(field).name().clone()),
        batch.column(field),
        session,
    )
}

/// Of a field with these values.
pub fn comparison(
    rng: &mut Rng,
    field: Expression,
    values: &ArrayRef,
    session: &VortexSession,
) -> Expression {
    match rng.below(12) {
        0 => return not(is_not_null(field)),
        1 => return is_not_null(field),
        _ => {}
    }
    let field_type = Field::new("", values.data_type().clone(), true);
    let array = session
        .arrow()
        .from_arrow_array(Arc::clone(values), &field_type)
        .unwrap();
    let mut ctx = session.create_execution_ctx();
    let values: Vec<_> = (0..20)
        .map(|_| {
            array
                .execute_scalar(rng.below(array.len()), &mut ctx)
                .unwrap()
        })
        .filter(|value| !value.is_null())
        .collect();
    let Some(value) = values.first() else {
        return is_not_null(field);
    };
    let compare = rng.pick(&[eq as fn(_, _) -> _, not_eq, lt, lt_eq, gt, gt_eq]);
    compare(field, lit(value.clone()))
}

fn slice(file: &Bytes, span: Span) -> ByteBuffer {
    ByteBuffer::from(file.slice(span.offset as usize..span.offset as usize + span.len as usize))
}

/// Runs to the end on one of two workers, with reads that complete in any order.
pub(super) fn drive(
    mut observe: impl FnMut(Span),
    rng: &mut Rng,
    scan: &Scan,
    files: &[Bytes],
) -> VortexResult<Vec<Batch>> {
    let (mut worker, _unused) = (scan.worker(), scan.worker());
    let (mut batches, mut flying) = (vec![], vec![]);
    loop {
        let mut idle = false;
        let action = worker.step(|| 0)?;
        if flying.len() < 8
            && matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(0)
        {
            flying.push(read);
            continue;
        }
        match action {
            Progress::Output(batch) => batches.push(batch),

            Progress::Continue => {}
            Progress::Idle => idle = true,
            Progress::Done => return Ok(batches),
        }
        assert!(!idle || !flying.is_empty(), "idle with nothing in flight");
        while !flying.is_empty() && (idle || rng.below(3) == 0) {
            let read = flying.swap_remove(rng.below(flying.len()));
            observe(read.span());
            let bytes = slice(&files[read.span().object as usize], read.span());
            read.complete(0, Ok(bytes));
            idle = false;
        }
    }
}

/// Of a file of the given length.
pub type Open = fn(u32, u64, &VortexSession) -> Cell<Arc<Plan>>;

pub fn scan(
    rng: &mut Rng,
    open: Open,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> VortexResult<(Vec<vortex_array::ArrayRef>, Stats)> {
    scan_paths(
        rng,
        open,
        file,
        filter,
        projection
            .iter()
            .map(|&field| FieldOrdinal(field).into())
            .collect(),
        session,
    )
}

pub fn scan_paths(
    rng: &mut Rng,
    open: Open,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: Vec<Path>,
    session: &VortexSession,
) -> VortexResult<(Vec<vortex_array::ArrayRef>, Stats)> {
    let plan = load(rng, open, file, session)?;
    let (batches, stats) = run(
        |_| {},
        rng,
        plan,
        std::slice::from_ref(file),
        filter,
        projection,
        Wanted::All,
        session,
    )?;
    Ok((
        batches.into_iter().map(|batch| batch.array).collect(),
        stats,
    ))
}

pub(super) fn load(
    rng: &mut Rng,
    open: Open,
    file: &Bytes,
    session: &VortexSession,
) -> VortexResult<Arc<Plan>> {
    let root = open(0, file.len() as u64, session);
    resolve(&root, file, rng, session)
}

pub fn resolve<const R: bool>(
    root: &Cell<Arc<Plan<R>>>,
    file: &Bytes,
    _rng: &mut Rng,
    session: &VortexSession,
) -> VortexResult<Arc<Plan<R>>> {
    Ok(Arc::clone(&*scandal_next::seam::load(
        root,
        session,
        |span| Ok(slice(file, span)),
    )?))
}

/// Files whose footers only the scan reads. The type comes from the first one, as if from a catalog.
#[allow(dead_code)]
pub fn scan_directory(
    rng: &mut Rng,
    open: Open,
    files: &[Bytes],
    filter: Option<&Expression>,
    projection: &[usize],
    limit: Option<u64>,
    session: &VortexSession,
) -> VortexResult<(Vec<Batch>, Stats)> {
    let dtype = load(rng, open, &files[0], session)?.dtype().clone();
    let cells = files
        .iter()
        .enumerate()
        .map(|(object, file)| open(object as u32, file.len() as u64, session))
        .collect();
    let projection = projection
        .iter()
        .map(|&field| FieldOrdinal(field).into())
        .collect();
    let mut sent = Vec::<Span>::new();
    run(
        |span| {
            for prior in &sent {
                assert!(
                    prior.object != span.object
                        || prior.offset + u64::from(prior.len) <= span.offset
                        || span.offset + u64::from(span.len) <= prior.offset,
                    "repeated bytes in {prior:?} and {span:?}"
                );
            }
            sent.push(span);
        },
        rng,
        Arc::new(Directory::plan(dtype, cells)),
        files,
        filter,
        projection,
        limit.map_or(Wanted::All, Wanted::First),
        session,
    )
}

/// In order.
#[expect(
    clippy::too_many_arguments,
    reason = "Keep the inputs to a single turn explicit."
)]
pub fn run(
    observe: impl FnMut(Span),
    rng: &mut Rng,
    plan: Arc<Plan>,
    files: &[Bytes],
    filter: Option<&Expression>,
    projection: Vec<Path>,
    wanted: Wanted,
    session: &VortexSession,
) -> VortexResult<(Vec<Batch>, Stats)> {
    let query = Query {
        rows: None,
        filter: filter.map(|filter| filter.bind(plan.dtype())).transpose()?,
        emit: scandal_next::fields::Path::project(plan.dtype(), projection)?,
        ordered: true,
        wanted,
    };
    let objects = (0..files.len())
        .map(|i| Object {
            name: i.to_le_bytes().to_vec(),
            revision: vec![],
        })
        .collect();
    let scan = Scan::open(
        plan,
        query,
        Config {
            memory: 1 << 24,
            objects,

            ..Config::new(session.clone())
        },
    )?;
    let batches = drive(observe, rng, &scan, files)?;
    Ok((batches, scan.stats()))
}

pub fn arrow(array: vortex_array::ArrayRef, session: &VortexSession) -> ArrayRef {
    let schema = session.arrow().to_arrow_schema(array.dtype()).unwrap();
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    array
        .execute_arrow(Some(&target), &mut session.create_execution_ctx())
        .unwrap()
}

/// The rows that a scan of `batch` should return.
pub fn expected(
    batch: &RecordBatch,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> ArrayRef {
    let target = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let mut ctx = session.create_execution_ctx();
    let whole = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch.clone())), &target)
        .unwrap();
    let names: Vec<_> = projection
        .iter()
        .map(|&c| whole.dtype().as_struct_fields().names()[c].clone())
        .collect();
    let mut want = whole
        .clone()
        .execute::<VortexStruct>(&mut ctx)
        .unwrap()
        .project(&names)
        .unwrap()
        .into_array();
    if let Some(filter) = filter {
        let keep =
            apply_bound_rebound(whole.clone(), &filter.bind(whole.dtype()).unwrap()).unwrap();
        let keep = keep
            .execute::<BoolArray>(&mut ctx)
            .unwrap()
            .to_mask_fill_null_false(&mut ctx)
            .unwrap();
        want = want.filter(keep).unwrap();
    }
    arrow(want, session)
}

/// Check metadata and both decode paths before choosing a predicate.
pub fn audit(open: Open, file: &Bytes, batch: &RecordBatch, session: &VortexSession, seed: u64) {
    let rows = scandal_next::audit::file(open(0, file.len() as u64, session), file, session)
        .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    assert_eq!(rows.len(), batch.num_rows(), "seed {seed}");
    let all = (0..batch.num_columns()).collect::<Vec<_>>();
    let want = expected(batch, None, &all, session);
    assert!(same_rows(&arrow(rows, session), &want), "audit seed {seed}");
}

/// All batches as one, in the form of `want`.
pub fn concat(
    batches: Vec<vortex_array::ArrayRef>,
    want: &ArrayRef,
    session: &VortexSession,
) -> ArrayRef {
    let batches: Vec<_> = batches
        .into_iter()
        .map(|batch| arrow(batch, session))
        .collect();
    let batches: Vec<_> = batches.iter().map(|batch| batch.as_ref()).collect();
    if batches.is_empty() {
        want.slice(0, 0)
    } else {
        arrow_select::concat::concat(&batches).unwrap()
    }
}

/// Unlike `==`, NaN equals itself and the zeros differ.
pub fn same_rows(a: &ArrayRef, b: &ArrayRef) -> bool {
    let rows = |array: &ArrayRef| {
        let columns = array.as_struct().columns().to_vec();
        let fields = columns
            .iter()
            .map(|c| arrow_row::SortField::new(c.data_type().clone()))
            .collect();
        arrow_row::RowConverter::new(fields)
            .unwrap()
            .convert_columns(&columns)
            .unwrap()
    };
    rows(a).iter().eq(rows(b).iter())
}

#[allow(dead_code)]
pub fn list_source(batch: &RecordBatch, session: &VortexSession) -> vortex_array::ArrayRef {
    session
        .arrow()
        .from_arrow_array(batch.column(0).clone(), batch.schema().field(0))
        .unwrap()
}
