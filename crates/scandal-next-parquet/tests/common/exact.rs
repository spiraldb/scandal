//! Run the same scalar query on the original reader and after changing its facts.
use crate::common::{Open, Rng, column, drive, load};
use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use scandal::plan::FieldOrdinal;
use scandal::plan::{AggRequest, Emit, IntegerSum, SumWidth};
use scandal_next::scan::{Config, Query, Scan, Stats, Wanted};
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min};
use vortex_array::arrays::StructArray as VortexStruct;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{col, gt_eq, lit};
use vortex_session::VortexSession;

pub fn aggregate(
    open: Open,
    file: &Bytes,
    session: &VortexSession,
    name: &str,
    threshold: Option<i64>,
    sum: bool,
) -> (Vec<Vec<Scalar>>, Stats) {
    let mut rng = Rng(17);
    let plan = load(&mut rng, open, file, session).unwrap();
    let fields = plan.dtype().as_struct_fields();
    let index = fields
        .find(name)
        .unwrap_or_else(|| panic!("{name} missing in {fields:?}"));
    let field = |func| AggRequest::top_field(plan.dtype(), FieldOrdinal(index), func).unwrap();
    let mut requests = vec![
        field(Min.bind(Default::default())),
        field(Max.bind(Default::default())),
        field(Count.bind(vortex_array::aggregate_fn::NumericalAggregateOpts::include_nans())),
    ];
    let dtype = requests[0].input_dtype();
    if sum {
        let width = if dtype.is_unsigned_int() {
            SumWidth::Wrapping
        } else {
            SumWidth::Wide
        };
        requests.push(field(IntegerSum.bind(width)));
    }
    let filter = threshold.map(|v| {
        gt_eq(
            col(name.to_owned()),
            lit(Scalar::from(v).cast(&dtype).unwrap()),
        )
        .bind(plan.dtype())
        .unwrap()
    });
    let query = Query {
        rows: None,
        filter,
        emit: Emit::scalar_aggregate(requests),
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(
        plan,
        query,
        Config {
            engine: scandal_next::scan::Engine::Cursor,
            objects: (0..1u8)
                .map(|i| scandal_next::plan::Object {
                    name: vec![i],
                    revision: vec![],
                })
                .collect(),
            ..Config::new(session.clone())
        },
    )
    .unwrap();
    let trace = std::env::var_os("EXACT_TRACE").is_some();
    let batches = drive(
        |span| {
            if trace {
                eprintln!("{span:?}")
            }
        },
        &mut rng,
        &scan,
        std::slice::from_ref(file),
    )
    .unwrap();
    let mut ctx = session.create_execution_ctx();
    let answers = batches
        .into_iter()
        .map(|batch| {
            let partial = batch.array.execute::<VortexStruct>(&mut ctx).unwrap();
            partial
                .iter_unmasked_fields()
                .map(|a| a.execute_scalar(0, &mut ctx).unwrap())
                .collect()
        })
        .collect();
    (answers, scan.stats())
}

#[allow(dead_code)]
pub fn measure(open: Open, session: &VortexSession) {
    let bytes = Bytes::from(std::fs::read(std::env::var("EXACT_FILE").unwrap()).unwrap());
    let name = std::env::var("EXACT_FIELD").unwrap();
    let mid = std::env::var("EXACT_MID").unwrap().parse().unwrap();
    for sum in [true, false] {
        for filter in [None, Some(0), Some(mid)] {
            let (answers, stats) = aggregate(open, &bytes, session, &name, filter, sum);
            eprintln!(
                "{name} {sum} {filter:?} reads={} bytes={} opened={} bridged={} partials={answers:?}",
                stats.reads, stats.bytes_read, stats.leaves_opened, stats.bytes_bridged
            );
        }
    }
}

pub fn constant(open: Open, session: &VortexSession, write: impl Fn(u64, &RecordBatch) -> Bytes) {
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(Int32Array::from(vec![17; 300])) as ArrayRef)])
            .unwrap();
    for seed in 0..12 {
        let file = write(seed, &batch);
        let (answers, stats) = aggregate(open, &file, session, "x", None, true);
        if stats.leaves_opened == 0 {
            assert_eq!(answers.len(), 1);
            assert_eq!(answers[0][0], 17i32.into());
            assert_eq!(answers[0][1], 17i32.into());
            assert_eq!(answers[0][2], 300u64.into());
            assert_eq!(
                answers[0][3]
                    .as_decimal()
                    .decimal_value()
                    .unwrap()
                    .cast::<i128>(),
                Some(5100)
            );
            return;
        }
    }
    panic!("no constant file answered from metadata")
}

pub fn random(
    open: Open,
    session: &VortexSession,
    write: impl Fn(&mut Rng, &RecordBatch) -> Bytes,
) {
    let mut ctx = session.create_execution_ctx();
    for ty in [
        DataType::Date32,
        DataType::Decimal128(15, 2),
        DataType::Utf8,
        DataType::Float64,
        DataType::Int32,
    ] {
        for seed in 0..16 {
            let mut rng = Rng(seed);
            let data = column(&mut rng, &ty, 300, true);
            let batch = RecordBatch::try_from_iter([("x", data.clone())]).unwrap();
            let file = write(&mut rng, &batch);
            let sum = ty == DataType::Int32;
            let (partials, _) = aggregate(open, &file, session, "x", None, sum);
            let array = session
                .arrow()
                .from_arrow_array(data, &Field::new("x", ty.clone(), true))
                .unwrap();
            let rows: Vec<_> = (0..array.len())
                .map(|i| array.execute_scalar(i, &mut ctx).unwrap())
                .filter(|v| !v.is_null())
                .collect();
            let count: u64 = partials
                .iter()
                .map(|p| p[2].as_primitive().as_::<u64>().unwrap())
                .sum();
            assert_eq!(count, rows.len() as u64, "{ty} seed {seed}");
            let ordinary = rows
                .iter()
                .filter(|v| !v.dtype().is_float() || !v.as_primitive().is_nan());
            for index in 0..2 {
                let best = |a: &Scalar, b: &Scalar| if index == 0 { a < b } else { a > b };
                let expected = ordinary
                    .clone()
                    .reduce(|a, b| if best(a, b) { a } else { b });
                let got = partials
                    .iter()
                    .map(|p| &p[index])
                    .filter(|v| !v.is_null())
                    .reduce(|a, b| if best(a, b) { a } else { b });
                assert_eq!(got, expected, "{ty} seed {seed}, side {index}");
            }
            if sum {
                let expected = rows
                    .iter()
                    .map(|v| i128::from(v.as_primitive().as_::<i32>().unwrap()))
                    .reduce(|a, b| a + b);
                let got = partials
                    .iter()
                    .filter_map(|p| p[3].as_decimal().decimal_value()?.cast::<i128>())
                    .reduce(|a, b| a + b);
                assert_eq!(got, expected, "seed {seed}");
            }
        }
    }
}
