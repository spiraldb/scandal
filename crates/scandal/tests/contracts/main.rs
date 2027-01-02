//! What any engine must answer, and which bytes it may not need for it.
use std::sync::{Arc, LazyLock};

use scandal::FieldOrdinal;
use scandal::condition::MembershipClause;
use scandal::condition::{Advice, Membership, Zone, ZoneTable};
use scandal::fields::Path;
use scandal::kernel::RowSet;
use scandal::plan::Emit;
use scandal::plan::{Cell, Children, ColumnPlan, Object, Plan};
use scandal::scan::{LinkEstimate, Query, Stats, Wanted};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, binary, col, compare_with_mode, gt, lit};
use vortex_functions::expr::dynamic;

mod aggregate;
mod counts;
mod custom;
mod deleted_lists;
mod deletes;
mod grouping;
mod guards;
#[path = "../support/image.rs"]
mod image;
mod lists;
mod nested;
mod validity;

static SESSION: LazyLock<vortex_session::VortexSession> =
    LazyLock::new(scandal::session::new_scan_session);

fn ints(values: impl IntoIterator<Item = i64>) -> Arc<ColumnPlan> {
    ColumnPlan::resident(PrimitiveArray::from_iter(values).into_array())
}

fn group(columns: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let names = ["a", "b", "c"].into_iter().take(columns.len()).collect();
    let dtype = DType::Struct(
        StructFields::new(names, columns.iter().map(|c| c.dtype().clone()).collect()),
        Nullability::NonNullable,
    );
    Arc::new(Plan::group(columns[0].rows(), dtype, Children::resident(columns)).unwrap())
}

fn lt(field: &'static str, n: i64) -> Expression {
    compare_with_mode(
        CompareOperator::Lt,
        CompareMode::TOTAL_ORDER,
        col(field),
        lit(n),
    )
}

fn zoned() -> Arc<ColumnPlan> {
    let a = ints(7..15);
    let zones = ZoneTable::from_zones(
        a.dtype().clone(),
        vec![8].into(),
        &[Zone {
            min: Some(7i64.into()),
            ..Zone::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    Arc::new(
        Plan::array(8, a.dtype().clone(), Cell::ready(0u8), |_| {
            Ok(PrimitiveArray::from_iter(7i64..15).into_array())
        })
        .with_zones(Cell::ready(zones)),
    )
}

/// The rows of a scan and where each of its reads starts.
fn run(
    plan: Arc<Plan>,
    emit: Emit,
    filter: Option<Expression>,
    wanted: Wanted,
) -> (Vec<Vec<Scalar>>, Vec<u64>) {
    run_on(plan, emit, filter, wanted, LinkEstimate::LOCAL_DISK)
}

// Isolate transfer cost in tests that need an optional map to win.
const NO_WAIT: LinkEstimate = LinkEstimate {
    latency_ns: 0,
    ..LinkEstimate::LOCAL_DISK
};

fn run_on(
    plan: Arc<Plan>,
    emit: Emit,
    filter: Option<Expression>,
    wanted: Wanted,
    link: LinkEstimate,
) -> (Vec<Vec<Scalar>>, Vec<u64>) {
    let filter = filter.map(|e| e.bind(plan.dtype()).unwrap());
    let query = Query {
        rows: None,
        filter,
        emit,
        ordered: true,
        wanted,
    };
    let mut reads = vec![];
    let setup = image::Setup {
        link: Some(link),
        sources: image::one(b"test"),
        ..Default::default()
    };
    let out = image::scan(plan, query, &SESSION, setup, |_, span| {
        reads.push(span.start);
        Ok(ByteBuffer::from(vec![0; (span.end - span.start) as usize]))
    })
    .unwrap();
    (rows_of(out), reads)
}

fn rows_of(out: image::Answer) -> Vec<Vec<Scalar>> {
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut rows = vec![];
    for batch in out.batches {
        let array = batch.array.execute::<StructArray>(&mut ctx).unwrap();
        for i in 0..array.len() {
            rows.push(
                (0..array.dtype().as_struct_fields().nfields())
                    .map(|j| array.unmasked_field(j).execute_scalar(i, &mut ctx).unwrap())
                    .collect(),
            );
        }
    }
    rows
}

/// DuckDB differential seed 94. Column zero and the delete flag are
/// both Boolean and have ordinal zero in their respective schemas.
#[test]
fn catalog_facts_do_not_describe_the_delete_flag() {
    let flags = ColumnPlan::resident(BoolArray::from_iter([true, true]).into_array());
    let file = group(vec![flags.clone(), ints([10, 11])]);
    let file = Arc::new(Plan::deleting(file, Cell::ready(RowSet::from_range(1..2))).unwrap());
    let zones = ZoneTable::from_zones(
        flags.dtype().clone(),
        vec![2, 4].into(),
        &[
            Zone {
                min: Some(true.into()),
                null_count: Some(0),
                ..Default::default()
            },
            Zone {
                min: Some(true.into()),
                null_count: Some(0),
                ..Default::default()
            },
        ],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let table = Cell::ready(zones);
    let plan = Plan::concat(file.dtype().clone(), vec![file.clone(), file])
        .unwrap()
        .with_field_zones(move |path| (path == [FieldOrdinal(0)]).then(|| table.clone()));
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap();
    let (rows, _) = run(Arc::new(plan), emit, Some(col("a")), Wanted::All);
    assert_eq!(rows, vec![vec![10i64.into()], vec![10i64.into()]]);
}

#[derive(Debug)]
struct SevenAbsent;

impl Membership for SevenAbsent {
    fn excludes(&self, clause: &MembershipClause) -> bool {
        clause.literals == [Scalar::from(7i64)]
    }
}

#[test]
fn file_bloom_can_exclude_all_groups_before_describing_them() {
    let field = ints([0]).dtype().clone();
    let schema = group(vec![ints([0]), ints([0])]).dtype().clone();
    let table = ZoneTable::from_zones(
        field,
        [30].into(),
        &[Zone::default()],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap()
    .with_membership(SevenAbsent);
    let bloom = Cell::ready(table);
    let file = Plan::groups(schema.clone(), [10, 30].into(), |_, _, _| {
        panic!("visited an excluded group")
    })
    .unwrap()
    .with_objects([(
        0,
        Object {
            name: vec![1],
            revision: vec![1],
        },
    )])
    .unwrap();
    let plan = Plan::concat(schema.clone(), vec![Arc::new(file)])
        .unwrap()
        .with_membership(move |path| (path == [FieldOrdinal(1)]).then(|| bloom.clone()));
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let filter = compare_with_mode(
        CompareOperator::Eq,
        CompareMode::TOTAL_ORDER,
        col("b"),
        lit(7i64),
    );
    let before = group(vec![ints([99]), ints([7])]);
    let nested = Plan::concat(schema, vec![before, Arc::new(plan)]).unwrap();
    let (rows, reads) = run(Arc::new(nested), emit, Some(filter), Wanted::All);
    assert_eq!(rows, vec![vec![Scalar::from(99i64)]]);
    assert!(reads.is_empty());
}

#[test]
fn profile_distinguishes_zero_from_unmeasured_work() {
    let stats = Stats::default();
    let metrics = stats
        .metrics()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(metrics.get("reads"), Some(&0));
    for name in [
        "late_rejections",
        "max_pages_per_column",
        "rows_decoded_0",
        "late_tests_0",
        "aggregate_work_0",
    ] {
        assert_eq!(
            metrics.get(name),
            cfg!(feature = "counters").then_some(&0),
            "{name}"
        );
    }
}
