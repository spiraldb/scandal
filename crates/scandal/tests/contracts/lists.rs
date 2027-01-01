use super::*;
use scandal::condition::InclusiveUpper;
use scandal::plan::Span;
use scandal::plan::{AggRequest, Emit, UnnestNullHandling, UnnestSpec};
use vortex_array::aggregate_fn::fns::{max::Max, sum::Sum};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::FieldPath;
use vortex_array::scalar::Scalar;
use vortex_error::vortex_err;
use vortex_expr::{Lambda, get_item, not, pack, root, var};
use vortex_functions::expr::{in_list, is_null, list_contains, list_length, list_transform};

fn project(p: &Plan, e: Expression) -> Emit {
    Emit::Project(
        pack([("x", e)], Nullability::NonNullable)
            .bind(p.dtype())
            .unwrap(),
    )
}

fn page(at: u64, base: i64) -> Arc<ColumnPlan> {
    Arc::new(ColumnPlan::array(
        4,
        ints([0]).dtype().clone(),
        Span {
            object: 0,
            offset: at,
            len: 4096,
        },
        move |_| Ok(PrimitiveArray::from_iter(base..base + 4).into_array()),
    ))
}

fn lists(elements: Arc<ColumnPlan>, offsets: &[i64]) -> Arc<Plan> {
    let dt = DType::List(Arc::new(elements.dtype().clone()), Nullability::NonNullable);
    let xs = ColumnPlan::list(dt, ints(offsets.iter().copied()), elements, None).unwrap();
    group(vec![Arc::new(xs)])
}

#[test]
fn limited_reductions_admit_only_exact_visible_rows() {
    let z = Zone {
        min: Some(1i64.into()),
        upper: Some(InclusiveUpper(4i64.into())),
        max_exact: true,
        null_count: Some(0),
        ..Default::default()
    };
    let stats = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![4].into(),
        &[z],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let p = group(vec![
        Arc::new(
            Arc::try_unwrap(page(0, 1))
                .ok()
                .unwrap()
                .with_zones(Cell::ready(stats)),
        ),
        ints([0, 1, 2, 3]),
    ]);
    let max =
        AggRequest::top_field(p.dtype(), FieldOrdinal(0), Max.bind(Default::default())).unwrap();
    let emit = Emit::scalar_aggregate(vec![AggRequest::row_count(), max]);
    let (rows, reads) = run(p.clone(), emit.clone(), Some(lt("b", 5)), Wanted::First(2));
    assert_eq!(rows[0][0], 2u64.into());
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(2));
    assert_eq!(reads, [0]);
    let p = Arc::new(Plan::deleting(p, Cell::ready(RowSet::from_range(1..2))).unwrap());
    let (rows, _) = run(
        p.clone(),
        emit.clone(),
        Some(gt(col("b"), lit(0i64))),
        Wanted::First(1),
    );
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(3));
    let (rows, reads) = run(p, emit, None, Wanted::First(0));
    assert!(reads.is_empty() && rows[0][1].is_null());
    assert_eq!(rows[0][0], 0u64.into());
}

#[test]
fn reduction_ignores_moving_advice_and_enforces_exact_filter() {
    let p = group(vec![zoned()]);
    let expr = dynamic(
        CompareOperator::Lt,
        || Some(0i64.into()),
        ints([1]).dtype().clone(),
        true,
        col("a"),
    );
    let advice = Advice::new(expr.bind(p.dtype()).unwrap()).unwrap();
    let count = Emit::scalar_aggregate(vec![AggRequest::row_count()]);
    let (rows, _) = run(
        p.clone(),
        count.clone(),
        None,
        Wanted::Candidates(vec![advice]),
    );
    assert_eq!(rows[0][0], 8u64.into());
    let (rows, _) = run(p, count, Some(lt("a", 0)), Wanted::All);
    assert_eq!(rows[0][0], 0u64.into());
}

#[test]
fn length_output_and_test_never_read_elements() {
    let p = lists(page(0, 1), &[0, 0, 3, 4]);
    let len = list_length(col("a"));
    let (rows, reads) = run(
        p.clone(),
        project(&p, len.clone()),
        Some(gt(len, lit(0u64))),
        Wanted::All,
    );
    assert_eq!(rows, vec![vec![3u64.into()], vec![1u64.into()]]);
    assert!(reads.is_empty());
    let (rows, reads) = run(p.clone(), project(&p, is_null(col("a"))), None, Wanted::All);
    assert_eq!(rows, vec![vec![false.into()]; 3]);
    assert!(reads.is_empty());
}

#[test]
fn sum_lengths_counts_elements_without_values() {
    let p = lists(page(0, 1), &[0, 0, 3, 4]);
    let req = AggRequest::expr(
        list_length(col("a")).bind(p.dtype()).unwrap(),
        Sum.bind(NumericalAggregateOpts::default()),
    );
    let (rows, reads) = run(p, Emit::scalar_aggregate(vec![req]), None, Wanted::All);
    assert_eq!(rows[0][0].as_primitive().as_::<u64>(), Some(4));
    assert!(reads.is_empty());
}

fn quantifier(any: bool) -> Expression {
    let body = if any {
        gt(var("x"), lit(2i64))
    } else {
        gt(var("x"), lit(1i64))
    };
    let test = in_list(
        lit(any),
        list_transform(col("a"), Lambda::new(["x"], body).unwrap()),
    );
    if any { test } else { not(test) }
}

#[test]
fn a_witness_retires_the_remaining_pages_of_a_parent() {
    let elements =
        Arc::new(Plan::concat(ints([1]).dtype().clone(), vec![page(0, 1), page(8192, 5)]).unwrap());
    let p = lists(elements, &[0, 8, 8]);
    for (e, expected) in [
        (quantifier(true), [true, false]),
        (quantifier(false), [false, true]),
        (in_list(lit(2i64), col("a")), [true, false]),
        (list_contains(col("a"), lit(2i64)), [true, false]),
    ] {
        let (rows, reads) = run(p.clone(), project(&p, e), None, Wanted::All);
        assert_eq!(rows, expected.map(|x| vec![Scalar::from(x)]));
        assert_eq!(reads, [0]);
    }
}

#[test]
fn element_zones_only_cover_their_elements() {
    let zone = |n: i64| Zone {
        min: Some(n.into()),
        upper: Some(InclusiveUpper((n + 3).into())),
        null_count: Some(0),
        ..Default::default()
    };
    let dt = ints([0]).dtype().clone();
    let zones = ZoneTable::from_zones(
        dt.clone(),
        vec![4, 8].into(),
        &[zone(1), zone(5)],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let elements = Plan::concat(dt, vec![page(0, 1), page(8192, 5)])
        .unwrap()
        .with_zones(Cell::ready(zones));
    let p = lists(Arc::new(elements), &[0, 3, 6, 8]);
    let (rows, reads) = run(
        p.clone(),
        project(&p, list_contains(col("a"), lit(5i64))),
        None,
        Wanted::All,
    );
    assert_eq!(
        rows,
        vec![vec![false.into()], vec![true.into()], vec![false.into()]]
    );
    assert_eq!(reads, [8192]);
}

#[test]
fn transform_selects_one_field() {
    let dt = DType::Struct(
        StructFields::new(
            ["x", "y"].into_iter().collect(),
            vec![ints([1]).dtype().clone(); 2],
        ),
        Nullability::NonNullable,
    );
    let points = ColumnPlan::structure(
        4,
        dt,
        Children::resident(vec![page(0, 1), page(8192, 5)]),
        None,
    )
    .unwrap();
    let p = lists(Arc::new(points), &[0, 1, 4]);
    let e = list_transform(
        col("a"),
        Lambda::new(["pt"], get_item("y", var("pt"))).unwrap(),
    );
    let (rows, reads) = run(p.clone(), project(&p, e), None, Wanted::All);
    assert_eq!(reads, [8192]);
    assert_eq!(
        rows[1][0].as_list().elements().unwrap(),
        [6i64.into(), 7i64.into(), 8i64.into()]
    );
}

#[test]
fn unnest_applies_the_cap_in_passing_element_order() {
    let elements =
        Arc::new(Plan::concat(ints([1]).dtype().clone(), vec![page(0, 1), page(8192, 5)]).unwrap());
    let p = lists(elements, &[0, 2, 4, 8]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let emit = Emit::unnest(
        UnnestSpec::new(
            path,
            pack([("x", col("a"))], Nullability::NonNullable)
                .bind(&row)
                .unwrap(),
        )
        .with_element_filter(gt(root(), lit(2i64)).bind(ints([1]).dtype()).unwrap()),
    );
    let (rows, reads) = run(p, emit, None, Wanted::First(2));
    assert_eq!(rows, vec![vec![3i64.into()], vec![4i64.into()]]);
    assert_eq!(reads, [0]);
}

#[test]
fn failed_element_zone_falls_back_to_reading_elements() {
    let stats = Cell::<ZoneTable>::read(
        Span {
            object: 0,
            offset: 20_000,
            len: 32,
        },
        |_| Err(vortex_err!("invalid optional map")),
    );
    let elements = Arc::try_unwrap(page(0, 1)).ok().unwrap().with_zones(stats);
    let p = lists(Arc::new(elements), &[0, 1, 4]);
    let (rows, reads) = run_on(
        p.clone(),
        project(&p, quantifier(true)),
        None,
        Wanted::All,
        NO_WAIT,
    );
    assert_eq!(rows, [vec![false.into()], vec![true.into()]]);
    assert_eq!(reads, [20_000, 0]);
}

#[test]
fn element_field_proof_uses_its_own_path() {
    let dt = ints([1]).dtype().clone();
    let zone = Zone {
        min: Some(1i64.into()),
        upper: Some(InclusiveUpper(4i64.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let stats = ZoneTable::from_zones(
        dt.clone(),
        vec![4].into(),
        &[zone],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let x = Arc::try_unwrap(page(0, 1))
        .ok()
        .unwrap()
        .with_zones(Cell::ready(stats));
    let pair = DType::Struct(
        StructFields::new(["x", "y"].into_iter().collect(), vec![dt; 2]),
        Nullability::NonNullable,
    );
    let elements = Plan::structure(
        4,
        pair,
        Children::resident(vec![Arc::new(x), page(8192, 5)]),
        None,
    )
    .unwrap();
    let p = lists(Arc::new(elements), &[0, 2, 2, 4]);
    let test = gt(get_item("x", var("pt")), lit(0i64));
    let e = in_list(
        lit(true),
        list_transform(col("a"), Lambda::new(["pt"], test).unwrap()),
    );
    let (rows, reads) = run(p.clone(), project(&p, e), None, Wanted::All);
    assert_eq!(
        rows,
        [vec![true.into()], vec![false.into()], vec![true.into()]]
    );
    assert!(reads.is_empty(), "{reads:?}");
}

#[test]
fn a_resident_element_proof_wins_before_a_cold_map() {
    let zone = Zone {
        min: Some(5i64.into()),
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![4].into(),
        &[zone],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let other = table.clone();
    let cold = Cell::read(
        Span {
            object: 0,
            offset: 20_000,
            len: 32,
        },
        move |_| Ok(scandal::plan::Step::Ready(other.clone(), 0)),
    );
    let elements = Arc::try_unwrap(page(0, 5))
        .ok()
        .unwrap()
        .with_zones(cold)
        .with_zones(Cell::ready(table));
    let p = lists(Arc::new(elements), &[0, 1, 4]);
    let (rows, reads) = run(p.clone(), project(&p, quantifier(true)), None, Wanted::All);
    assert_eq!(rows, [vec![true.into()], vec![true.into()]]);
    assert!(reads.is_empty(), "{reads:?}");
}

#[test]
fn unnest_describes_only_the_passing_output_page() {
    let dt = ints([1]).dtype().clone();
    let lazy = |at, base| {
        let values = page(at, base);
        let bytes = Span {
            object: 0,
            offset: at + 8192,
            len: 32,
        };
        Arc::new(Plan::packed(
            4,
            dt.clone(),
            Cell::read(bytes, move |_| {
                Ok(scandal::plan::Step::Ready(values.clone(), 0))
            }),
        ))
    };
    let y = Arc::new(Plan::concat(dt.clone(), vec![lazy(0, 1), lazy(32_768, 5)]).unwrap());
    let pair = DType::Struct(
        StructFields::new(["x", "y"].into_iter().collect(), vec![dt; 2]),
        Nullability::NonNullable,
    );
    let elements = Plan::structure(
        8,
        pair.clone(),
        Children::resident(vec![ints(1..9), y]),
        None,
    )
    .unwrap();
    let p = lists(Arc::new(elements), &[0, 3, 6, 8]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let output = pack([("v", get_item("y", col("a")))], Nullability::NonNullable)
        .bind(&row)
        .unwrap();
    let emit = Emit::unnest(
        UnnestSpec::new(path, output)
            .with_element_filter(gt(col("x"), lit(4i64)).bind(&pair).unwrap()),
    );
    let (rows, reads) = run(p, emit, None, Wanted::First(2));
    assert_eq!(rows, [vec![5i64.into()], vec![6i64.into()]]);
    assert_eq!(reads, [40_960, 32_768]);
}

#[test]
fn a_fetched_element_proof_applies_only_to_elements() {
    let zone = Zone {
        min: Some(5i64.into()),
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![4].into(),
        &[zone],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let cold = Cell::read(
        Span {
            object: 0,
            offset: 20_000,
            len: 32,
        },
        move |_| Ok(scandal::plan::Step::Ready(table.clone(), 0)),
    );
    let elements = Arc::try_unwrap(page(0, 5)).ok().unwrap().with_zones(cold);
    let p = lists(Arc::new(elements), &[0, 1, 4]);
    let (rows, reads) = run_on(
        p.clone(),
        project(&p, quantifier(true)),
        None,
        Wanted::All,
        NO_WAIT,
    );
    assert_eq!(rows, [vec![true.into()], vec![true.into()]]);
    assert_eq!(reads, [20_000]);
}

#[test]
fn a_witness_only_retires_its_own_parent() {
    let elements = Arc::new(
        Plan::concat(
            ints([1]).dtype().clone(),
            vec![page(0, 1), page(8192, 5), page(16384, 9)],
        )
        .unwrap(),
    );
    let p = lists(elements, &[0, 8, 12]);
    let test = list_contains(col("a"), lit(2i64));
    let (rows, reads) = run(p.clone(), project(&p, test.clone()), None, Wanted::All);
    assert_eq!(rows, [vec![true.into()], vec![false.into()]]);
    assert_eq!(reads, [0, 16384]);

    // The sibling observes every element, even those past the witness.
    let emit = Emit::Project(
        pack(
            [("hit", test), ("list", col("a"))],
            Nullability::NonNullable,
        )
        .bind(p.dtype())
        .unwrap(),
    );
    let (rows, _) = run(p, emit, None, Wanted::All);
    assert_eq!(
        rows[0][1].as_list().elements().unwrap(),
        (1i64..=8).map(Scalar::from).collect::<Vec<_>>()
    );
}

#[test]
fn post_filter_can_reject_the_entire_first_element_page() {
    let elements =
        Arc::new(Plan::concat(ints([1]).dtype().clone(), vec![page(0, 1), page(8192, 5)]).unwrap());
    let p = lists(elements, &[0, 8]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let emit = Emit::unnest(
        UnnestSpec::new(
            path,
            pack([("x", col("a"))], Nullability::NonNullable)
                .bind(&row)
                .unwrap(),
        )
        .with_post_filter(gt(col("a"), lit(4i64)).bind(&row).unwrap()),
    );
    let (rows, _) = run(p, emit, None, Wanted::First(2));
    assert_eq!(rows, vec![vec![5i64.into()], vec![6i64.into()]]);
}

#[test]
fn unnest_limit_counts_repeated_views_after_post_filter() {
    let values = ints([1, 2, 3, 4]);
    let dtype = DType::List(Arc::new(values.dtype().clone()), Nullability::NonNullable);
    let views = ColumnPlan::list(
        dtype.clone(),
        ints([1, 0, 1]),
        values,
        Some(ints([3, 2, 2])),
    )
    .unwrap();
    let ids = ints([10, 20, 30]);
    let schema = DType::struct_(
        [("items", dtype), ("#row", ids.dtype().clone())],
        Nullability::NonNullable,
    );
    let plan =
        Arc::new(Plan::group(3, schema, Children::resident(vec![Arc::new(views), ids])).unwrap());
    let path = FieldPath::from_name("items");
    let row = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let project = pack(
        [("id", col("#row")), ("item", col("items"))],
        Nullability::NonNullable,
    )
    .bind(&row)
    .unwrap();
    let spec = UnnestSpec::new(path, project)
        .with_post_filter(gt(col("items"), lit(1i64)).bind(&row).unwrap());
    let (out, _) = run(plan, Emit::unnest(spec), None, Wanted::First(5));
    let pair = |id: i64, item: i64| vec![Scalar::from(id), Scalar::from(item)];
    assert_eq!(
        out,
        [
            pair(10, 2),
            pair(10, 3),
            pair(10, 4),
            pair(20, 2),
            pair(30, 2)
        ]
    );
}

#[test]
fn unnest_limit_skips_elements_hidden_by_a_null_struct() {
    let items = ints([10, 20]);
    let ty = DType::List(Arc::new(items.dtype().clone()), Nullability::NonNullable);
    let lists = ColumnPlan::list(ty.clone(), ints([0, 1, 2]), items, None).unwrap();
    let outer = ColumnPlan::structure(
        2,
        DType::struct_([("items", ty)], Nullability::Nullable),
        Children::resident(vec![Arc::new(lists)]),
        Some(ColumnPlan::resident(
            BoolArray::from_iter([false, true]).into_array(),
        )),
    )
    .unwrap();
    let p = group(vec![Arc::new(outer)]);
    let path = FieldPath::from_name("a").push("items");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let output = pack(
        [("v", get_item("items", col("a")))],
        Nullability::NonNullable,
    )
    .bind(&row)
    .unwrap();
    let (rows, _) = run(
        p,
        Emit::unnest(UnnestSpec::new(path, output)),
        None,
        Wanted::First(1),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(20));
}

#[test]
fn unnest_later_conjunct_can_exclude_element_pages() {
    let dt = ints([0]).dtype().clone();
    let stats = ZoneTable::from_zones(
        dt.clone(),
        vec![4].into(),
        &[Zone {
            min: Some(1i64.into()),
            upper: Some(InclusiveUpper(4i64.into())),
            max_exact: true,
            null_count: Some(0),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let y = Arc::try_unwrap(page(0, 1))
        .ok()
        .unwrap()
        .with_zones(Cell::ready(stats));
    let pair = DType::struct_([("x", dt.clone()), ("y", dt)], Nullability::NonNullable);
    let elements = ColumnPlan::structure(
        4,
        pair.clone(),
        Children::resident(vec![ints(1..5), Arc::new(y)]),
        None,
    )
    .unwrap();
    let p = lists(Arc::new(elements), &[0, 1, 4]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let output = pack([("v", get_item("x", col("a")))], Nullability::NonNullable)
        .bind(&row)
        .unwrap();
    let filter = vortex_expr::and(gt(col("x"), lit(1i64)), gt(col("y"), lit(4i64)))
        .bind(&pair)
        .unwrap();
    let emit = Emit::unnest(UnnestSpec::new(path, output).with_element_filter(filter));
    let (rows, reads) = run(p, emit, None, Wanted::All);
    assert!(rows.is_empty());
    assert!(reads.is_empty(), "{reads:?}");
}

#[test]
fn observed_output_and_filters_share_the_full_element_schema() {
    let dtype = DType::Struct(
        StructFields::new(
            ["guard", "unused", "value"].into_iter().collect(),
            vec![ints([1]).dtype().clone(); 3],
        ),
        Nullability::NonNullable,
    );
    let elements = ColumnPlan::structure(
        4,
        dtype.clone(),
        Children::resident(vec![page(0, 1), page(8192, 5), page(16384, 9)]),
        None,
    )
    .unwrap();
    let p = lists(Arc::new(elements), &[0, 1, 4]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let projection = pack([("alias", col("a"))], Nullability::NonNullable)
        .bind(&row)
        .unwrap();
    let base = UnnestSpec::new(path, projection)
        .with_output_fields(vec![FieldPath::from_name("alias").push("value")]);
    let element = gt(col("guard"), lit(2i64)).bind(&dtype).unwrap();
    let post = gt(get_item("guard", col("a")), lit(2i64))
        .bind(&row)
        .unwrap();
    for spec in [
        base.clone().with_element_filter(element),
        base.with_post_filter(post),
    ] {
        let (rows, mut reads) = run(p.clone(), Emit::unnest(spec), None, Wanted::All);
        reads.sort_unstable();
        assert_eq!(reads, [0, 16384]);
        let values = rows
            .iter()
            .map(|row| row[0].as_struct().field("value").unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values, [Scalar::from(11i64), Scalar::from(12i64)]);
    }
}
