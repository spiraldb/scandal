use super::*;
use scandal::plan::AggRequest;
use scandal::plan::{Directory, Names, SchemaEvolution, TargetField};
use scandal::plan::{Span, Step};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::count::Count};
use vortex_array::arrays::BoolArray;
use vortex_error::VortexResult;
use vortex_expr::eq;
use vortex_expr::get_item;

#[test]
fn count_nested_field_needs_both_validities() {
    let x = PrimitiveArray::from_option_iter([Some(1i64), Some(2), None, Some(4)]);
    let p = nested(ColumnPlan::resident(x.into_array()));
    let count = AggRequest::expr(
        get_item("x", col("a")).bind(p.dtype()).unwrap(),
        Count.bind(Default::default()),
    );
    let (out, reads) = run(p, Emit::scalar_aggregate(vec![count]), None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(out, vec![vec![Scalar::from(2u64)]]);
}

fn delayed(value: Arc<ColumnPlan>, offset: u64) -> Arc<ColumnPlan> {
    let cell = Cell::read(
        Span {
            object: 0,
            offset,
            len: 1,
        },
        move |_| Ok(Step::Ready(value.clone(), 0)),
    );
    Arc::new(ColumnPlan::unopened(4, ints([0]).dtype().clone(), cell))
}

fn nested(x: Arc<ColumnPlan>) -> Arc<Plan> {
    let fields = vec![x, delayed(ints(20..24), 200), delayed(ints(30..34), 300)];
    let dtype = DType::Struct(
        StructFields::new(
            ["x", "y", "z"].into_iter().collect(),
            fields.iter().map(|p| p.dtype().clone()).collect(),
        ),
        Nullability::Nullable,
    );
    let bits = ColumnPlan::resident(BoolArray::from_iter([true, false, true, true]).into_array());
    let validity = Arc::new(Plan::packed(4, bits.dtype().clone(), Cell::ready(bits)));
    group(vec![Arc::new(
        Plan::structure(4, dtype, Children::resident(fields), Some(validity)).unwrap(),
    )])
}

#[test]
fn deferred_struct_visits_only_the_chosen_paths_and_validity() {
    for limit in [0i64, 3] {
        let p = nested(delayed(ints(0..4), 100));
        let path = Path::from(&[FieldOrdinal(0), FieldOrdinal(1)][..]);
        let emit = Path::project(p.dtype(), vec![path]).unwrap();
        let filter = compare_with_mode(
            CompareOperator::Lt,
            CompareMode::TOTAL_ORDER,
            get_item("x", col("a")),
            lit(limit),
        );
        let (out, reads) = run(p, emit, Some(filter), Wanted::All);
        // The engine may ask for the output together with the test, but never for a path nobody named.
        assert!(
            reads == [100, 200] || limit == 0 && reads == [100],
            "{reads:?}"
        );
        assert_eq!(
            out.iter()
                .map(|r| r[0].as_primitive().as_::<i64>().unwrap())
                .collect::<Vec<_>>(),
            if limit == 0 { vec![] } else { vec![20, 22] }
        );
    }
}

#[test]
fn nested_zone_is_evidence_for_the_child_alone() {
    let z = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![4].into(),
        &[Zone {
            min: Some(7i64.into()),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let x = Arc::try_unwrap(delayed(ints(7..11), 100))
        .ok()
        .unwrap()
        .with_evidence(Evidence::zones(Cell::ready(z)));
    let p = nested(Arc::new(x));
    let emit = Path::project(p.dtype(), vec![Path::from(FieldOrdinal(0))]).unwrap();
    let filter = compare_with_mode(
        CompareOperator::Lt,
        CompareMode::TOTAL_ORDER,
        get_item("x", col("a")),
        lit(3i64),
    );
    let (out, reads) = run(p, emit, Some(filter), Wanted::All);
    assert!(out.is_empty() && reads.is_empty(), "{reads:?}");
}

#[test]
fn fallible_nested_expression_does_not_demand_the_entire_struct() {
    let p = nested(delayed(ints(1..5), 100));
    let expr = binary(NumericOperator::Div, lit(12i64), get_item("x", col("a")));
    let emit = scandal::plan::Emit::Project(
        vortex_expr::pack([("ratio", expr)], Nullability::NonNullable)
            .bind(p.dtype())
            .unwrap(),
    );
    let (out, reads) = run(p, emit, None, Wanted::All);
    assert_eq!(reads, [100]);
    assert_eq!(out[0][0].as_primitive().as_::<i64>(), Some(12));
    assert!(out[1][0].is_null());
}

#[test]
fn one_of_ten_thousand_columns_opens_only_its_own_child() {
    let columns = 10_000;
    let last = columns - 1;
    let dtype = DType::Struct(
        StructFields::new(
            (0..columns)
                .map(|i| vortex_array::dtype::FieldName::from(format!("field_{i}")))
                .collect(),
            vec![ints([0]).dtype().clone(); columns],
        ),
        Nullability::NonNullable,
    );
    let children = Children::new(move |i| {
        assert_eq!(i, last);
        Ok(ints([42]))
    });
    let p = Arc::new(Plan::group(1, dtype, children).unwrap());
    let emit = Path::project(p.dtype(), vec![Path::from(&[FieldOrdinal(last)][..])]).unwrap();
    let (out, reads) = run(p, emit, None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(out, vec![vec![Scalar::from(42i64)]]);
}

#[test]
fn a_null_at_any_of_sixteen_levels_hides_the_leaf() {
    let mut child = ints(0..17);
    for level in 0..16 {
        let dtype = DType::struct_([("x", child.dtype().clone())], Nullability::Nullable);
        let bits =
            ColumnPlan::resident(BoolArray::from_iter((0..17).map(|i| i != level)).into_array());
        let validity = Arc::new(Plan::packed(17, bits.dtype().clone(), Cell::ready(bits)));
        child = Arc::new(
            Plan::structure(17, dtype, Children::resident(vec![child]), Some(validity)).unwrap(),
        );
    }
    let p = group(vec![child]);
    let path = Path::from(&[FieldOrdinal(0); 17][..]);
    let emit = Path::project(p.dtype(), vec![path]).unwrap();
    let (out, reads) = run(p, emit, None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(out.len(), 17);
    assert!(out[..16].iter().all(|row| row[0].is_null()));
    assert_eq!(out[16][0].as_primitive().as_::<i64>(), Some(16));
}

#[test]
fn mapped_paths_share_evidence_and_skip_unselected_siblings() -> VortexResult<()> {
    let p = nested(delayed(ints(0..4), 100));
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let zones = Cell::ready(ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        [4].into(),
        &[Zone {
            min: Some(20i64.into()),
            ..Zone::default()
        }],
        &mut ctx,
    )?);
    let file = Arc::new(
        Arc::into_inner(p)
            .unwrap()
            .with_evidence(Evidence::Zones(Arc::new(move |path| {
                (path == [FieldOrdinal(0), FieldOrdinal(1)]).then(|| zones.clone())
            }))),
    );
    let same = SchemaEvolution::new(file.dtype().clone())?;
    assert!(Arc::ptr_eq(
        &file,
        &same.bind_file(&file, Names::Exact, &[])?
    ));

    let dtype = DType::struct_(
        [
            ("first", ints([0]).dtype().clone()),
            ("spare", ints([0]).dtype().clone()),
        ],
        Nullability::Nullable,
    );
    let mut field = TargetField::new("a", dtype);
    field.children[0].physical_name = Some("y".into());
    field.children[1].physical_name = Some("x".into());
    let table = SchemaEvolution::from_fields(vec![field], Nullability::NonNullable);
    let plan = table.bind_file(&file, Names::Exact, &[])?;
    let emit = Path::project(
        plan.dtype(),
        vec![Path::from(&[FieldOrdinal(0), FieldOrdinal(0)][..])],
    )?;
    let (rows, reads) = run(
        plan.clone(),
        emit.clone(),
        Some(eq(get_item("first", col("a")), lit(2i64))),
        Wanted::All,
    );
    assert!(rows.is_empty() && reads.is_empty(), "{reads:?}");
    let (rows, reads) = run(plan, emit, None, Wanted::All);
    assert_eq!(reads, [200]);
    assert_eq!(
        rows.iter()
            .map(|row| row[0].as_primitive().as_::<i64>())
            .collect::<Vec<_>>(),
        [Some(20), None, Some(22), Some(23)]
    );
    Ok(())
}

#[test]
fn incompatible_field_fails_only_when_requested() -> VortexResult<()> {
    let file = group(vec![ints([1]), ints([2])]);
    let mut fields = TargetField::children_of(file.dtype());
    fields[1] = TargetField::new("b", DType::Utf8(Nullability::Nullable));
    let table = SchemaEvolution::from_fields(fields, Nullability::NonNullable);
    let plan = table.bind_file(&file, Names::Exact, &[])?;
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?;
    let (rows, reads) = run(plan.clone(), emit, None, Wanted::All);
    assert_eq!(rows, vec![vec![Scalar::from(1i64)]]);
    assert!(reads.is_empty());
    assert!(plan.field(1).is_err());
    let other = group(vec![
        ints([3]),
        ColumnPlan::resident(BoolArray::from_iter([true]).into_array()),
    ]);
    let union = Directory::union(
        vec![file, other],
        vec![],
        &mut ExecutionCtx::new(SESSION.clone()),
        Names::Exact,
    )?;
    let emit = Path::project(union.dtype(), vec![FieldOrdinal(0).into()])?;
    let (rows, _) = run(union, emit, None, Wanted::All);
    assert_eq!(
        rows,
        vec![vec![Scalar::from(1i64)], vec![Scalar::from(3i64)]]
    );
    Ok(())
}

#[test]
fn union_matches_names_inside_nullable_structs() -> VortexResult<()> {
    let a = nested(delayed(ints(0..4), 100));
    let y = ColumnPlan::resident(PrimitiveArray::from_iter([31i32, 32]).into_array());
    let fields = vec![ints([7, 8]), y];
    let ty = DType::struct_(
        [
            ("extra", fields[0].dtype().clone()),
            ("Y", fields[1].dtype().clone()),
        ],
        Nullability::NonNullable,
    );
    let b = group(vec![Arc::new(ColumnPlan::structure(
        2,
        ty,
        Children::resident(fields),
        None,
    )?)]);
    let plan = Directory::union(
        vec![a, b],
        vec![],
        &mut ExecutionCtx::new(SESSION.clone()),
        Names::AsciiInsensitive,
    )?;
    let path = |i| Path::from(&[FieldOrdinal(0), FieldOrdinal(i)][..]);
    let emit = Path::project(plan.dtype(), vec![path(1), path(3)])?;
    let (rows, reads) = run(plan, emit, None, Wanted::All);
    assert_eq!(reads, [200]);
    let actual = rows
        .iter()
        .map(|row| {
            (
                row[0].as_primitive().as_::<i64>(),
                row[1].as_primitive().as_::<i64>(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            (Some(20), None),
            (None, None),
            (Some(22), None),
            (Some(23), None),
            (Some(31), Some(7)),
            (Some(32), Some(8))
        ]
    );
    Ok(())
}

#[test]
fn ambiguous_union_rejected_before_pruning() -> VortexResult<()> {
    let file = |names: &[&'static str]| {
        let children = names.iter().map(|_| ints([1])).collect::<Vec<_>>();
        let dtype = DType::struct_(
            names
                .iter()
                .map(|&name| (name, children[0].dtype().clone()))
                .collect::<Vec<_>>(),
            Nullability::NonNullable,
        );
        Plan::group(1, dtype, Children::resident(children)).map(Arc::new)
    };
    assert!(
        Directory::union(
            vec![
                file(&["p", "a"])?,
                file(&["p", "a", "A"])?,
                file(&["p", "b"])?,
                file(&["p", "a"])?
            ],
            vec![],
            &mut ExecutionCtx::new(SESSION.clone()),
            Names::AsciiInsensitive
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn duplicate_storage_aliases_are_ambiguous() {
    let file = group(vec![ints([1])]);
    let mut fields = TargetField::children_of(file.dtype());
    let mut alias = fields[0].clone();
    alias.physical_name = Some(alias.name.clone());
    alias.name = "A".into();
    fields.push(alias);
    let table = SchemaEvolution::from_fields(fields, Nullability::NonNullable);
    for names in [Names::Exact, Names::AsciiInsensitive] {
        assert!(table.bind_file(&file, names, &[]).is_err());
    }
}
#[test]
fn required_empty_struct_needs_no_physical_values() -> VortexResult<()> {
    let ty = DType::Struct(
        StructFields::new(Default::default(), vec![]),
        Nullability::NonNullable,
    );
    let empty = scandal::plan::PhysicalPath::bind(&ty, 2, |_, _| Ok(None))?;
    let plan = group(vec![empty, ints([3, 4])]);
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(1).into()])?;
    let (rows, reads) = run(plan, emit, None, Wanted::All);
    assert_eq!(
        rows,
        vec![vec![Scalar::from(3i64)], vec![Scalar::from(4i64)]]
    );
    assert!(reads.is_empty());
    Ok(())
}
