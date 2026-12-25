use super::*;
use crate::condition::{Conditions, ConditionId, NULL_TRIALS};
use vortex_functions::expr::is_null;
use vortex_expr::get_item;

fn table(dtype: DType, zone: Zone) -> Cell<ZoneTable> {
    Cell::ready(ZoneTable::from_zones(dtype, [1].into(), &[zone], &mut ExecutionCtx::new(session())).unwrap())
}

#[test]
fn parent_zero_finishes_inner_dictionary() {
    let s = DType::Struct(StructFields::new(["x"].into_iter().collect(), vec![int()]), Nullability::Nullable);
    let zero = table(s.clone(), Zone { null_count: Some(0), ..Default::default() });
    let dict = Cell::ready(PrimitiveArray::from_iter([7_i64]).into_array());
    let inner = Plan::structure(1, s.clone(), Children::resident(vec![Arc::new(leaf(&plain(), 0, 7, 1))]), None, None)
        .with_evidence(Evidence::zones(zero))
        .with_evidence(Evidence::Values(Arc::new(move |p| (p == [FieldOrdinal(0)]).then(|| dict.clone()))));
    let dtype = DType::Struct(StructFields::new(["s"].into_iter().collect(), vec![s]), Nullability::NonNullable);
    let plan = Plan::structure(1, dtype, Children::resident(vec![Arc::new(inner)]), None, None);
    let filter = compare(CompareOperator::Gt, get_item("x", col("s")), lit(0_i64));
    let scan = open(plan, Setup { filter: Some(filter), projection: vec![], ..Default::default() });
    let (rows, reads) = pruning::traced(&scan);
    assert_eq!((rows.len(), reads), (1, vec![]));
}

#[test]
fn advice_combines_counts_when_tightening() {
    let dtype = int().as_nullable();
    let mut a = leaf(&plain(), 0, 7, 1);
    a.dtype = dtype.clone();
    a.evidence = vec![Evidence::zones(table(dtype.clone(), Zone { min: Some(7_i64.into()), ..Default::default() })),
        Evidence::zones(table(dtype.clone(), Zone { null_count: Some(0), ..Default::default() }))];
    let dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![dtype]), Nullability::NonNullable);
    let plan = Plan::structure(1, dtype, Children::resident(vec![Arc::new(a)]), None, None);
    let bound = Arc::new(AtomicI64::new(10));
    let live = Arc::clone(&bound);
    let lt = dynamic(CompareOperator::Lt, move || Some(live.load(SeqCst).into()), int(), true, col("a"));
    let scan = open(plan, Setup { advice: vec![or(is_null(col("a")), lt)], projection: vec![0], ..Default::default() });
    scan.until_idle();
    bound.store(5, SeqCst);
    assert!(scan.reads(1).is_empty(), "queued read survived tightening");
    assert!(run(&scan).is_empty());
}

#[test]
fn joint_zones_across_struct_and_field() {
    for both in [true, false] {
        let min = table(int(), Zone { min: Some(2_i64.into()), ..Default::default() });
        let max = table(int(), Zone { upper: Some(InclusiveUpper(1_i64.into())), ..Default::default() });
        let mut b = leaf(&plain(), 1, 1, 1);
        if !both { b.evidence = own(max.clone()) }
        let mut plan = structure(vec![leaf(&plain(), 0, 2, 1), b]);
        plan.evidence = evidence(if both { vec![(0, min), (1, max)] } else { vec![(0, min)] });
        let filter = compare(CompareOperator::Lt, col("a"), col("b"));
        let scan = open(plan, Setup { filter: Some(filter), projection: vec![], ..Default::default() });
        let (rows, reads) = pruning::traced(&scan);
        assert_eq!((rows.len(), reads), (0, vec![]), "both on struct = {both}");
    }
}

#[test]
fn mixed_dictionary_needs_no_null_trial() {
    let dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![int().as_nullable()]), Nullability::NonNullable);
    let filter = lt(col("a"), 5).bind(&dtype).unwrap();
    let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session()).unwrap();
    let condition = conditions.get(ConditionId(0));
    let mut ctx = ExecutionCtx::new(session());
    NULL_TRIALS.set(0);
    for (i, entries) in [[1_i64, 7], [1, 2], [8, 9]].into_iter().enumerate() {
        let values = PrimitiveArray::from_iter(entries).into_array();
        condition.prove_values(0..2, &values, &mut ctx).unwrap();
        assert_eq!(NULL_TRIALS.get(), usize::from(i > 0), "dictionary {entries:?}");
    }
}

#[test]
fn unknown_coverage_cannot_earn_exact_credit() {
    let dtype = int().as_nullable();
    let count = Zone { null_count: Some(0), ..Default::default() };
    let table = ZoneTable::from_zones(dtype.clone(), [751].into(), &[count], &mut ExecutionCtx::new(session())).unwrap();
    let mut a = leaf(&plain(), 0, 0, 751);
    a.dtype = dtype.clone();
    a.evidence = own(Cell::ready(table));
    let mut group = structure(vec![a]);
    group.dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![dtype]), Nullability::NonNullable);
    let dict = Cell::ready(PrimitiveArray::from_iter(0..751_i64).into_array());
    let plan = concat(vec![group]).with_evidence(Evidence::Values(Arc::new(move |p| (p == [FieldOrdinal(0)]).then(|| dict.clone()))));
    let scan = open(plan, Setup { filter: Some(lt(col("a"), 800)), projection: vec![], ..Default::default() });
    assert_eq!(run(&scan).len(), 751);
    assert_eq!(scan.expected(ConditionId(0), crate::ledger::Kind::Values), 0.25);
}

#[test]
fn known_valid_dictionary_needs_no_null_trial() {
    let mut a = leaf(&plain(), 0, 7, 1);
    a.dtype = int().as_nullable();
    let mut group = structure(vec![a]);
    group.dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![int().as_nullable()]), Nullability::NonNullable);
    let dict = Cell::ready(PrimitiveArray::from_iter([7_i64]).into_array());
    group.evidence.push(Evidence::Values(Arc::new(move |p| (p == [FieldOrdinal(0)]).then(|| dict.clone()))));
    let mut plan = concat(vec![group]);
    let count = Zone { null_count: Some(0), ..Default::default() };
    plan.evidence = evidence(vec![(0, table(int().as_nullable(), count))]);
    NULL_TRIALS.set(0);
    let scan = open(plan, Setup { filter: Some(lt(col("a"), 8)), projection: vec![], ..Default::default() });
    assert_eq!(pruning::traced(&scan), (vec![vec![]], vec![]));
    assert_eq!(NULL_TRIALS.get(), 0);
}

fn nested_parent(under_concat: bool) -> Rig {
    let s = DType::Struct(StructFields::new(["x"].into_iter().collect(), vec![int()]), Nullability::Nullable);
    let zero = table(s.clone(), Zone { null_count: Some(0), ..Default::default() });
    let mut inner = Plan::structure(1, s.clone(), Children::resident(vec![Arc::new(leaf(&plain(), 0, 7, 1))]), None, None)
        .with_evidence(Evidence::zones(zero));
    if under_concat {
        let dict = Cell::ready(PrimitiveArray::from_iter([7_i64]).into_array());
        inner = concat(vec![inner.with_evidence(Evidence::Values(Arc::new(move |p| (p == [FieldOrdinal(0)]).then(|| dict.clone()))))]);
    } else {
        inner = inner.with_evidence(Evidence::zones(Cell::read(span(METADATA as usize, 0, 1), |_| unreachable!())));
    }
    let dtype = DType::Struct(StructFields::new(["s"].into_iter().collect(), vec![s]), Nullability::NonNullable);
    let plan = Plan::structure(1, dtype, Children::resident(vec![Arc::new(inner)]), None, None);
    let filter = compare(CompareOperator::Gt, get_item("x", col("s")), lit(0_i64));
    open(plan, Setup { filter: Some(filter), projection: vec![], ..Default::default() })
}

#[test]
fn review_parent_below_concat() {
    assert_eq!(pruning::traced(&nested_parent(true)), (vec![vec![]], vec![]));
}

#[test]
fn review_redundant_parent_wait() {
    let rig = nested_parent(false);
    let out = drain(&rig, |r| { assert_ne!(r.span().object, METADATA); false }).unwrap();
    assert_eq!(out, [Vec::<i64>::new()]);
}

#[test]
fn review_weaker_table_does_not_hide_a_bound() {
    for delayed in [false, true] {
        let min = Zone { min: Some(2_i64.into()), ..Default::default() };
        let min = if delayed {
            Cell::read(span(METADATA as usize, 0, 1), move |_| {
                let table = ZoneTable::from_zones(int(), [1].into(), &[min.clone()], &mut ExecutionCtx::new(session()))?;
                Ok(Step::Ready(table, 8))
            })
        } else { table(int(), min) };
        let max = table(int(), Zone { upper: Some(InclusiveUpper(1_i64.into())), ..Default::default() });
        let a = leaf(&plain(), 0, 2, 1).with_evidence(Evidence::zones(min));
        let b = leaf(&plain(), 1, 1, 1).with_evidence(Evidence::zones(max));
        let mut plan = structure(vec![a, b]);
        plan.evidence = evidence(vec![(0, table(int(), Zone { null_count: Some(0), ..Default::default() }))]);
        let filter = compare(CompareOperator::Lt, col("a"), col("b"));
        let scan = open(plan, Setup { filter: Some(filter), projection: vec![], ..Default::default() });
        let (rows, reads) = pruning::traced(&scan);
        assert!(rows.is_empty() && reads.iter().all(|r| r.object == METADATA), "{delayed} {reads:?}");
    }
}

#[test]
fn review_dictionary_superset() {
    for resident in [false, true] {
        let values = PrimitiveArray::from_iter([7_i64, 8]).into_array();
        let dict = if resident { Cell::ready(values) } else {
            Cell::read(span(METADATA as usize, 0, 1), move |_| Ok(Step::Ready(values.clone(), 16)))
        };
        let a = leaf(&plain(), 0, 7, 1).with_evidence(Evidence::values(dict));
        let scan = open(structure(vec![a]), Setup { filter: Some(gte(col("a"), 1)), projection: vec![], ..Default::default() });
        let (rows, reads) = pruning::traced(&scan);
        assert!(rows.len() == 1 && reads.iter().all(|r| r.object == METADATA), "{resident} {reads:?}");
    }
}

#[test]
fn review_bounds_precede_dictionary() {
    let a = leaf(&plain(), 0, 7, 1)
        .with_evidence(Evidence::values(Cell::ready(PrimitiveArray::from_iter([7_i64]).into_array())))
        .with_evidence(Evidence::zones(table(int(), zone(7, 7))));
    let scan = open(structure(vec![a]), Setup { filter: Some(gte(col("a"), 1)), projection: vec![], ..Default::default() });
    crate::condition::TRIALS.set(0);
    assert_eq!(pruning::traced(&scan), (vec![vec![]], vec![]));
    assert_eq!(crate::condition::TRIALS.get(), 0);
}

#[test]
fn review_shared_dictionary_once() {
    let dict = Cell::ready(PrimitiveArray::from_iter([7_i64, 8]).into_array());
    let a = leaf(&plain(), 0, 7, 2).with_evidence(Evidence::values(dict.clone()));
    let plan = structure(vec![a]).with_evidence(Evidence::Values(Arc::new(move |_| Some(dict.clone()))));
    let scan = open(plan, Setup { filter: Some(lt(col("a"), 8)), projection: vec![], ..Default::default() });
    crate::condition::TRIALS.set(0);
    assert_eq!(run(&scan).len(), 1);
    assert_eq!(crate::condition::TRIALS.get(), 1);
}

#[test]
fn review_complementary_minima() {
    let mut ctx = ExecutionCtx::new(session());
    let min = Zone { min: Some(2_i64.into()), ..Default::default() };
    let max = Zone { upper: Some(InclusiveUpper(1_i64.into())), ..Default::default() };
    let mut make = |z: [Zone; 2]| Cell::ready(ZoneTable::from_zones(int(), [1, 2].into(), &z, &mut ctx).unwrap());
    let a = leaf(&plain(), 0, 2, 2).with_evidence(Evidence::zones(make([min.clone(), Zone::default()])));
    let b = leaf(&plain(), 1, 0, 2).with_evidence(Evidence::zones(make([max.clone(), max])));
    let mut plan = structure(vec![a, b]);
    plan.evidence = evidence(vec![(0, make([Zone::default(), min]))]);
    let filter = compare(CompareOperator::Lt, col("a"), col("b"));
    let scan = open(plan, Setup { filter: Some(filter), projection: vec![], ..Default::default() });
    assert_eq!(pruning::traced(&scan), (vec![], vec![]));
}

#[test]
fn review_tightening_uses_the_latest_group_once() {
    let min = Zone { min: Some(2_i64.into()), ..Default::default() };
    let max = Cell::read(span(METADATA as usize, 0, 1), |_| {
        let upper = Zone { upper: Some(InclusiveUpper(1_i64.into())), ..Default::default() };
        let table = ZoneTable::from_zones(int(), [1].into(), &[upper], &mut ExecutionCtx::new(session()))?;
        Ok(Step::Ready(table, 8))
    });
    let a = leaf(&plain(), 0, 2, 1).with_evidence(Evidence::zones(table(int(), min)));
    let b = leaf(&plain(), 1, 1, 1).with_evidence(Evidence::zones(max));
    let mut plan = structure(vec![a, b]);
    plan.evidence = evidence(vec![(0, table(int(), Zone { null_count: Some(0), ..Default::default() }))]);
    let bound = Arc::new(AtomicI64::new(10));
    let live = Arc::clone(&bound);
    let lt = dynamic(CompareOperator::Lt, move || Some(live.load(SeqCst).into()), int(), true, col("a"));
    let advice = or(compare(CompareOperator::Lt, col("a"), col("b")), lt);
    let scan = open(plan, Setup { advice: vec![advice], projection: vec![0], ..Default::default() });
    scan.until_idle();
    let read = scan.reads(1).pop().unwrap();
    assert_eq!(read.span().object, METADATA);
    scan.serve(read);
    scan.until_idle();
    crate::condition::ZONE_TRIALS.set(0);
    bound.store(2, SeqCst);
    let reads = scan.reads(1);
    assert_eq!(crate::condition::ZONE_TRIALS.get(), 1, "stale group rechecked");
    assert!(reads.is_empty(), "joint bound missed after tightening");
    assert!(run(&scan).is_empty());
}
