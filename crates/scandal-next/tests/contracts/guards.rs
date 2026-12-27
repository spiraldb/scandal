//! A failed optional proof, a guarded expression, and a required error.
use super::*;
use vortex_error::vortex_err;
use vortex_expr::or;

#[test]
fn a_failed_optional_table_leaves_the_filter_to_the_rows() {
    let cell: Cell<ZoneTable> = Cell::read(Cell::ready(()), |_| Err(vortex_err!("optional failure")));
    let values = Arc::try_unwrap(ints(0..8)).ok().unwrap().with_evidence(Evidence::zones(cell));
    let plan = group(vec![Arc::new(values)]);
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let (rows, reads) = run(plan, emit, Some(lt("a", 3)), Wanted::All);
    assert_eq!(rows, (0..3i64).map(|n| vec![Scalar::from(n)]).collect::<Vec<_>>());
    assert!(reads.is_empty());
}

#[test]
#[ignore = "gap of the cursor: sibling guards a fallible test"]
fn only_unguarded_divisions_can_fail() {
    let plan = group(vec![ints([1, 0, 0]), ints([0, 3, 9])]);
    let ratio = binary(NumericOperator::Div, lit(12i64), col("b"));
    let test = gt(ratio, lit(1i64));
    let guard = gt(col("a"), lit(0i64));
    let scan = |filter: Expression| {
        let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
        let query = Query { rows: None, filter: Some(filter.bind(plan.dtype()).unwrap()), emit, ordered: true, wanted: Wanted::All };
        image::scan(plan.clone(), query, &SESSION, Default::default(), |_,_| unreachable!())
    };
    let answer = scan(or(guard.clone(), test.clone())).unwrap();
    assert_eq!(RowSet::union_all(answer.batches.into_iter().map(|b| b.rows)), RowSet::from_range(0..2));
    let error = scan(or(test, guard)).err().expect("division precedes the guard");
    assert!(error.to_string().to_lowercase().contains("zero"), "{error}");
}

#[test]
#[ignore = "gap of the cursor: nested delete wrappers guard a fallible test"]
fn both_delete_wrappers_guard_the_test() {
    let plan = group(vec![ints([0, 1, 2, 0])]);
    let wrap = |child, rows| Arc::new(Plan::deleting(child, Cell::ready(RowSet::from_range(rows))).unwrap());
    let plan = wrap(wrap(plan, 0..1), 3..4);
    let ratio = binary(NumericOperator::Div, lit(12i64), col("a"));
    let emit = Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let (rows, _) = run(plan, emit, Some(gt(ratio, lit(1i64))), Wanted::All);
    assert_eq!(rows, vec![vec![Scalar::from(1i64)], vec![Scalar::from(2i64)]]);
}
