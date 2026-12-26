use super::*;
use scandal::kernel::decimal::arithmetic;
use vortex_array::arrays::DecimalArray;

#[test]
fn grouped_products_wire_each_source_once_without_an_argument_array() {
    let d = DecimalDType::new(15, 0);
    let decimal = |v| ColumnPlan::resident(DecimalArray::from_iter(v, d).into_array());
    let plan = group(vec![ints([0, 1, 1, 0]), decimal([2i64, 3, 4, 5]), decimal([7i64, 6, 5, 4])]);
    let p = DecimalDType::new(32, 0);
    let product = arithmetic(NumericOperator::Mul, d, d, p, [col("b"), col("c")]).unwrap();
    let twice = arithmetic(NumericOperator::Add, p, p, p, [product.clone(), product.clone()]).unwrap();
    let sums = [product, twice].map(|e| AggRequest::expr(
        e.bind(plan.dtype()).unwrap(), SumV2.bind(Default::default()),
    ));
    let emit = Emit::grouped_aggregate(vec![col("a").bind(plan.dtype()).unwrap()], sums.to_vec()).unwrap();
    let scan = ScanQuery { rows: None, filter: None, emit, ordered: true, wanted: Wanted::All };
    let l = Lattice::new(b"test", plan, scan, SESSION.clone()).unwrap();
    let (events, _) = trace(&l, |_| {});
    assert_eq!(events.iter().filter(|e| matches!(e, Event::Decode(..))).count(), 3);
    assert!(!events.iter().any(|e| matches!(e, Event::Eval(..))), "{events:?}");
}
