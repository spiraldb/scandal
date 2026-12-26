use crate::scan::{Config, Engine, Progress, Scan};
use super::*;
use scandal::kernel::decimal::arithmetic;
use scandal::plan::{IntegerSum, SumWidth};
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::PType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::cast::Cast;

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

type Totals = std::collections::BTreeMap<Option<i64>, [Option<i128>; 2]>;

fn results(plan: Arc<Plan>, sums: &[AggRequest], grouped: bool, engine: Engine) -> Totals {
    let keys = if grouped { vec![col("a").bind(plan.dtype()).unwrap()] } else { vec![] };
    let emit = Emit::Aggregate { keys, measures: sums.to_vec() };
    let query = ScanQuery { rows: None, filter: None, emit, ordered: false, wanted: Wanted::All };
    let mut config = Config::new(SESSION.clone());
    config.engine = engine;
    let scan = Scan::open(plan, query, config).unwrap();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut out = Totals::new();
    loop {
        match worker.step(|| 0, 1).unwrap() {
            Progress::Output(batch) => {
                let array = batch.array.execute::<StructArray>(&mut ctx).unwrap();
                for i in 0..array.len() {
                    let key = if grouped {
                        array.unmasked_field(0).execute_scalar(i, &mut ctx).unwrap().as_primitive().as_::<i64>()
                    } else { None };
                    let values = out.entry(key).or_default();
                    for (j, req) in sums.iter().enumerate() {
                        let partial = array.unmasked_field(j + usize::from(grouped)).execute_scalar(i, &mut ctx).unwrap();
                        let mut acc = req.func().accumulator(&req.input_dtype()).unwrap();
                        acc.combine_partials(&partial).unwrap();
                        if let Some(v) = acc.finish().unwrap().as_decimal().decimal_value() {
                            *values[j].get_or_insert(0) += v.cast::<i128>().unwrap();
                        }
                    }
                }
            }
            Progress::Done => return out,
            Progress::Continue => {}
            _ => panic!("resident scan stalled"),
        }
    }
}

#[test]
fn random_shared_expressions_match_both_scans_and_unscaled_arithmetic() {
    let mut seed = 273u64;
    let mut draw = |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        ((seed >> 32) % n) as i64
    };
    let d = DecimalDType::new(15, 0);
    let wide = DecimalDType::new(39, 0);
    let ops = [NumericOperator::Add, NumericOperator::Sub, NumericOperator::Mul];
    let apply = |a: i128, op, b: i128| match op {
        NumericOperator::Add => a + b,
        NumericOperator::Sub => a - b,
        NumericOperator::Mul => a * b,
        _ => unreachable!(),
    };
    for case in 0..48 {
        let n = [0, 1, 17, 511, 513, 1173][case % 6];
        let groups = (1 + draw(10)) as u64;
        let op = ops[draw(3) as usize];
        let next = ops[draw(3) as usize];
        let product = arithmetic(op, d, d, wide, [col("b"), col("c")]).unwrap();
        let shared = arithmetic(next, wide, d, wide, [product.clone(), col("c")]).unwrap();
        let mut rows = vec![];
        for _ in 0..n {
            let k = (draw(10) > 0).then(|| draw(groups));
            let x = (case % 4 < 2 || case % 4 == 2 && draw(5) > 0).then(|| draw(2001) - 1000);
            let y = draw(2001) - 1000;
            rows.push((k, x, y));
        }
        let plan = group(vec![
            ColumnPlan::resident(PrimitiveArray::from_option_iter(rows.iter().map(|r| r.0)).into_array()),
            ColumnPlan::resident(DecimalArray::from_option_iter(rows.iter().map(|r| r.1), d).into_array()),
            ColumnPlan::resident(DecimalArray::from_iter(rows.iter().map(|r| r.2), d).into_array()),
        ]);
        let sums = [product, shared].map(|e| AggRequest::expr(
            e.bind(plan.dtype()).unwrap(), SumV2.bind(Default::default()),
        ));
        for grouped in [false, true] {
            let mut expected = Totals::new();
            if !grouped { expected.insert(None, [None; 2]); }
            for &(k, x, y) in &rows {
                let pair = expected.entry(if grouped { k } else { None }).or_default();
                if let Some(x) = x {
                    let value = apply(i128::from(x), op, i128::from(y));
                    *pair[0].get_or_insert(0) += value;
                    *pair[1].get_or_insert(0) += apply(value, next, i128::from(y));
                }
            }
            for engine in [Engine::Present, Engine::Owner] {
                assert_eq!(results(plan.clone(), &sums, grouped, engine), expected, "{case} {engine:?}");
            }
        }
    }
}

#[test]
fn only_filter_uses_zones_so_one_partial_covers_all_survivors() {
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(), vec![2, 4].into(),
        &[claim(1), claim(3)], &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let guard = Arc::new(data(0, 1).with_evidence(Evidence::zones(Cell::ready(zones))));
    let plan = group(vec![guard, ints([4, 5, 6, 7])]);
    let req = AggRequest::top_field(plan.dtype(), FieldOrdinal(1), Sum.bind(Default::default())).unwrap();
    let (rows, _) = run(plan, Emit::scalar_aggregate(vec![req]), Some(lt("a", 10)), Wanted::All);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(22));
}

#[test]
fn code_pages_share_one_dictionary_reduction() {
    let page = ColumnPlan::resident(PrimitiveArray::from_iter((0..50_000).map(|i| i % 2u32)).into_array());
    let codes = Arc::new(Plan::concat(page.dtype().clone(), vec![page.clone(), page]).unwrap());
    let key = Arc::new(ColumnPlan::dict(codes.clone(), ints([2, 4])).unwrap());
    let measure = Arc::new(ColumnPlan::dict(codes, ints([3, 5])).unwrap());
    let plan = group(vec![key, measure]);
    let sum = AggRequest::top_field(plan.dtype(), FieldOrdinal(1), Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(plan.dtype()).unwrap()], vec![sum]).unwrap();
    let (rows, _) = run(plan, emit, None, Wanted::All);
    assert_eq!(rows.len(), 2);
    for row in rows {
        let key = row[0].as_primitive().as_::<i64>().unwrap();
        assert_eq!(row[1].as_primitive().as_::<i64>(), Some((key + 1) * 50_000));
    }
}

#[test]
fn scalar_sum_joins_uncertified_zones_but_keeps_the_first_proof() {
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(), vec![4, 8, 12].into(),
        &[claim(1), claim(5), Zone { sum: Some(42i64.into()), ..claim(9) }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let pages = vec![Arc::new(data(0, 1)), Arc::new(data(5000, 5)), Arc::new(data(10000, 9))];
    let values = Plan::concat(ints([0]).dtype().clone(), pages).unwrap().with_evidence(Evidence::zones(Cell::ready(zones)));
    let plan = group(vec![Arc::new(values)]);
    let req = AggRequest::top_field(plan.dtype(), FieldOrdinal(0), IntegerSum.bind(SumWidth::Wrapping)).unwrap();
    let emit = Emit::scalar_aggregate(vec![req, AggRequest::row_count()]);
    let (rows, mut reads) = run(plan, emit, None, Wanted::All);
    reads.sort_unstable();
    assert_eq!(reads, [0, 5000]);
    assert_eq!(rows.len(), 2);
    for (row, (sum, count)) in rows.iter().zip([(36, 8), (42, 4)]) {
        assert_eq!(row[0].as_primitive().as_::<i64>(), Some(sum));
        assert_eq!(row[1].as_primitive().as_::<u64>(), Some(count));
    }
}

#[test]
fn count_and_widened_sum_share_the_nullable_integer_input() {
    let column = PrimitiveArray::from_option_iter([Some(-3i32), None, Some(7)]);
    let plan = group(vec![ColumnPlan::resident(column.into_array())]);
    let arg = col("a").bind(plan.dtype()).unwrap();
    let cast = Cast.bind(DType::Primitive(PType::F64, Nullability::Nullable));
    let widened = BoundExpression::try_new(cast, [arg.clone()]).unwrap();
    let emit = Emit::scalar_aggregate(vec![
        AggRequest::expr(arg, Count.bind(Default::default())),
        AggRequest::expr(widened, SumV2.bind(Default::default())),
    ]);
    let scan = ScanQuery { rows: None, filter: None, emit: emit.clone(), ordered: true, wanted: Wanted::All };
    let l = Lattice::new(b"test", plan.clone(), scan, SESSION.clone()).unwrap();
    let (events, _) = trace(&l, |_| {});
    assert_eq!(events.iter().filter(|e| matches!(e, Event::Decode(..))).count(), 1);
    assert!(!events.iter().any(|e| matches!(e, Event::Eval(..))), "{events:?}");
    let (rows, _) = run(plan, emit, None, Wanted::All);
    assert_eq!(rows[0][0].as_primitive().as_::<u64>(), Some(2));
    let mut acc = SumV2.bind(Default::default()).accumulator(&DType::Primitive(PType::F64, Nullability::Nullable)).unwrap();
    acc.combine_partials(&rows[0][1]).unwrap();
    assert_eq!(acc.finish().unwrap().as_primitive().as_::<f64>(), Some(4.));
}

#[test]
fn a_count_proof_cannot_save_the_sums_input() {
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let zones = ZoneTable::from_zones(dtype.clone(), vec![2, 4].into(),
        &[Zone { null_count: Some(1), ..claim(1) }, claim(3)],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let values = Plan::array(4, dtype, Span { object: 0, offset: 0, len: 4096 }, |_| {
        Ok(PrimitiveArray::from_option_iter([Some(1i64), None, Some(3), Some(4)]).into_array())
    }).with_evidence(Evidence::zones(Cell::ready(zones)));
    let plan = group(vec![Arc::new(values)]);
    let input = col("a").bind(plan.dtype()).unwrap();
    let emit = Emit::scalar_aggregate(vec![
        AggRequest::expr(input.clone(), Count.bind(Default::default())),
        AggRequest::expr(input, IntegerSum.bind(SumWidth::Wrapping)),
    ]);
    let (rows, reads) = run(plan, emit, None, Wanted::All);
    assert_eq!(reads, [0]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_primitive().as_::<u64>(), Some(3));
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(8));
}

#[test]
fn certified_sums_across_zones_share_one_unrelated_input_pass() {
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(), vec![4, 8].into(), &[
        Zone { sum: Some(10i64.into()), ..claim(1) },
        Zone { sum: Some(26i64.into()), ..claim(5) },
    ], &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let pages = vec![Arc::new(data(0, 1)), Arc::new(data(5000, 5))];
    let certified = Plan::concat(ints([0]).dtype().clone(), pages).unwrap().with_evidence(Evidence::zones(Cell::ready(zones)));
    let plan = group(vec![Arc::new(certified), ints(2..10)]);
    let sums = [0, 1].map(|i| AggRequest::top_field(plan.dtype(), FieldOrdinal(i),
        IntegerSum.bind(SumWidth::Wrapping)).unwrap());
    let (rows, reads) = run(plan, Emit::scalar_aggregate(sums.to_vec()), None, Wanted::All);
    assert!(reads.is_empty(), "{reads:?}");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(36));
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(44));
}

#[test]
fn a_partially_certified_page_still_needs_one_pass() {
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(), vec![2, 4].into(),
        &[Zone { sum: Some(3i64.into()), ..claim(1) }, claim(3)],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let page = data(0, 1).with_evidence(Evidence::zones(Cell::ready(zones)));
    let plan = group(vec![Arc::new(page), ints(2..6)]);
    let sums = [0, 1].map(|i| AggRequest::top_field(plan.dtype(), FieldOrdinal(i),
        IntegerSum.bind(SumWidth::Wrapping)).unwrap());
    let (rows, reads) = run(plan, Emit::scalar_aggregate(sums.to_vec()), None, Wanted::All);
    assert_eq!(reads, [0]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(), Some(10));
    assert_eq!(rows[0][1].as_primitive().as_::<i64>(), Some(14));
}

#[test]
fn adjacent_proofs_do_not_split_required_pages_or_open_a_certified_page() {
    let zones = ZoneTable::from_zones(ints([0]).dtype().clone(), vec![2, 4, 6, 8, 12].into(), &[
        Zone { sum: Some(3i64.into()), ..claim(1) }, claim(3),
        claim(5), Zone { sum: Some(15i64.into()), ..claim(7) },
        Zone { sum: Some(42i64.into()), ..claim(9) },
    ], &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let pages = vec![Arc::new(data(0, 1)), Arc::new(data(5000, 5)), Arc::new(data(10000, 9))];
    let values = Plan::concat(ints([0]).dtype().clone(), pages).unwrap().with_evidence(Evidence::zones(Cell::ready(zones)));
    let plan = group(vec![Arc::new(values), ints(1..13)]);
    let sums = [0, 1].map(|i| AggRequest::top_field(plan.dtype(), FieldOrdinal(i),
        IntegerSum.bind(SumWidth::Wrapping)).unwrap());
    let (rows, mut reads) = run(plan, Emit::scalar_aggregate(sums.to_vec()), None, Wanted::All);
    reads.sort_unstable();
    assert_eq!(reads, [0, 5000]);
    assert_eq!(rows.len(), 2);
    for (row, sum) in rows.iter().zip([36, 42]) {
        for value in row { assert_eq!(value.as_primitive().as_::<i64>(), Some(sum)); }
    }
}
