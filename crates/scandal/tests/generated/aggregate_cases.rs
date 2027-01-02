//! Compare aggregate partials in delivery order with the physical row sequence.
use super::*;
use scandal::plan::NullableSum;
use scandal_vortex_kernels::AccumulatorSet;
use scandal_vortex_kernels::decimal::{DecimalMath, Output};
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{EmptyOptions, NumericalAggregateOpts, fns::first::First};
use vortex_array::aggregate_fn::{combined::PairOptions, fns::mean::Mean};
use vortex_array::arrays::{ConstantArray, DecimalArray, DictArray};
use vortex_array::dtype::{DecimalDType, i256};
use vortex_array::validity::Validity;
use vortex_expr::ScalarFnExprExt;

fn run(p: Arc<Plan>, emit: Emit, rng: &mut Random) -> Vec<StructArray> {
    let q = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(
        p,
        q,
        &SESSION,
        image::Setup {
            workers: 1 + rng.draw(4),
            batch: 1 + rng.draw(8),
            ..Default::default()
        },
        |_, _| unreachable!(),
    )
    .unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    out.batches
        .into_iter()
        .map(|b| b.array.execute::<StructArray>(&mut ctx).unwrap())
        .collect()
}

fn scalar(p: Arc<Plan>, req: AggRequest, rng: &mut Random) -> i64 {
    let mut state = req.func().accumulator(&req.input_dtype()).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    for batch in run(p, Emit::scalar_aggregate(vec![req]), rng) {
        state
            .combine_partials(&batch.unmasked_field(0).execute_scalar(0, &mut ctx).unwrap())
            .unwrap();
    }
    state.finish().unwrap().as_primitive().as_::<i64>().unwrap()
}

fn with_zones(p: Arc<Plan>, dtype: DType, vals: &[i64], path: Vec<FieldOrdinal>) -> Arc<Plan> {
    let table = ZoneTable::from_zones(
        dtype,
        [vals.len() as u64].into(),
        &[Zone {
            min: Some((*vals.iter().min().unwrap()).into()),
            upper: Some(InclusiveUpper((*vals.iter().max().unwrap()).into())),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    Arc::new(
        Arc::try_unwrap(p)
            .ok()
            .unwrap()
            .with_field_zones(move |field| (field == path).then(|| Cell::ready(table.clone()))),
    )
}

fn values(vals: &[i64]) -> Arc<ColumnPlan> {
    ColumnPlan::resident(PrimitiveArray::from_iter(vals.iter().copied()).into_array())
}

fn prefix(rng: &mut Random) {
    let n = 2 + rng.draw(24);
    let vals = (0..n as i64).rev().collect::<Vec<_>>();
    let x = values(&vals);
    let p = with_zones(
        group(&["a"], vec![x.clone()]),
        x.dtype().clone(),
        &vals[..1 + rng.draw(n)],
        vec![FieldOrdinal(0)],
    );
    let req = AggRequest::expr(
        col("a").bind(p.dtype()).unwrap(),
        Min.bind(Default::default()),
    );
    assert_eq!(scalar(p, req, rng), 0);
}

fn parent(rng: &mut Random) {
    let n = 2 + rng.draw(24);
    let vals = (0..n as i64).collect::<Vec<_>>();
    let mut valid = (0..n).map(|_| rng.yes()).collect::<Vec<_>>();
    valid[0] = false;
    valid[n - 1] = true;
    let expected = valid.iter().position(|v| *v).unwrap() as i64;
    let x = values(&vals);
    let p = with_zones(
        group(&["s"], vec![nested(x.clone(), valid)]),
        x.dtype().clone(),
        &vals,
        vec![FieldOrdinal(0); 2],
    );
    let req = AggRequest::expr(
        get_item("x", col("s")).bind(p.dtype()).unwrap(),
        Min.bind(Default::default()),
    );
    assert_eq!(scalar(p, req, rng), expected);
}

fn ordered(rng: &mut Random) {
    let mut files = vec![group(&["a"], vec![values(&[1, 2])])];
    for i in 0..1 + rng.draw(5) {
        let vals = vec![3 + i as i64; 1 + rng.draw(11)];
        let x = values(&vals);
        let p = group(&["a"], vec![x.clone()]);
        files.push(if i == 0 || rng.yes() {
            with_zones(p, x.dtype().clone(), &vals, vec![FieldOrdinal(0)])
        } else {
            p
        });
    }
    let p = Arc::new(Plan::concat(files[0].dtype().clone(), files).unwrap());
    let req = AggRequest::expr(col("a").bind(p.dtype()).unwrap(), First.bind(EmptyOptions));
    assert_eq!(scalar(p, req, rng), 1);
}

fn zero(rng: &mut Random) {
    let n = 2 + rng.draw(12);
    for width in [1, n] {
        let keys = (0..n).map(|i| (i % width) as i64).collect::<Vec<_>>();
        let v = ColumnPlan::resident(PrimitiveArray::from_iter(vec![-0.0f64; n]).into_array());
        let p = group(&["k", "v"], vec![values(&keys), v]);
        let req = AggRequest::expr(
            col("v").bind(p.dtype()).unwrap(),
            NullableSum.bind(NumericalAggregateOpts::include_nans()),
        );
        let emit =
            Emit::grouped_aggregate(vec![col("k").bind(p.dtype()).unwrap()], vec![req]).unwrap();
        let mut ctx = ExecutionCtx::new(SESSION.clone());
        for batch in run(p, emit, rng) {
            let sums = batch.unmasked_field(1);
            for j in 0..sums.len() {
                assert_eq!(
                    sums.execute_scalar(j, &mut ctx)
                        .unwrap()
                        .as_primitive()
                        .as_::<f64>()
                        .unwrap()
                        .to_bits(),
                    0
                );
            }
        }
    }
}

fn decimal(rng: &mut Random) {
    let wide = DecimalDType::try_new(39, 0).unwrap();
    let small = DecimalDType::try_new(1, 0).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let sign = if rng.yes() { 1i128 } else { -1 };
    let mul = rng.yes();
    let lhs = if mul {
        i256::from_i128(sign * (9 * 10i128.pow(37) + rng.draw(100) as i128))
    } else {
        i256::from_parts(rng.draw(100) as u128, sign)
    };
    let dt = if mul {
        DecimalDType::try_new(38, 0).unwrap()
    } else {
        wide
    };
    let valid = Validity::Array(BoolArray::from_iter([false, true]).into_array());
    let a = if mul {
        DecimalArray::try_new(
            vortex_buffer::buffer![i128::MAX, lhs.maybe_i128().unwrap()],
            dt,
            valid,
            &mut ctx,
        )
    } else {
        DecimalArray::try_new(vortex_buffer::buffer![i256::MAX, lhs], dt, valid, &mut ctx)
    }
    .unwrap();
    let b = DecimalArray::from_iter([2i8, 2i8], small);
    let p = group(
        &["a", "b"],
        vec![
            ColumnPlan::resident(a.into_array()),
            ColumnPlan::resident(b.into_array()),
        ],
    );
    let (op, expected) = if mul {
        (NumericOperator::Mul, lhs + lhs)
    } else {
        (NumericOperator::Add, lhs + i256::from_i128(2))
    };
    let expr =
        scandal_vortex_kernels::decimal::arithmetic(op, dt, small, wide, [col("a"), col("b")])
            .unwrap();
    let emit = Emit::Project(
        vortex_expr::pack([("v", expr)], Nullability::NonNullable)
            .bind(p.dtype())
            .unwrap(),
    );
    let mut actual = vec![];
    for batch in run(p, emit, rng) {
        let values = batch.unmasked_field(0);
        for i in 0..values.len() {
            actual.push(
                values
                    .execute_scalar(i, &mut ctx)
                    .unwrap()
                    .as_decimal()
                    .decimal_value()
                    .map(|v| v.cast::<i256>().unwrap()),
            );
        }
    }
    assert_eq!(actual, [None, Some(expected)]);
}

pub(super) fn case(seed: u64) -> vortex_error::VortexResult<()> {
    let cases = [prefix, parent, ordered, zero, decimal];
    cases[seed as usize % cases.len()](&mut Random(seed));
    Ok(())
}

#[test]
fn projected_add() {
    case(4).unwrap()
}
#[test]
fn projected_mul() {
    case(79).unwrap()
}

#[test]
fn widened_sum_must_check_each_addition() {
    let coeff = 9 * 10i128.pow(37);
    let t = DecimalDType::new(38, 2);
    let x = DecimalArray::from_iter([coeff, -coeff], t);
    let p = group(&["d"], vec![ColumnPlan::resident(x.into_array())]);
    let expr = DecimalMath.new_expr(
        Output::checked_i128(NumericOperator::Add, 2),
        [col("d"), col("d")],
    );
    let req = AggRequest::expr(
        expr.bind(p.dtype()).unwrap(),
        SumV2.bind(Default::default()),
    );
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Emit::scalar_aggregate(vec![req]),
    };
    let got = image::scan(
        p,
        query,
        &SESSION,
        Default::default(),
        |_, _| unreachable!(),
    );
    assert!(
        got.is_err(),
        "overflowing i128 intermediate hidden by cancellation"
    );
}

#[test]
fn stored_negative_zero_matches_the_initial_float_prefix() -> vortex_error::VortexResult<()> {
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let data = PrimitiveArray::from_iter([-0.0f64]).into_array();
    let table = ZoneTable::from_zones(
        data.dtype().clone(),
        [1].into(),
        &[Zone {
            sum: Some((-0.0f64).into()),
            nan_count: Some(0),
            null_count: Some(0),
            ..Default::default()
        }],
        &mut ctx,
    )?;
    let plan = Arc::into_inner(group(&["x"], vec![ColumnPlan::resident(data)]))
        .unwrap()
        .with_field_zones(move |path| {
            (path == [FieldOrdinal(0)]).then(|| Cell::ready(table.clone()))
        });
    let opts = NumericalAggregateOpts::default();
    let x = col("x").bind(plan.dtype())?;
    let requests = [
        Sum.bind(opts),
        Mean::combined().bind(PairOptions(opts, opts)),
        SumV2.bind(opts),
        NullableSum.bind(opts),
    ]
    .map(|func| AggRequest::expr(x.clone(), func).with_float_reassociation());
    let result = plan
        .scalar_partial(&requests, &mut ctx)
        .unwrap()
        .execute::<StructArray>(&mut ctx)?;
    for state in result.iter_unmasked_fields() {
        let value = state.execute_scalar(0, &mut ctx)?;
        let sum = value
            .as_struct_opt()
            .and_then(|s| s.field("sum"))
            .unwrap_or(value);
        assert_eq!(sum.as_primitive().as_::<f64>().unwrap().to_bits(), 0);
    }
    Ok(())
}

#[test]
fn ordered_sum_and_mean_share_a_prefix_across_files() -> vortex_error::VortexResult<()> {
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut files = Vec::new();
    for (value, n) in [(1e16_f64, 1), (1., 32)] {
        let data = ConstantArray::new(value, n).into_array();
        let table = ZoneTable::from_zones(
            data.dtype().clone(),
            [n as u64].into(),
            &[Zone {
                sum: Some((value * n as f64).into()),
                nan_count: Some(0),
                null_count: Some(0),
                ..Default::default()
            }],
            &mut ctx,
        )?;
        let plan = group(&["x"], vec![ColumnPlan::resident(data)]);
        files.push(Arc::new(
            Arc::try_unwrap(plan)
                .ok()
                .unwrap()
                .with_field_zones(move |path| {
                    (path == [FieldOrdinal(0)]).then(|| Cell::ready(table.clone()))
                }),
        ));
    }
    let x = col("x").bind(files[0].dtype())?;
    let opts = NumericalAggregateOpts::default();
    let sum = AggRequest::expr(x.clone(), Sum.bind(opts));
    let mean = AggRequest::expr(x, Mean::combined().bind(PairOptions(opts, opts)));
    let relaxed = sum.clone().with_float_reassociation();
    assert!(files[1].scalar_partial(&[relaxed], &mut ctx).is_some());
    assert!(
        files[1]
            .scalar_partial(std::slice::from_ref(&sum), &mut ctx)
            .is_none()
    );
    let plan = Arc::new(Plan::concat(files[0].dtype().clone(), files)?);
    let requests = vec![sum, mean];
    let mut merger = AccumulatorSet::new(&requests, |_| true)?;
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Emit::scalar_aggregate(requests),
    };
    let out = image::scan(
        plan,
        query,
        &SESSION,
        image::Setup {
            workers: 4,
            batch: 8,
            ..Default::default()
        },
        |_, _| unreachable!(),
    )?;
    assert_eq!(out.batches.len(), 1);
    merger.merge(&out.batches[0].array, &mut ctx)?;
    let results = merger.finish()?;
    for (actual, expected) in results.iter().zip([1e16f64, 1e16 / 33.]) {
        assert_eq!(
            actual.as_primitive().as_::<f64>().unwrap().to_bits(),
            expected.to_bits()
        );
    }
    Ok(())
}

#[test]
fn grouped_checked_sum_keeps_the_host_prefix() -> vortex_error::VortexResult<()> {
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let dict = |entries: i32| {
        DictArray::try_new(
            PrimitiveArray::from_iter([0u32, 0]).into_array(),
            PrimitiveArray::from_iter(7..7 + entries).into_array(),
        )
        .map(IntoArray::into_array)
    };
    for keys in [
        dict(3)?,
        dict(1)?,
        PrimitiveArray::from_iter([7i32, 7]).into_array(),
        ConstantArray::new(7i32, 2).into_array(),
    ] {
        for (first, rest, expected) in [
            (i64::MAX, [1, -1], None),
            (-1, [i64::MAX, 1], Some(i64::MAX)),
        ] {
            let a = group(
                &["k", "x"],
                vec![
                    ColumnPlan::resident(PrimitiveArray::from_iter([7i32]).into_array()),
                    values(&[first]),
                ],
            );
            let b = group(
                &["k", "x"],
                vec![ColumnPlan::resident(keys.clone()), values(&rest)],
            );
            let plan = Arc::new(Plan::concat(a.dtype().clone(), vec![a, b])?);
            let req =
                AggRequest::expr(col("x").bind(plan.dtype())?, SumV2.bind(Default::default()));
            for ordered in [true, false] {
                let query = Query {
                    rows: None,
                    filter: None,
                    ordered,
                    wanted: Wanted::All,
                    emit: Emit::grouped_aggregate(
                        vec![col("k").bind(plan.dtype())?],
                        vec![req.clone()],
                    )?,
                };
                let mut out = image::scan(
                    plan.clone(),
                    query,
                    &SESSION,
                    image::Setup {
                        workers: 2,
                        ..Default::default()
                    },
                    |_, _| unreachable!(),
                )?;
                // Physical order is one legal merge order for unordered delivery.
                out.batches
                    .sort_by_key(|b| if ordered { b.sequence } else { b.start });
                let mut acc = req.func().accumulator(&req.input_dtype())?;
                for batch in out.batches {
                    let fields = batch.array.execute::<StructArray>(&mut ctx)?;
                    for row in 0..fields.len() {
                        assert_eq!(
                            fields.unmasked_field(0).execute_scalar(row, &mut ctx)?,
                            7i32.into()
                        );
                        acc.combine_partials(
                            &fields.unmasked_field(1).execute_scalar(row, &mut ctx)?,
                        )?;
                    }
                }
                assert_eq!(acc.finish()?.as_primitive().as_::<i64>(), expected);
            }
        }
    }
    Ok(())
}
