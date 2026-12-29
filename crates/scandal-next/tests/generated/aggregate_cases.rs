//! Compare aggregate partials in delivery order with the physical row sequence.
use super::*;
use scandal_next::plan::NullableSum;
use vortex_array::aggregate_fn::{EmptyOptions, NumericalAggregateOpts, fns::first::First};
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::{DecimalDType, i256};
use vortex_array::validity::Validity;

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

fn evidence(p: Arc<Plan>, dtype: DType, vals: &[i64], path: Vec<FieldOrdinal>) -> Arc<Plan> {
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
            .with_evidence(Evidence::Zones(Arc::new(move |field| {
                (field == path).then(|| Cell::ready(table.clone()))
            }))),
    )
}

fn values(vals: &[i64]) -> Arc<ColumnPlan> {
    ColumnPlan::resident(PrimitiveArray::from_iter(vals.iter().copied()).into_array())
}

fn prefix(rng: &mut Random) {
    let n = 2 + rng.draw(24);
    let vals = (0..n as i64).rev().collect::<Vec<_>>();
    let x = values(&vals);
    let p = evidence(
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
    let p = evidence(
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
            evidence(p, x.dtype().clone(), &vals, vec![FieldOrdinal(0)])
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
    let dt = DecimalDType::try_new(39, 0).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = DecimalArray::try_new(
        vortex_buffer::buffer![
            i256::from_parts(0, 1),
            i256::from_parts(rng.draw(10) as u128, 0)
        ],
        dt,
        Validity::Array(BoolArray::from_iter([false, true]).into_array()),
        &mut ctx,
    )
    .unwrap();
    let p = group(&["a"], vec![ColumnPlan::resident(a.into_array())]);
    let expr = scandal_next::kernel::decimal::arithmetic(
        NumericOperator::Add,
        dt,
        dt,
        dt,
        [col("a"), col("a")],
    )
    .unwrap();
    let emit = Emit::Project(
        vortex_expr::pack([("v", expr)], Nullability::NonNullable)
            .bind(p.dtype())
            .unwrap(),
    );
    let batches = run(p, emit, rng);
    assert!(
        batches[0]
            .unmasked_field(0)
            .execute_scalar(0, &mut ctx)
            .unwrap()
            .is_null()
    );
}

pub(super) fn case(seed: u64) -> vortex_error::VortexResult<()> {
    let cases = [prefix, parent, ordered, zero, decimal];
    cases[seed as usize % cases.len()](&mut Random(seed));
    Ok(())
}
