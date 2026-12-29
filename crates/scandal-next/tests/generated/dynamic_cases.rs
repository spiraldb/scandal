use super::*;
use std::fmt;
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::pack;
use vortex_functions::dynamic_expression::DynamicExpressionSource;
use vortex_functions::expr::dynamic_expression;

#[derive(Debug)]
struct Source(bool);
impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "advice")
    }
}
impl DynamicExpressionSource for Source {
    fn generation(&self) -> u64 {
        0
    }
    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        if self.0 {
            vortex_bail!("no current bounds")
        }
        dynamic(
            CompareOperator::Lt,
            || None,
            scope.as_struct_fields().field_by_index(0).unwrap(),
            false,
            col("0"),
        )
        .bind(scope)
    }
}

fn unavailable(seed: u64, error: bool) -> VortexResult<()> {
    let n = seed as usize % 23 + 1;
    let plan = group(
        &["x"],
        vec![ColumnPlan::resident(
            PrimitiveArray::from_iter(0..n as i64).into_array(),
        )],
    );
    let expr = dynamic_expression(Arc::new(Source(error)), vec![col("x")]).bind(plan.dtype())?;
    let q = Query {
        rows: None,
        ordered: true,
        filter: None,
        wanted: Wanted::Candidates(vec![Advice::new(expr)?]),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let a = image::scan(plan, q, &SESSION, Default::default(), |_, _| unreachable!())?;
    assert_eq!(n, a.batches.iter().map(|b| b.array.len()).sum::<usize>());
    Ok(())
}

pub(super) fn case(seed: u64) -> VortexResult<()> {
    if seed % 3 != 2 {
        return unavailable(seed, seed.is_multiple_of(3));
    }
    let step = seed % 21 + 8;
    let distinct = (seed % 7 + 2) as i64;
    let values = ColumnPlan::resident(PrimitiveArray::from_iter(0..distinct).into_array());
    let codes = ColumnPlan::resident(
        PrimitiveArray::from_iter((0..step as u32).map(|i| i % distinct as u32)).into_array(),
    );
    // Independent code pages share a dictionary across projection batches.
    let codes = Arc::new(ColumnPlan::concat(
        codes.dtype().clone(),
        vec![codes; 2 + (seed % 5) as usize],
    )?);
    let plan = group(&["x"], vec![Arc::new(ColumnPlan::dict(codes, values)?)]);
    let calls = Arc::new(AtomicI64::new(0));
    let reads = calls.clone();
    let pred = dynamic(
        CompareOperator::Lt,
        move || {
            Some(
                if reads.fetch_add(1, Relaxed) == 0 {
                    distinct
                } else {
                    0
                }
                .into(),
            )
        },
        plan.dtype().as_struct_fields().field_by_index(0).unwrap(),
        true,
        col("x"),
    );
    let expr = pack([("yes", pred)], Nullability::NonNullable).bind(plan.dtype())?;
    let q = Query {
        rows: None,
        ordered: true,
        filter: None,
        wanted: Wanted::All,
        emit: Emit::Project(expr),
    };
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = image::scan(
        plan,
        q,
        &SESSION,
        image::Setup {
            batch: step as usize,
            ..Default::default()
        },
        |_, _| unreachable!(),
    )?;
    assert!(a.batches.len() > 1);
    assert_eq!(calls.load(Relaxed) as usize, a.batches.len(), "seed {seed}");
    for (i, b) in a.batches.iter().enumerate() {
        let field = b
            .array
            .clone()
            .execute::<StructArray>(&mut ctx)?
            .unmasked_field(0)
            .clone();
        for j in 0..field.len() {
            assert_eq!(
                field.execute_scalar(j, &mut ctx)?.as_bool().value(),
                Some(i == 0),
                "batch {i} seed {seed}"
            );
        }
    }
    Ok(())
}

use scandal_next::plan::UnnestSpec;
use vortex_array::aggregate_fn::{EmptyOptions, fns::first::First};
use vortex_array::dtype::FieldPath;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_functions::dynamic::DynamicComparison;

#[derive(Debug)]
struct Moving(AtomicI64);

impl fmt::Display for Moving {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("moving")
    }
}

impl DynamicExpressionSource for Moving {
    fn generation(&self) -> u64 {
        self.0.load(Relaxed) as u64
    }
    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        self.0.fetch_add(1, Relaxed);
        if scope
            .as_struct_fields()
            .field_by_index(0)
            .unwrap()
            .is_nullable()
        {
            vortex_expr::is_not_null(col("0")).bind(scope)
        } else {
            lit(true).bind(scope)
        }
    }
}

pub(super) fn shared(seed: u64) -> VortexResult<()> {
    let n = 2 + (seed % 9) as i64;
    let x = ColumnPlan::resident(PrimitiveArray::from_iter(0..n).into_array());
    let mut p = group(
        &["x", "y"],
        vec![
            x.clone(),
            ColumnPlan::resident(
                PrimitiveArray::from_option_iter((0..n).map(|x| (x != 0).then_some(x)))
                    .into_array(),
            ),
        ],
    );
    let dt = p.dtype();
    let source = Arc::new(Moving(AtomicI64::new(0)));
    let calls = source.clone();
    let pred = dynamic(
        CompareOperator::Lt,
        move || {
            Some(
                if calls.0.fetch_add(1, Relaxed) == 0 {
                    n
                } else {
                    1i64
                }
                .into(),
            )
        },
        x.dtype().clone(),
        false,
        col("x"),
    )
    .bind(dt)?;
    let other = pred
        .as_opt::<DynamicComparison>()
        .unwrap()
        .with_operator(CompareOperator::Gte, true);
    let inverse = BoundExpression::try_new(DynamicComparison.bind(other), [col("x").bind(dt)?])?;
    let mut filter = None;
    let mut wanted = Wanted::All;
    let emit = match seed % 8 {
        0 => Emit::grouped_aggregate(
            vec![pred.clone(), pred.clone()],
            vec![AggRequest::expr(pred, First.bind(EmptyOptions))],
        )?,
        1 => Emit::scalar_aggregate(vec![
            AggRequest::expr(pred, First.bind(EmptyOptions)),
            AggRequest::expr(inverse, First.bind(EmptyOptions)),
        ]),
        2 => Emit::Project(vortex_expr::bound::pack(
            [("lt", pred), ("ge", inverse)],
            Nullability::NonNullable,
        )),
        3 => Emit::Project(
            pack(
                [
                    ("a", dynamic_expression(source.clone(), vec![col("x")])),
                    ("b", dynamic_expression(source.clone(), vec![col("y")])),
                ],
                Nullability::NonNullable,
            )
            .bind(dt)?,
        ),
        4 | 7 => {
            wanted = Wanted::First(1);
            let lists = ColumnPlan::list(
                DType::List(Arc::new(x.dtype().clone()), Nullability::NonNullable),
                ColumnPlan::resident(PrimitiveArray::from_iter(0..=n as u64).into_array()),
                x.clone(),
                None,
            )?;
            let cold = ColumnPlan::array(
                n as u64,
                x.dtype().clone(),
                Span {
                    object: 0,
                    offset: 0,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter(0..n).into_array()),
            );
            p = group(&["x", "a"], vec![Arc::new(cold), Arc::new(lists)]);
            filter = Some(lt(col("x"), lit(0i64)).bind(p.dtype())?);
            let path = FieldPath::from_name("a");
            let row = UnnestSpec::virtual_row_dtype(
                p.dtype(),
                &path,
                scandal_next::plan::UnnestNullHandling::Drop,
            )?;
            if seed % 8 == 7 {
                filter = None;
                let projection = dynamic_expression(Arc::new(Source(true)), vec![col("a")]);
                Emit::unnest(
                    UnnestSpec::new(
                        path,
                        pack([("v", projection)], Nullability::NonNullable).bind(&row)?,
                    )
                    .with_post_filter(lit(false).bind(&row)?),
                )
            } else {
                let test = dynamic_expression(Arc::new(Source(true)), vec![vortex_expr::root()])
                    .bind(x.dtype())?;
                Emit::unnest(
                    UnnestSpec::new(
                        path,
                        pack([("v", col("a"))], Nullability::NonNullable).bind(&row)?,
                    )
                    .with_element_filter(test),
                )
            }
        }
        k => {
            if k == 5 {
                wanted = Wanted::Candidates(vec![Advice::new(pred.clone())?]);
            } else {
                filter = Some(pred.clone());
            }
            Emit::Project(vortex_expr::bound::pack(
                [("yes", pred)],
                Nullability::NonNullable,
            ))
        }
    };
    let q = Query {
        rows: None,
        ordered: true,
        filter,
        wanted,
        emit,
    };
    let results = image::scan(
        p,
        q,
        &SESSION,
        image::Setup {
            sources: image::one(b"file"),
            ..Default::default()
        },
        |_, _| Ok(vec![0].into()),
    )?;
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    for batch in results.batches {
        let a = batch.array.execute::<StructArray>(&mut ctx)?;
        for i in 0..a.len() {
            let field = |j, ctx: &mut ExecutionCtx| {
                a.unmasked_field(j)
                    .execute_scalar(i, ctx)
                    .unwrap()
                    .as_bool()
                    .value()
            };
            match seed % 8 {
                3 => {
                    assert_eq!(field(0, &mut ctx), Some(true));
                    assert_eq!(field(1, &mut ctx), Some(i != 0));
                }
                0 => assert_eq!(field(0, &mut ctx), field(1, &mut ctx), "seed {seed}"),
                2 => assert_ne!(field(0, &mut ctx), field(1, &mut ctx), "seed {seed}"),
                5 | 6 => assert_eq!(field(0, &mut ctx), Some(true)),
                _ => (),
            }
        }
    }
    if !matches!(seed % 8, 4 | 7) {
        assert_eq!(source.0.load(Relaxed), 1, "seed {seed}");
    }
    Ok(())
}
