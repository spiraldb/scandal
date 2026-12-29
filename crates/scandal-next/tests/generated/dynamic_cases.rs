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
