use scandal::plan::{Emit, Plan};
use scandal::scan::{Query, Wanted};
use vortex_array::dtype::Nullability;
use vortex_error::VortexResult;
use vortex_expr::{Expression, and, col, eq, lit, pack};

pub fn daily_refunds(plan: &Plan) -> VortexResult<Query> {
    let filter = and(
        eq(col("day"), lit("2026-03-14")),
        eq(col("status"), lit("refunded")),
    );
    project(plan, filter)
}

pub fn refunds(plan: &Plan) -> VortexResult<Query> {
    project(plan, eq(col("status"), lit("refunded")))
}

fn project(plan: &Plan, filter: Expression) -> VortexResult<Query> {
    let emit = Emit::Project(
        pack(
            [("customer", col("customer")), ("amount", col("amount"))],
            Nullability::NonNullable,
        )
        .bind(plan.dtype())?,
    );
    let filter = filter.bind(plan.dtype())?;
    Ok(Query {
        rows: None,
        filter: Some(filter),
        emit,
        ordered: false,
        wanted: Wanted::All,
    })
}
