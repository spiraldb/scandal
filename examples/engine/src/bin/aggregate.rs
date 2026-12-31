use std::sync::Arc;

use scandal::kernel::group_by::PartialMerger;
use scandal::plan::{AggRequest, Emit};
use scandal::scan::{Query, Scan, Wanted};
use scandal::session::new_scan_session;
use tutorial_engine::{local_config, open_orders, run_serial};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{col, eq, lit};

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let keys = vec![col("status").bind(plan.dtype())?];
    let measures = vec![
        AggRequest::row_count(),
        AggRequest::expr(
            col("amount").bind(plan.dtype())?,
            Sum.bind(Default::default()),
        ),
    ];
    let query = Query {
        rows: None,
        filter: Some(eq(col("day"), lit("2026-03-14")).bind(plan.dtype())?),
        emit: Emit::grouped_aggregate(keys, measures)?,
        ordered: false,
        wanted: Wanted::All,
    };
    let config = local_config(session.clone());
    let scan = Scan::open(Arc::clone(&plan), query, config)?;
    let mut ctx = ExecutionCtx::new(session);
    let mut rows = 0u64;
    let mut amount = 0i64;
    let partials = run_serial(&scan, &file, |b| {
        for r in 0..b.array.len() {
            let partial = b.array.execute_scalar(r, &mut ctx)?;
            println!("partial: {partial}");
            let fields = partial.as_struct();
            rows += fields
                .field("a0")
                .ok_or_else(|| vortex_err!("missing aggregate value"))?
                .as_primitive()
                .as_::<u64>()
                .ok_or_else(|| vortex_err!("missing aggregate value"))?;
            amount += fields
                .field("a1")
                .ok_or_else(|| vortex_err!("missing aggregate value"))?
                .as_primitive()
                .as_::<i64>()
                .ok_or_else(|| vortex_err!("missing aggregate value"))?;
        }
        Ok(())
    })?;

    assert_eq!(rows, 20_000);
    assert_eq!(amount, 101_990_000);

    // The footer alone can answer an unfiltered COUNT(*).
    let scalar_q = Query {
        rows: None,
        filter: None,
        emit: Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        ordered: false,
        wanted: Wanted::All,
    };
    let partial = scalar_q
        .metadata_partial(&plan, &mut ctx)
        .ok_or_else(|| vortex_err!("missing Parquet row count"))?;
    let mut merger = PartialMerger::new(scalar_q.emit.aggregates(), |_| true)?;
    merger.merge(&partial, &mut ctx)?;
    let values = merger.finish()?;
    assert_eq!(values[0].as_primitive().as_::<u64>(), Some(40_000));
    println!(
        "metadata COUNT(*): {} (0 reads, {partials} grouped partials)",
        values[0]
    );
    Ok(())
}
