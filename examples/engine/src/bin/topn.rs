use std::sync::Arc;

use scandal::plan::FloatOrder;
use scandal::scan::{OrderKey, Scan, TopN, Wanted};
use scandal::session::new_scan_session;
use tutorial_engine::{count_rows, local_config, open_orders, refunds, run_serial};
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::col;

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;

    let mut limit = refunds(&plan)?;
    limit.ordered = true;
    limit.wanted = Wanted::First(10);
    let first = Scan::open(Arc::clone(&plan), limit, local_config(session.clone()))?;
    let first_rows = count_rows(&first, &file)?;
    assert_eq!(first_rows, 10);

    let mut query = refunds(&plan)?;
    let key = OrderKey {
        expr: col("amount").bind(plan.dtype())?,
        descending: true,
        nulls_first: false,
    };
    query.wanted = if key.supported() {
        Wanted::TopN(TopN {
            keys: vec![key],
            float_order: FloatOrder::TotalOrder,
            limit: 5,
            offset: 0,
            complete: true,
        })
    } else {
        Wanted::All
    };
    let top = Scan::open(plan, query, local_config(session.clone()))?;
    let mut ctx = ExecutionCtx::new(session);
    let mut amounts = Vec::new();
    let top_rows = run_serial(&top, &file, |batch| {
        for i in 0..batch.array.len() {
            let row = batch.array.execute_scalar(i, &mut ctx)?;
            let amount = row
                .as_struct()
                .field("amount")
                .and_then(|v| v.as_primitive().as_::<i64>())
                .ok_or_else(|| vortex_err!("missing amount"))?;
            amounts.push(amount);
        }
        Ok(())
    })?;
    // The host still owns the final ordering.
    amounts.sort_unstable();
    assert_eq!(amounts, [10_060, 10_080, 10_080, 10_080, 10_080]);
    println!("first-10: {first_rows} rows; top-5 candidates: {top_rows} rows");
    Ok(())
}
