//! See ../step2.rs for binding the filter and projection.

use scandal::scan::Scan;
use scandal::session::new_scan_session;
use tutorial_engine::{daily_refunds, local_config, open_orders, run_serial};
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let mut query = daily_refunds(&plan)?;
    query.ordered = true;
    let scan = Scan::open(plan, query, local_config(session.clone()))?;

    let mut ctx = ExecutionCtx::new(session);
    let total = run_serial(&scan, &file, |batch| {
        let first = batch.array.execute_scalar(0, &mut ctx)?;
        println!(
            "batch {}: {} rows, first={first}",
            batch.sequence,
            batch.array.len()
        );
        Ok(())
    })?;
    assert_eq!(total, 1_000);
    println!("total: {total} rows");
    Ok(())
}
