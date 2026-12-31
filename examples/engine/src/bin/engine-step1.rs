//! See ../step1.rs for opening the footer and driving the worker.

use std::sync::Arc;

use scandal::plan::Emit;
use scandal::scan::{Config, Query, Scan, Wanted};
use scandal::session::new_scan_session;
use tutorial_engine::{now, open_orders, run_serial};
use vortex_error::VortexResult;
use vortex_expr::root;

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let query = Query {
        rows: None,
        filter: None,
        emit: Emit::Project(root().bind(plan.dtype())?),
        ordered: true,
        wanted: Wanted::All,
    };
    let mut config = Config::new(session);
    config.clock = Arc::new(now);
    let scan = Scan::open(plan, query, config)?;

    let total = run_serial(&scan, &file, |batch| {
        let cols = batch.array.dtype().as_struct_fields().nfields();
        assert_eq!(cols, 5);
        println!(
            "batch {}: {} rows, {cols} cols",
            batch.sequence,
            batch.array.len()
        );
        Ok(())
    })?;
    assert_eq!(total, 40_000);
    println!("total: {total} rows");
    Ok(())
}
