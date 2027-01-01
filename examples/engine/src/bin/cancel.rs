use scandal::plan::Emit;
use scandal::scan::{Query, Scan, Wanted};
use scandal::session::new_scan_session;
use tutorial_engine::{local_config, open_orders, run_serial};
use vortex_array::dtype::Nullability;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{col, pack};

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let query = Query {
        rows: None,
        filter: None,
        emit: Emit::Project(
            pack([("customer", col("customer"))], Nullability::NonNullable).bind(plan.dtype())?,
        ),
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(plan, query, local_config(session))?;

    let mut seen = 0;
    let result = run_serial(&scan, &file, |b| {
        seen += b.array.len();
        if seen >= 5_000 {
            let err = vortex_err!("host stopped after {seen} rows");
            scan.cancel(err.clone());
            return Err(err);
        }
        Ok(())
    });
    let error = result
        .err()
        .ok_or_else(|| vortex_err!("scan continued after cancellation"))?;
    assert_eq!(seen, 5_000);
    assert!(scan.next_read(tutorial_engine::now()).is_none());
    println!("cancel result: {error}");
    Ok(())
}
