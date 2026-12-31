use scandal::scan::Scan;
use scandal::session::new_scan_session;
use tutorial_engine::{count_rows, daily_refunds, local_config, open_orders};
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let mut query = daily_refunds(&plan)?;
    query.ordered = true;
    let scan = Scan::open(plan, query, local_config(session))?;
    assert_eq!(count_rows(&scan, &file)?, 1_000);
    for (name, value) in scan.stats().metrics() {
        println!("{name}={value}");
    }
    Ok(())
}
