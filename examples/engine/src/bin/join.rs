use scandal::condition::join::JoinFilter;
use scandal::scan::{Scan, Wanted};
use scandal::session::new_scan_session;
use tutorial_engine::{count_rows, local_config, open_orders, refunds};
use vortex_error::VortexResult;

fn main() -> VortexResult<()> {
    let session = new_scan_session();
    let (file, plan) = open_orders(&session)?;
    let join = JoinFilter::default();
    let advice = join.advice("customer", plan.dtype())?;
    let mut query = refunds(&plan)?;
    query.wanted = Wanted::Candidates(vec![advice]);

    let build_keys = [1i64, 21, 41];
    let mut keys = join.build(build_keys.len() as u64, 1 << 20);
    keys.extend(build_keys.into_iter());
    // Only the complete build side can rule out a customer.
    keys.finish();

    let scan = Scan::open(plan, query, local_config(session))?;
    let rows = count_rows(&scan, &file)?;
    assert_eq!(rows, 60);
    println!("join candidates: {rows} rows");
    Ok(())
}
