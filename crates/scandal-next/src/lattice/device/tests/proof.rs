use super::*;
use crate::plan::{Cell, Evidence};
use crate::scan::LinkEstimate;

fn zoned(column: ColumnPlan, offset: u64, len: u32, values: impl Iterator<Item = i64>) -> Arc<ColumnPlan> {
    let zones: Vec<_> = values.map(|v| Zone {
        min: Some(v.into()),
        upper: Some(InclusiveUpper(v.into())),
        ..Default::default()
    }).collect();
    let map = ZoneTable::from_zones(
        column.dtype().clone(),
        (1..=column.rows()).collect::<Vec<_>>().into(),
        &zones,
        &mut ExecutionCtx::new(scandal::session::new_scan_session()),
    ).unwrap();
    let cell = Cell::read(Span { object: 0, offset, len }, move |_| Ok(Step::Ready(map.clone(), 0)));
    Arc::new(column.with_evidence(Evidence::zones(cell)))
}

fn pages(base: u64) -> Arc<ColumnPlan> {
    let col = Arc::try_unwrap(ints(0..12, &(1..=12).collect::<Vec<_>>(), base)).ok().unwrap();
    zoned(col, base + 100, 1, 0..12)
}

fn small_keys() -> vortex_expr::Expression {
    vortex_expr::lt(vortex_expr::col("a"), vortex_expr::lit(1i64))
}

fn remote(plan: Arc<Plan>, filter: vortex_expr::Expression, slots: usize) -> scan::Scan {
    let query = Query {
        rows: None,
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        ordered: false,
        wanted: Wanted::All,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
    };
    let config = Config {
        engine: scan::Engine::Cursor,
        workers: slots,
        reads: slots,
        memory: 1 << 30,
        link: LinkEstimate::OBJECT_STORE,
        ..Config::new(scandal::session::new_scan_session())
    };
    scan::Scan::open(plan, query, config).unwrap()
}

fn first_wave(scan: scan::Scan) -> Vec<u64> {
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
    reads(&scan).iter().map(|r| r.span().offset).collect()
}

#[test]
fn last_slot_goes_to_the_proof_before_a_speculative_page() {
    let f0 = table(vec![ints([0], &[1], 0)]);
    let f1 = table(vec![pages(10)]);
    let plan = Arc::new(Plan::concat(f0.dtype().clone(), vec![f0, f1]).unwrap());
    assert_eq!(first_wave(remote(plan, small_keys(), 2)), [0, 110]);
}
