use super::*;
use crate::condition::join::JoinFilter;

fn candidates(
    plan: Arc<Plan>,
    filter: &JoinFilter,
    project_key: bool,
    rows: Option<RowSet>,
    workers: usize,
) -> VortexResult<Arc<ScanState>> {
    let mut fields = vec![FieldOrdinal(0).into()];
    if project_key {
        fields.push(FieldOrdinal(1).into());
    }
    let query = Query {
        rows,
        filter: None,
        ordered: false,
        wanted: Wanted::Candidates(vec![
            JoinFilter::default().advice(if project_key { "b" } else { "a" }, plan.dtype())?,
            filter.advice(if project_key { "a" } else { "b" }, plan.dtype())?,
        ]),
        emit: Path::project(plan.dtype(), fields)?,
    };
    let cfg = Config {
        workers,
        reads: 4,
        memory: 4096,
        ..Config::new(crate::session::new_scan_session())
    };
    Program::new(plan, query, cfg.session.clone())?.drive(cfg, false)
}

#[test]
fn a_published_key_counts_on_its_first_use() -> VortexResult<()> {
    // The key page spans three strips. Publish just before the first or second.
    for after in [0, 1] {
        let filter = JoinFilter::default();
        let plan = table(vec![
            ints(0..12, &[4, 8, 12], 0),
            ints(0..12, &[9, 10, 11, 12], 1024),
        ]);
        let scan = candidates(plan, &filter, false, None, 1)?;
        let mut worker = scan.driver().unwrap();
        let root = scan.root.load();
        let d = root.as_deref().unwrap().as_ref().unwrap();
        while d.active[0].load().is_none() || d.history.lock().len() < after {
            assert!(matches!(scan.step(&mut worker, &|| 1)?, Progress::Continue));
        }
        assert_eq!(d.extent.load(Relaxed), after as u64);
        let mut keys = filter.build(12, 1024);
        keys.extend([5i64].into_iter());
        keys.finish();
        while !d.history.lock().contains_key(&(4 * after as u64)) {
            if let Some(read) = scan.next_read(1, None) {
                read.land(1, Ok(vec![0].into()));
            }
            assert!(matches!(
                scan.step(&mut worker, &|| 1)?,
                Progress::Continue | Progress::Output(_)
            ));
        }
        assert_eq!(d.extent.load(Relaxed), 1025 - 8 * after as u64);
    }
    Ok(())
}

#[test]
fn a_shared_edge_does_not_pay_for_the_next_page() -> VortexResult<()> {
    let filter = JoinFilter::default();
    let plan = table(vec![
        ints(0..16, &[4, 8, 12, 16], 1024),
        ints(0..16, &[4, 13, 14, 15, 16], 0),
    ]);
    let rows = RowSet::from_range(1..4).union(&RowSet::from_range(8..12));
    let scan = candidates(plan, &filter, false, Some(rows), 1)?;
    let mut keys = filter.build(16, 1024);
    keys.extend([1i64, 9].into_iter());
    keys.finish();
    let mut worker = scan.driver().unwrap();
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    while !d.history.lock().contains_key(&8) {
        if let Some(read) = scan.next_read(1, None) {
            let len = read.span().len;
            read.land(1, Ok(vec![0; len as usize].into()));
        }
        assert!(matches!(
            scan.step(&mut worker, &|| 1)?,
            Progress::Continue | Progress::Output(_)
        ));
    }
    // The first page shares its boundary with a page unused until row 8.
    assert_eq!(d.extent.load(Relaxed), 1040 - 8 + 1);
    Ok(())
}

fn resident_keys() -> Arc<ColumnPlan> {
    let pages =
        [0, 2].map(|i| ColumnPlan::resident(PrimitiveArray::from_iter(i..i + 2i64).into_array()));
    Arc::new(ColumnPlan::concat(pages[0].dtype().clone(), pages.into()).unwrap())
}

#[test]
fn late_resident_rejection_shrinks_the_window() -> VortexResult<()> {
    let filter = JoinFilter::default();
    let scan = candidates(
        table(vec![resident_keys(), ints(0..4, &[2, 4], 0)]),
        &filter,
        true,
        None,
        2,
    )?;
    let mut worker = scan.driver().unwrap();
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    while scan.stats().pages_decoded < 2 {
        assert!(matches!(scan.step(&mut worker, &|| 1)?, Progress::Continue));
    }
    filter.build(4, 1024).finish();
    while matches!(scan.step(&mut worker, &|| 1)?, Progress::Continue) {}
    assert!(scan.stats().late_rejections >= 2);
    assert_eq!(d.width.load(Relaxed), 2);
    Ok(())
}

#[test]
fn only_live_key_pages_are_needed_before_payload() -> VortexResult<()> {
    let filter = JoinFilter::default();
    let scan = candidates(
        table(vec![resident_keys(), ints(0..4, &[4], 0)]),
        &filter,
        true,
        Some(RowSet::from_range(0..2)),
        1,
    )?;
    let mut worker = scan.driver().unwrap();
    while scan.stats().pages_decoded == 0 {
        assert!(matches!(scan.step(&mut worker, &|| 1)?, Progress::Continue));
    }
    filter.build(4, 1024).finish();
    while matches!(scan.step(&mut worker, &|| 1)?, Progress::Continue) {}
    assert_eq!(scan.stats().late_rejections, 2);
    assert!(scan.next_read(2, None).is_none());
    Ok(())
}
