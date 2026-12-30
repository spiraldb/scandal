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

#[test]
fn tighten_between_any_two_turns() -> VortexResult<()> {
    let values = [3i64, 1, 2, 0, 6, 7, 4, 5];
    let key = Arc::try_unwrap(ints(values, &[8], 1024)).ok().unwrap();
    let session = crate::session::new_scan_session();
    let zones = ZoneTable::from_zones(
        key.dtype().clone(),
        [4, 8].into(),
        &[0_i64, 4].map(|lo| Zone {
            min: Some(lo.into()),
            upper: Some(InclusiveUpper((lo + 3).into())),
            ..Default::default()
        }),
        &mut ExecutionCtx::new(session.clone()),
    )?;
    let payload = ints(0..8, &[8], 0);
    let child = table(vec![payload.clone(), ints(values, &[8], 1024)]);
    let bounds = Cell::ready(zones);
    let direct = table(vec![payload, Arc::new(key.with_zones(bounds.clone()))]);
    let catalog = Arc::new(
        Plan::concat(child.dtype().clone(), vec![child])?
            .with_field_zones(move |path| (path == [FieldOrdinal(1)]).then(|| bounds.clone())),
    );
    for (old, new, projected) in [
        (8, 4, false),
        (8, 0, false),
        (8, 2, true),
        (6, 3, true),
        (6, 4, true),
        (4, 1, true),
    ] {
        let plan = if new < 2 { &catalog } else { &direct };
        for change in 0.. {
            let bound = Arc::new(AtomicI64::new(old));
            let read = bound.clone();
            let hint = dynamic(
                CompareOperator::Lt,
                move || Some(read.load(Relaxed).into()),
                DType::Primitive(PType::I64, NonNullable),
                true,
                vortex_expr::col("b"),
            );
            let query = Query {
                filter: None,
                rows: None,
                ordered: false,
                wanted: Wanted::Candidates(vec![Advice::new(hint.bind(plan.dtype())?)?]),
                emit: Path::project(
                    plan.dtype(),
                    vec![FieldOrdinal(usize::from(projected)).into()],
                )?,
            };
            let scan = Program::new(plan.clone(), query, session.clone())?
                .drive(Config::new(session.clone()), false)?;
            let mut worker = scan.driver().unwrap();
            let root = scan.root.load_full().unwrap();
            let d = root.as_ref().as_ref().unwrap();
            let test = d.program.query.conditions.get(ConditionId(0));
            let mut rows = vec![];
            let mut turn = 0;
            loop {
                if turn == change {
                    bound.store(new, Relaxed);
                }
                turn += 1;
                match scan.step(&mut worker, &|| 1)? {
                    Progress::Idle => {
                        let read = scan.next_read(1, None).unwrap();
                        assert!(projected || read.span().offset == 0);
                        read.land(1, Ok(vec![0].into()));
                    }
                    Progress::Continue => (),
                    Progress::Output(batch) => rows.extend(batch.positions()),
                    Progress::Done => break,
                }
            }
            let limit = if test.revision() == 0 { old } else { new };
            let expected: Vec<_> = (0..8).filter(|&i| values[i as usize] < limit).collect();
            assert_eq!(rows, expected, "{old} -> {new} at {change}");
            let stats = scan.stats();
            if !projected {
                assert_eq!((stats.values_tested, stats.column_work[1][0]), (0, 0));
                let rate = d.program.rates[&Work(Goal::Test(test.id()))].get(test.revision());
                assert_eq!(rate.trials, 0);
            }
            assert!(stats.values_tested <= 4 * (u64::from(old == 6) + u64::from(limit % 4 != 0)));
            if change >= turn {
                break;
            }
        }
    }
    Ok(())
}
