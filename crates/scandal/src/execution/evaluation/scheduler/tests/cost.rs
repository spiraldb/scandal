use super::*;
use crate::condition::Advice;
use crate::execution::evaluation::scheduler::tests::{ints, table};
use crate::plan::FieldOrdinal;
use crate::plan::{Cell, Children, Evidence};
use crate::scan::LinkEstimate;
use crate::scan::Wanted;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_expr::{and, col, lit, lt};

#[test]
#[ignore = "picker cost, run on an isolated worker"]
fn twenty_conditions() {
    let session = crate::session::new_scan_session();
    let ends: Vec<_> = (1..=1000).collect();
    let names: Vec<_> = (0..20).map(|i| format!("c{i}")).collect();
    let filter = names
        .iter()
        .map(|n| lt(col(n.clone()), lit(2000i64)))
        .reduce(and)
        .unwrap();
    let root = DType::Struct(
        StructFields::new(
            names.iter().map(String::as_str).collect::<Vec<_>>().into(),
            vec![DType::Primitive(PType::I64, NonNullable); 20],
        ),
        NonNullable,
    );
    let columns = (0..20)
        .map(|i| {
            let plan = ints(0..1000, &ends, i * 10000);
            if i < 5 {
                // Price all five maps without buying any. Even after sharing
                // over 1,000 visits they must cost more than the exact plan.
                let map = Cell::read(
                    Span {
                        object: 0,
                        offset: (i + 1) * u64::from(u32::MAX),
                        len: u32::MAX,
                    },
                    |_| unreachable!(),
                );
                return Arc::new(
                    Arc::try_unwrap(plan)
                        .ok()
                        .unwrap()
                        .with_evidence(Evidence::zones(map)),
                );
            }
            plan
        })
        .collect();
    let query = Query {
        filter: Some(filter.bind(&root).unwrap()),
        emit: crate::fields::Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        ordered: false,
        wanted: crate::scan::Wanted::All,
    };
    let plan = Plan::group(1000, root, Children::resident(columns)).unwrap();
    let scan = Program::new(Arc::new(plan), query, session.clone())
        .unwrap()
        .drive(
            Config {
                link: LinkEstimate::OBJECT_STORE,
                workers: 2,
                reads: 2,
                ..Config::new(session)
            },
            false,
        )
        .unwrap();
    let mut worker = scan.driver().unwrap();
    while !matches!(scan.step(&mut worker, &|| 0).unwrap(), Progress::Idle) {}
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let file = d.active[0].load_full().unwrap();
    assert_eq!(file.maps(0).map(|m| m.cold.len()).sum::<usize>(), 5);
    let mut state: Facts = (
        RowSet::from_range(0..1),
        vec![],
        vec![Seen::default(); 20],
        None,
    );
    for _ in 0..1000 {
        state.1.extend((0..20).map(ConditionId));
        while !state.1.is_empty() {
            let k = file
                .pick(d, 0, &mut state, Some(&mut Fields::default()))
                .unwrap();
            state.1.remove(k.0);
        }
    }
}

#[test]
fn cheaper_cut_before_the_most_selective_advice() {
    let session = crate::session::new_scan_session();
    let plan = table(vec![ints(0..100, &[100], 0)]);
    let candidates =
        [1i64, 10].map(|n| Advice::new(lt(col("a"), lit(n)).bind(plan.dtype()).unwrap()).unwrap());
    let query = Query {
        filter: None,
        emit: crate::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        ordered: false,
        wanted: Wanted::Candidates(candidates.into()),
    };
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(Config::new(session), false)
        .unwrap();
    let mut worker = scan.driver().unwrap();
    loop {
        match scan.step(&mut worker, &|| 0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => break,
            _ => panic!("expected to wait for the projected page"),
        }
    }
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let file = d.active[0].load_full().unwrap();
    // Per input row the tests alone cost 20 + 10 and 1 + 100 with
    // delivery. Running the second before the first costs 1 + 2 + 1.
    let book = &d.program.rates;
    // The expensive join probe has only seen survivors. It must still
    // follow the cheap filter when the next strip arrives intact.
    let probe = &book[&Work(Goal::Test(ConditionId(0)))];
    probe.sample(0, 100, 99, 1000, 100, 2000);
    book[&Work(Goal::Test(ConditionId(1)))].sample(0, 100, 90, 100, 100, 100);
    book[&Work(Goal::Host)].returned(100., 100_000);
    let mut state = (
        RowSet::from_range(0..100),
        vec![ConditionId(0), ConditionId(1)],
        vec![Seen::default(); 2],
        None,
    );
    assert_eq!(file.pick(d, 0, &mut state, None).unwrap().0, 1);
}

#[test]
fn a_skipped_advisory_trial_releases_its_buyer() {
    let session = crate::session::new_scan_session();
    let plan = table(vec![ints(0..100, &[100], 0)]);
    let candidates =
        [1i64].map(|n| Advice::new(lt(col("a"), lit(n)).bind(plan.dtype()).unwrap()).unwrap());
    let query = Query {
        filter: None,
        emit: crate::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        ordered: false,
        wanted: Wanted::Candidates(candidates.into()),
    };
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(Config::new(session), false)
        .unwrap();
    let mut worker = scan.driver().unwrap();
    loop {
        match scan.step(&mut worker, &|| 0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => break,
            _ => panic!("expected to wait for the projected page"),
        }
    }
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let file = d.active[0].load_full().unwrap();
    let book = &d.program.rates;
    let id = ConditionId(0);
    let rate = &book[&Work(Goal::Test(id))];
    rate.sample(0, 100, 0, 100, 100, 1);
    book[&Work(Goal::Host)].returned(100., 100_000);
    for _ in 0..100 {
        rate.skip(0);
    }
    let mut state = (
        RowSet::from_range(0..100),
        vec![id],
        vec![Seen::default()],
        None,
    );
    let mut fields = Fields::default();
    let chosen = file.pick(d, 0, &mut state, Some(&mut fields));
    assert!(!state.1.is_empty() && chosen.is_some());
    assert_eq!(rate.get(0).buyers, 1);
    drop((fields, chosen));
    assert_eq!(rate.get(0).buyers, 0);
}

fn directory() -> Arc<ScanState> {
    let f = table(vec![ints(0..4, &[1, 2, 3, 4], 0)]);
    let query = Query {
        filter: None,
        emit: crate::fields::Path::project(f.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        ordered: false,
        wanted: Wanted::First(1),
    };
    let plan = Plan::concat(f.dtype().clone(), vec![f.clone(), f]).unwrap();
    let session = crate::session::new_scan_session();
    Program::new(Arc::new(plan), query, session.clone())
        .unwrap()
        .drive(Config::new(session), false)
        .unwrap()
}

#[test]
fn review_limit_only_counts_undelivered_prefix() {
    let scan = directory();
    let mut worker = scan.driver().unwrap();
    while !matches!(scan.step(&mut worker, &|| 0).unwrap(), Progress::Idle) {}
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    assert_eq!(d.needed.load(Acquire), 0);
    assert_eq!(d.spans(4), 1);
}

#[test]
fn review_footers_do_not_shorten_the_forecast() {
    let scan = directory();
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    assert_eq!(d.spans(4), 8);
    d.records.file();
    d.records.file();
    assert_eq!(d.spans(4), 8);
}

#[test]
fn review_advice_can_spare_a_required_test() {
    let plan = table(vec![ints(0..100, &[100], 0)]);
    let bind = |x| lt(col("a"), lit(x)).bind(plan.dtype()).unwrap();
    let query = Query {
        filter: Some(bind(50i64)),
        wanted: Wanted::Candidates(vec![Advice::new(bind(10)).unwrap()]),
        emit: crate::fields::Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        ordered: false,
    };
    let session = crate::session::new_scan_session();
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(Config::new(session), false)
        .unwrap();
    let mut driver = scan.driver().unwrap();
    while !matches!(scan.step(&mut driver, &|| 0).unwrap(), Progress::Idle) {}
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let book = &d.program.rates;
    for (i, cut, ns) in [(0, 50, 10000000), (1, 90, 100000)] {
        book[&Work(Goal::Test(ConditionId(i)))].sample(0, 100, cut, 100, 100, ns);
    }
    book[&Work(Goal::Host)].returned(100., 100);
    let mut state = (
        RowSet::from_range(0..100),
        vec![ConditionId(0), ConditionId(1)],
        vec![Seen::default(); 2],
        None,
    );
    assert_eq!(
        d.active[0]
            .load_full()
            .unwrap()
            .pick(d, 0, &mut state, None)
            .unwrap()
            .0,
        1
    );
}

#[test]
fn a_residual_does_not_price_a_full_strip() {
    let plan = table(vec![ints(0..100, &[100], 0), ints(0..100, &[100], 1)]);
    let filter = and(lt(col("a"), lit(50i64)), lt(col("b"), lit(50i64)));
    let query = Query {
        filter: Some(filter.bind(plan.dtype()).unwrap()),
        emit: crate::fields::Path::project(plan.dtype(), vec![]).unwrap(),
        rows: None,
        ordered: false,
        wanted: Wanted::All,
    };
    let session = crate::session::new_scan_session();
    let scan = Program::new(plan, query, session.clone())
        .unwrap()
        .drive(Config::new(session), false)
        .unwrap();
    let mut driver = scan.driver().unwrap();
    while !matches!(scan.step(&mut driver, &|| 0).unwrap(), Progress::Idle) {}
    let root = scan.root.load();
    let d = root.as_deref().unwrap().as_ref().unwrap();
    let file = d.active[0].load_full().unwrap();
    let [a, b] = [ConditionId(0), ConditionId(1)];
    let rate = |id| &d.program.rates[&Work(Goal::Test(id))];
    // Equal trial counts keep page rejection prices equal even when a
    // clock tick spans a whole test.
    rate(a).sample(0, 100, 50, 100, 100, 0);
    rate(b).sample(0, 100, 50, 100, 100, 100);
    // Both halve the input. On full strips b costs half as much as a.
    rate(a).sample(0, 100, 50, 100, 100, 200);
    rate(b).sample(0, 100, 50, 100, 100, 100);
    for _ in 0..10 {
        rate(a).sample(0, 50, 25, 100, 50, 25);
        rate(b).sample(0, 50, 25, 100, 50, 500);
    }
    let mut state = (
        RowSet::from_range(0..100),
        vec![a, b],
        vec![Seen::default(); 2],
        None,
    );
    assert_eq!(file.pick(d, 0, &mut state, None).unwrap().0, 1);
    state.0 = RowSet::from_range(0..50);
    assert_eq!(file.pick(d, 0, &mut state, None).unwrap().0, 0);
}
