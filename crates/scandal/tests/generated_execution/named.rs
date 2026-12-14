//! Named scenarios that pin critical orderings and contracts.
use super::*;

#[test]
fn deleted_row_and_duplicate_payloads_survive_handoff() {
    let mut c = worked();
    let row = |i, v: Option<i32>| Output {
        ordinal: Some(i),
        values: vec![v.map(Value::I32)],
    };
    let forward = vec![row(3, Some(99)), row(5, None), row(6, Some(99))];
    assert_eq!(oracle::eligible(&c), forward);
    let r = checked(&c);
    assert!(
        r.events
            .iter()
            .any(|e| matches!(e.action, Action::Retire(_)))
    );
    assert!(r.events.iter().any(|e| matches!(e.action, Action::Join(_))));
    assert!(r.interactions().parked_retirement, "{:?}", r.events);
    assert!(r.interactions().overtaken, "{:?}", r.events);
    let mut missing = r.clone();
    missing.events.pop();
    assert_eq!(
        missing.strict().expect_err("truncated").kind,
        Kind::Divergence
    );
    let mut extra = r.clone();
    extra.events.push(extra.events[0].clone());
    assert_eq!(
        extra.strict().expect_err("trailing action").kind,
        Kind::Divergence
    );
    extra.case.version += 1;
    assert_eq!(extra.strict().expect_err("version").kind, Kind::InvalidCase);
    let mut invalid = r;
    invalid.events[0].action = Action::Complete(300);
    assert_eq!(
        invalid.strict().expect_err("completion before issue").kind,
        Kind::Divergence
    );
    c.direction = Direction::Reverse;
    c.limit = Some(2);
    oracle::check(
        &c,
        &[forward[2].clone(), forward[1].clone()],
        oracle::Stop::Finished,
    )
    .expect("reverse prefix");
    checked(&c);
    c.limit = None;
    c.ordinal = false;
    c.direction = Direction::Unordered;
    let actual = oracle::eligible(&c);
    assert_eq!(
        actual
            .iter()
            .filter(|r| r.values[0] == Some(Value::I32(99)))
            .count(),
        2
    );
    checked(&c);
    c.limit = Some(2);
    let [value, null, _] = &actual[..] else {
        panic!("worked multiset")
    };
    for allowed in [[null, value], [value, value]] {
        oracle::check(&c, &allowed.map(Output::clone), oracle::Stop::Finished)
            .expect("permitted unordered subset");
    }
    for invalid in [
        &[null.clone(), null.clone()][..],
        std::slice::from_ref(value),
    ] {
        assert_eq!(
            oracle::check(&c, invalid, oracle::Stop::Finished)
                .expect_err("invalid multiset")
                .kind,
            Kind::Answer
        );
    }
    checked(&c);
}

fn ints(values: impl IntoIterator<Item = i32>) -> Column {
    Column {
        ty: Type::I32,
        values: values.into_iter().map(|v| Some(Value::I32(v))).collect(),
    }
}

fn less(x: i32) -> Predicate {
    Predicate::Cmp(0, Op::Lt, Value::I32(x))
}

pub(crate) fn witness() -> Case {
    let mut c = worked();
    c.plan = Node::leaf(8);
    c.workers = 1;
    c.reads = 1;
    c.schedule = Schedule::default();
    c.columns = vec![ints([1; 8]), ints([0; 8])];
    c
}

#[test]
fn controls_detect_and_reduce_a_single_divergence() {
    for (control, kind) in [
        (Control::WrongPayload, Kind::Answer),
        (Control::SuppressWake, Kind::Stalled),
        (Control::ExtraByte, Kind::Conservation),
        (Control::StaleGeneration, Kind::StaleGeneration),
        (Control::HoldCredit, Kind::Conservation),
    ] {
        let mut c = witness();
        c.control = control;
        if control == Control::StaleGeneration {
            c.schedule.tighten = Some(1);
            c.limit = Some(1);
        }
        let trace = replay::run(&c);
        assert!(trace.failed_as(kind), "{control:?}: {trace:?}");
        let smaller = trace.reduce();
        assert_eq!(smaller.case.rows(), 1);
        assert!(
            smaller
                .strict()
                .expect("negative control replay")
                .failed_as(kind)
        );
        if env::var_os("SCANDAL_SAVE_CONTROLS").is_some() {
            save(&trace, &format!("{control:?}"));
            save(&smaller, &format!("{control:?}-minimal"));
        }
    }
}

#[test]
fn registration_after_completion_and_cancellation_before_ack() {
    let mut c = witness();
    c.schedule.late_registration = true;
    let r = checked(&c);
    assert!(
        r.events
            .iter()
            .any(|e| e.observed == Some(Observed::AlreadyAwake))
    );
    c.schedule.late_registration = false;
    c.schedule.handoff = true;
    let only = checked(&c).interactions();
    assert!(only.parked_retirement && only.replaced);
    c.contract = Contract::CancelAfterIssue;
    let r = checked(&c);
    assert!(r.events.iter().any(|e| e.observed == Some(Observed::Late)));
    assert!(r.interactions().cancellation_wake && r.interactions().delivery_after_cancel);
    r.strict().expect("replay cancellation");
}

#[test]
fn skewed_masks_and_resident_proofs_have_witnesses() {
    let mut c = witness();
    c.columns = vec![ints(0..1000), ints((0..1000).map(|i| i % 3))];
    let zoned = Node::Zoned {
        zones: vec![31, 32, 63, 64, 65, 999],
        child: Box::new(Node::leaf(1000)),
    };
    for n in [0, 1, 500, 999, 1000] {
        c.predicate = less(n);
        assert_eq!(oracle::eligible(&c).len(), n as usize);
        c.plan = Node::leaf(1000);
        let plain = checked(&c);
        c.plan = zoned.clone();
        let zoned = checked(&c);
        if n == 0 {
            let reads = |r: &Record| {
                r.events
                    .iter()
                    .filter(|e| matches!(e.action, Action::Issue(_)))
                    .count()
            };
            assert!(reads(&plain) > 0);
            assert_eq!(reads(&zoned), 0);
        }
    }
}

#[test]
fn materialization_and_coalescing_change_physical_reads() {
    let mut c = witness();
    c.predicate = less(0);
    c.reads = 4;
    let dictionary = |on| Node::Columns {
        rows: 8,
        cuts: vec![],
        dict: vec![false, on, on],
    };
    let extents = |case: &Case| {
        let mut spans: Vec<_> = checked(case)
            .events
            .into_iter()
            .filter_map(|e| match e.observed {
                Some(Observed::Read { offset, bytes }) => Some(offset..offset + bytes),
                _ => None,
            })
            .collect();
        spans.sort_by_key(|span| span.start);
        spans
    };
    // Each cell is a validity byte and four bytes: ordinals, then c0, then c1.
    c.materialization = Materialization::Late;
    assert_eq!(extents(&c), vec![40..80]);
    c.plan = dictionary(true);
    // With no matching dictionary entry, the values alone reject the page.
    assert_eq!(extents(&c), vec![80..85]);
    let mut mixed = c.clone();
    mixed.columns[0].values[3] = Some(Value::I32(-1));
    let reads = extents(&mixed);
    assert!(
        reads.contains(&(40..80)) && reads.contains(&(80..90)),
        "{reads:?}"
    );
    c.plan = dictionary(false);
    c.materialization = Materialization::Eager;
    assert_eq!(extents(&c), vec![0..40, 40..80, 80..120]);
    c.merge = 65536;
    assert_eq!(extents(&c), vec![0..120]);
}

#[test]
fn the_only_worker_can_leave_across_a_storage_callback() {
    let mut c = witness();
    c.schedule.handoff = true;
    // Inline planning may yield before the first storage wait.
    let setup: Vec<_> = checked(&c)
        .events
        .into_iter()
        .take_while(|e| e.observed == Some(Observed::Yield))
        .map(|e| e.action)
        .collect();
    for gap in [
        &[Action::Join(1), Action::Complete(0)][..],
        &[Action::Complete(0), Action::Join(1)],
        &[
            Action::Join(1),
            Action::Poll(1),
            Action::Register(1, 1),
            Action::Complete(0),
        ],
    ] {
        let mut script = setup.clone();
        script.extend([
            Action::Poll(0),
            Action::Register(0, 0),
            Action::Issue(0),
            Action::Retire(0),
        ]);
        let gap_start = script.len();
        script.extend_from_slice(gap);
        let record = replay::after(&c, &script);
        assert_eq!(record.failure, None, "{:?}", record.events);
        assert!(record.interactions().parked_retirement);
        assert_eq!(
            record.interactions().completed_after_handoff,
            gap[0] == Action::Join(1)
        );
        if gap.len() == 4 {
            assert_eq!(
                record.events[gap_start + 2].observed,
                Some(Observed::Parked)
            );
        }
        record.strict().expect("handoff replay");
    }
}

#[test]
fn ordered_output_survives_independent_compute_and_return_order() {
    let mut c = witness();
    c.plan = Node::Partitions(vec![Node::leaf(4), Node::leaf(4)]);
    c.materialization = Materialization::Eager;
    c.merge = 65536;
    c.schedule.offload = true;
    c.schedule.newest_first = true;
    // Finish both partitions' dependency jobs before draining storage.
    // The first two row-bearing jobs can then execute in either order.
    let planning_jobs = checked(&c)
        .events
        .iter()
        .filter(|e| matches!(e.observed, Some(Observed::Compute { row: None, .. })))
        .count();
    let mut script = Vec::new();
    for ticket in 0..planning_jobs {
        script.extend([
            Action::Poll(0),
            Action::Execute(ticket),
            Action::Return(ticket),
        ]);
    }
    // The final planning reply still needs a poll to register its reads.
    script.push(Action::Poll(0));
    let r = replay::after(&c, &script);
    assert_eq!(r.failure, None, "{:?}", r.events);
    let seen = r.interactions();
    assert!(
        seen.reversed_execution && seen.reversed_return && seen.parked_return,
        "{:?}",
        r.events
    );
    r.strict().expect("replay reversed offload");

    // Hold the first result through the second execution. Return the
    // suffix first, regardless of the order the deque issued the morsels.
    let mut issued = Vec::new();
    for event in &r.events[script.len()..] {
        if matches!(event.action, Action::Execute(_)) {
            break;
        }
        script.push(event.action);
        if let Some(Observed::Compute {
            ticket,
            row: Some(row),
        }) = event.observed
        {
            issued.push((row, ticket));
        }
    }
    issued.sort_unstable();
    let [(0, prefix), (4, suffix)] = issued[..] else {
        panic!("expected both partitions before execution: {:?}", r.events);
    };
    script.extend([
        Action::Execute(prefix),
        Action::Execute(suffix),
        Action::Return(suffix),
        Action::Return(prefix),
    ]);
    let held = replay::after(&c, &script);
    assert_eq!(held.failure, None, "{:?}", held.events);
    assert_eq!(held.events[script.len() - 2].observed, Some(Observed::Ok));
    assert!(held.interactions().held_result);
    held.strict().expect("deferred return replay");

    script.pop();
    script.push(Action::Return(suffix));
    assert!(replay::after(&c, &script).failed_as(Kind::Divergence));
    c.limit = Some(5);
    checked(&c).strict().expect("ordered LIMIT prefix");
}

#[test]
fn failed_reads_and_refused_memory_end_in_an_error() {
    let mut c = witness();
    c.reuse = true;
    for (faults, budget) in [(Some(2), Budget::Unlimited), (None, Budget::Bytes(1))] {
        (c.faults, c.budget) = (faults, budget);
        let r = checked(&c);
        // Each pass reports its own error, and the second starts afresh.
        let errors = r
            .events
            .iter()
            .filter(|e| e.observed == Some(Observed::Error));
        assert_eq!(errors.count(), 2, "{:?}", r.events);
        r.strict().expect("replay a failed pass and its reuse");
    }
}
