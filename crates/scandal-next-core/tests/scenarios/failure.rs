use super::*;

#[test]
fn first_required_arrival_wins_before_another_issue() {
    orders(2, |order| {
        let mut w = World::limited(Plan::pair(batch(1, 1), Plan::pair(batch(2, 2), batch(3, 3))), budget(16, 2), None);
        w.drain();
        assert_eq!(w.disk.issued, [span(1), span(2)]);
        for &id in order { w.land(id, Some(id * 10)); }
        w.drain();
        w.scan.cancel(99);
        w.finish();
        assert_eq!(w.error, Some(order[0] * 10));
        assert_eq!(w.disk.issued.len(), 2);
    });
}

#[test]
fn cut_child_and_parent_owe_the_same_failure() {
    for fail in [false, true] {
        let leaf = Cell::new([Bytes(span(4))], |_| Err(34));
        let parent = Cell::new([Required(leaf), Bytes(span(3))], |_| panic!("failed input"));
        let child = || Cell::new([Required(parent.clone()), Bytes(span(2))], |_| panic!("failed parent"));
        let mut w = World::new(Plan::pair(Plan::batch(1, child()), Plan::batch(2, child())).holding(parent));
        w.drain();
        w.land(4, fail.then_some(41));
        w.drain();
        assert!(w.done);
        assert_eq!(w.error, Some(if fail { 41 } else { 34 }));
        w.finish();
    }
}

#[test]
fn rejection_cannot_overwrite_a_failure_while_out() {
    let root = Cell::new([Optional(read(1)), Required(read(2))], |_| panic!("required failure ignored"));
    let mut w = World::new(Plan::batch(1, empty(root)));
    w.drain();
    w.land(1, None);
    w.land(2, Some(42));
    w.finish();
    assert_eq!(w.error, Some(42));
}

#[test]
fn the_error_has_the_position_after_the_cut() {
    for limit in 0..=3 {
        let plan = Plan::pair(batch(2, 1), Plan::batch(5, Cell::new([], |_| Err(45))));
        let mut w = World::limited(plan, budget(8, 1), Some(limit));
        w.finish();
        assert_eq!(w.error, (limit > 2).then_some(45));
        assert_eq!(w.disk.issued.len(), usize::from(limit > 0));
        assert_eq!(w.rows, (limit > 0).then_some((0, limit.min(2))).into_iter().collect::<Vec<_>>());
    }
}

#[test]
fn an_earlier_batch_can_discharge_a_later_obligation() {
    for limit in [1, 2] {
        orders(2, |order| {
            let mut w = World::limited(Plan::pair(batch(1, 1), batch(2, 2)), budget(16, 2), Some(limit));
            w.drain();
            for &i in order { w.land(i, (i == 2).then_some(32)); w.drain(); }
            w.finish();
            assert_eq!(w.rows, [(0,1)]);
            assert_eq!(w.error, (limit == 2).then_some(32));
        });
    }
}

#[test]
fn promotion_retries_only_the_failed_offer() {
    for early in [false, true] {
        let cell = Cell::new([Optional(read(1)), Bytes(span(3))], |args| {
            assert!(args.values[0].is_none());
            if args.bytes.len() == 1 { return Ok(Step::More(vec![span(1)])); }
            assert_eq!(args.bytes[0], args.bytes[1]);
            ready(70)
        });
        let mut w = World::new(Plan::batch(1, cell));
        w.drain();
        if early { w.land(3, None); }
        w.land(1, Some(241));
        w.finish();
        assert_eq!(w.disk.issued, [span(1), span(3), span(1)]);
        assert_eq!(w.values, [70]);
    }
}

#[test]
fn a_later_offer_cannot_downgrade_a_requirement() {
    for reverse in [true, false] {
        for error in [Some(244), None] {
            let cell = read(2);
            let mut deps = [Required(cell.clone()), Optional(cell)];
            if reverse { deps.reverse(); }
            let mut w = World::new(Plan::batch(1, Cell::new(deps, |args| {
                assert!(std::ptr::eq(args.values[0].unwrap(), args.values[1].unwrap()));
                ready(2)
            })));
            w.drain();
            w.land(2, error);
            w.finish();
            assert_eq!(w.error, error);
            assert_eq!(w.disk.issued.len(), 1);
        }
    }
}

#[test]
fn unordered_limit_fails_immediately() {
    let mut w = World::new(batch(1, 1));
    w.scan = Arc::new(Scan::configured(Plan::pair(batch(1, 1), batch(2, 2)), w.bank.clone(), Some(1), false,
        Config { workers: 2, ..Config::default() }));
    w.drain();
    w.land(2, Some(32));
    w.drain();
    assert_eq!(w.error, Some(32));
    assert!(w.done);
    w.finish();
}

#[test]
fn optional_evidence_cannot_fail_projection_or_hide_a_bad_footer() {
    for fatal in [false, true] {
        orders(2, |order| {
            let root = Cell::new([Bytes(span(1)), Optional(read(2))], |args| {
                assert!(args.values[0].is_none());
                ready(1)
            });
            let mut w = World::new(Plan::batch(1, root));
            w.drain();
            for &i in order {
                w.land(i, if i == 2 { Some(46) } else { fatal.then_some(44) });
                w.drain();
            }
            w.finish();
            assert_eq!(w.error, fatal.then_some(44));
            assert_eq!(w.values.len(), usize::from(!fatal));
        });
    }
}

// A second declaration in the shared scope is first demanded after its input failed.
#[test]
fn a_failed_retry_cannot_park_behind_a_second_input() {
    let bad = Cell::new([], |_| Err(34));
    let parent = Cell::new([Required(bad.clone()), Bytes(span(2))], |_| panic!());
    let look = Cell::new([Optional(bad.clone())], |args| {
        assert!(args.values[0].is_none());
        ready(1)
    });
    let head = Plan::batch(1,look);
    let tail = Plan::batch(2,parent.clone()).after(read(1));
    let mut w = World::new(Plan::pair(head,tail).holding(bad).holding(parent));
    w.drain();
    assert_eq!(w.values,[1]);
    w.land(1,None);
    w.drain();
    assert!(w.done);
    assert_eq!(w.error,Some(34));
    assert_eq!(w.disk.issued,[span(1)]);
}

#[test]
fn a_failed_root_does_not_wait_for_unrelated_credit() {
    let root = Cell::new([Required(Cell::new([], |_| Err(41))), Required(value(4,8))], |_| panic!());
    let mut w = World::limited(Plan::batch(1,root),budget(0,1),None);
    w.drain();
    assert!(w.done);
    assert_eq!(w.error,Some(41));
}

// A bad arrival can be a prerequisite even when CPU already covers a wave.
// With two workers, one ready decode beats a landing by half a wave.
#[test]
fn first_required_failure_precedes_a_ready_decode_error() {
    let decode = Cell::new([], |_| Err(2));
    let mut w = World::new(Plan::pair(batch(1, 1), Plan::batch(2, decode)));
    assert!(w.turn(0, false)); // split
    assert!(w.turn(0, false)); // first region requests bytes
    assert!(w.turn(1, false)); // issue while the explorer keeps its role
    assert!(w.turn(0, false)); // second region has a runnable decode
    assert_eq!(w.disk.issued, [span(1)]);
    assert!(w.error.is_none());
    w.land(1,Some(1));
    w.finish();
    assert_eq!(w.error, Some(1));
}
