use super::*;

// 16, 26, 32, 33, 43, 237 — abandonment is a failed arrival, even behind a blocked head.
#[test]
fn first_required_arrival_wins_before_another_issue() {
    let make = || {
        let mut w = scan(vec![Job::batch(1, 0..1).wants([need(1)]),
            Job::batch(2, 1..2).wants([need(2)]), Job::batch(3, 2..3).wants([need(3)])]);
        w.fail(span(1), 10).fail(span(2), 20);
        w.reads = 1;
        w.read(0, span(1));
        w.read(0, span(2));
        w
    };
    all(make, |w| {
        let first = w.trace.iter().find_map(|e| match e {
            Event::Arrive(i) if *i < 2 => Some(10 * (1 + *i as u32)),
            _ => None,
        }).unwrap();
        w.expect(&[], Err(Stop::Failed(first)));
    });
    for i in [1, 2] {
        let mut w = make();
        w.arrive(span(i));
        assert_eq!(w.step(1), Saw::Done(Err(Stop::Failed(10 * i))));
        w.cancel();
        w.run().expect(&[], Err(Stop::Failed(10 * i)));
        assert_eq!(w.issued.len(), 2);
    }
}

// 3, 34–36, 41, 44, 250 — parse failure propagates through K to both users while Z is out.
#[test]
fn cut_child_and_parent_owe_the_same_failure() {
    all(|| {
        let leaf = Job::make(4, 8).wants([need(4)]).then(Act::Fail(vec![], 34));
        let parent = Job::make(3, 7).wants([Want::must(value(8)), need(3)]);
        let user = Job::batch(2, 0..1).wants([Want::must(value(7)), need(2)]);
        let root = Job::explore(1, 0..2).then(Act::Lacks {
            rows: Some(1..2), wants: vec![Want::must(value(7)), news(1)],
            news: vec![user, parent.clone(), leaf.clone()],
        }).then(Act::Lacks { rows: None, wants: vec![Want::must(value(7))], news: vec![parent, leaf] });
        scan(vec![root])
    }, |w| {
        w.expect(&[], Err(Stop::Failed(34)));
        assert!(!w.seen.iter().any(|(tag, _)| *tag == 2));
    });
}

// 42, 43, 237 — an unrelated filter would reject everything, but the old Must still counts.
#[test]
fn rejection_cannot_overwrite_a_failure_while_out() {
    all(|| {
        let mut w = scan(vec![Job::batch(1, 0..1).wants([news(1), need(2)]).then(Act::Nothing)]);
        w.fail(span(2), 42);
        w.launch(2);
        w.arrive(span(1));
        w.ask(0, 1);
        w.arrive(span(2));
        assert_eq!(w.step(1), Saw::Done(Err(Stop::Failed(42))));
        w.work(0);
        w
    }, |w| w.expect(&[], Err(Stop::Failed(42))));
}

// 32, 43, 45, 257 — a cut prefix may pay the entire limit before an explorer's error.
#[test]
fn the_error_has_the_position_after_the_cut() {
    for limit in [0, 1, 2, 3] {
        all(|| {
            let prefix = Job::batch(2, 0..2).wants([need(1)]).then(Act::Rows(2));
            let root = Job::explore(1, 0..5).then(Act::Fail(vec![prefix], 45));
            World::new(Config { limit: Some(limit), ..Config::default() }, 8, 1, 2, vec![root])
        }, |w| {
            let end = if limit <= 2 { Ok(()) } else { Err(Stop::Failed(45)) };
            let rows = [(2, limit.min(2))];
            w.expect(if limit == 0 { &[] } else { &rows }, end);
            assert_eq!(w.issued.len(), usize::from(limit != 0));
        });
    }
}

// 32, 36, 43 — a later failed batch waits only under LIMIT, in positional order.
#[test]
fn an_earlier_batch_can_discharge_a_later_obligation() {
    for limit in [1, 2] {
        all(|| {
            let config = Config { limit: Some(limit), ..Config::default() };
            let mut w = World::new(config, 16, 2, 2, vec![
                Job::batch(1, 0..1).wants([need(1)]),
                Job::batch(2, 1..2).wants([need(2)]),
            ]);
            w.fail(span(2), 32);
            w
        }, |w| w.expect(&[(1, 1)], if limit == 1 { Ok(()) } else { Err(Stop::Failed(32)) }));
    }
}

// 37–40, 242, 258 — optional K asks for a middle input through More, then a later Must retries.
#[test]
fn retry_of_more_keeps_the_other_inputs() {
    // The header and the last child have their own shared identities. The retry
    // starts from the original recipe, even when its last child has yet to arrive.
    let make = || {
        let header = || Job::make(3, 8).wants([need(1)]).then(Act::Made(80));
        let last = || Job::make(4, 9).wants([need(3)]).then(Act::Made(90));
        let maker = || Job::make(2, 7).wants([Want::must(value(8))])
            .then(Act::Lacks {
                rows: None, news: vec![header(), last()],
                wants: vec![Want::must(value(8)), need(2), Want::must(value(9))],
            }).then(Act::Made(70));
        let retry = Act::Lacks {
            wants: vec![Want::must(value(7))], news: vec![maker(), header()], rows: None,
        };
        let batch = Job::batch(1, 0..1).wants([Want::news(value(7))])
            .then(Act::On { place: 0, failed: vec![retry], ok: vec![Act::Nothing], missing: vec![Act::Nothing] });
        let mut w = scan(vec![batch, maker(), header()]);
        w.read(0, span(1));
        w.arrive(span(1));
        w.ask(0, 3);
        assert_eq!(w.work(0), Saw::Packet(vec![2]));
        assert!(matches!(w.work(0), Saw::Reads(_)));
        w.launch(2);
        w
    };
    for early in [false, true] {
        all(|| {
            let mut w = make();
            if early {
                w.arrive(span(3));
            }
            w.fail(span(2), 40);
            w.arrive(span(2));
            w.bad.clear();
            w
        }, |w| {
            w.expect(&[(1, 1)], Ok(()));
            assert_eq!(w.issued.len(), 4);
            assert_eq!(w.issued[3], span(2));
            assert_eq!(w.seen.last(), Some(&(1, vec![Some(Ok(What::Made(70)))])));
        });
    }
}

// 4, 37, 39, 241, 243 — a private failed offer is consumed once and rebound on promotion.
#[test]
fn promotion_retries_only_the_failed_offer() {
    all(|| {
        let batch = Job::batch(1, 0..1).wants([news(1)])
            .then(more([need(1)])).then(Act::Rows(1));
        let mut w = scan(vec![batch]);
        w.read(0, span(1));
        w.fail(span(1), 241);
        w.arrive(span(1));
        w.bad.clear();
        w
    }, |w| {
        w.expect(&[(1, 1)], Ok(()));
        assert_eq!(w.issued, [span(1), span(1)]);
        assert_eq!(w.seen, [(1, vec![Some(Err(241))]), (1, vec![Some(Ok(What::Bytes(span(1))))])]);
    });
}

// 244 — duplicate asks preserve both positions and the stronger obligation, either order.
#[test]
fn a_later_offer_cannot_downgrade_a_requirement() {
    for reverse in [false, true] {
        for fail in [false, true] {
            all(|| {
                let mut wants = [Want::must(value(7)), Want::spec(value(7))];
                if reverse {
                    wants.reverse();
                }
                let mut w = scan(vec![Job::batch(1, 0..1).wants(wants),
                    Job::make(2, 7).wants([need(2)]).then(Act::Made(7))]);
                if fail {
                    w.fail(span(2), 244);
                }
                w
            }, |w| {
                if fail {
                    w.expect(&[], Err(Stop::Failed(244)));
                } else {
                    w.expect(&[(1, 1)], Ok(()));
                    assert_eq!(w.seen.last(), Some(&(1, vec![Some(Ok(What::Made(7))); 2])));
                }
            });
        }
    }
}

// 48 — a mixed failure is provisional. Only an isolated failure may end the scan.
#[test]
fn retry_without_the_bad_neighbour() {
    for fails_again in [false, true] {
        all(|| {
            let batch = Job::batch(1, 0..1)
                .wants([need(1), Want::spec(bytes(1, 8, 16))]);
            let mut w = scan(vec![batch]);
            w.read(0, Span::new(1, 0, 16));
            assert!(w.owner.joined(w.air[0].flight));
            w.fail(span(1), 48);
            w.apply(Event::Arrive(0));
            w.bad.clear();
            assert!(w.owner.ended().is_none());
            if fails_again {
                w.fail(span(1), 49);
            }
            w
        }, |w| {
            assert_eq!(w.issued, [Span::new(1, 0, 16), span(1)]);
            if fails_again {
                w.expect(&[], Err(Stop::Failed(49)));
            } else {
                w.expect(&[(1, 1)], Ok(()));
            }
        });
    }
}

// 37, 39, 243 — a late Must starts a fresh maker after an optional parse failed.
#[test]
fn a_failed_recipe_is_replaced_for_a_new_consumer() {
    all(|| {
        let old = Job::make(2, 7).then(Act::Fail(vec![], 37));
        let fresh = Job::make(3, 7).then(Act::Made(77));
        let user = Job::batch(1, 0..1).wants([Want::news(value(7))])
            .then(Act::Lacks { wants: vec![Want::must(value(7))], news: vec![fresh], rows: None });
        scan(vec![user, old])
    }, |w| {
        w.expect(&[(1, 1)], Ok(()));
        assert_eq!(w.seen, [
            (2, vec![]), (1, vec![Some(Err(37))]), (3, vec![]), (1, vec![Some(Ok(What::Made(77)))]),
        ]);
    });
}

// 244, 255 — same-key Must and News have independent effects.
#[test]
fn news_survives_a_stronger_ask_for_the_same_bytes() {
    for reverse in [false, true] {
        all(|| {
            let mut wants = [need(1), news(1), need(2)];
            if reverse {
                wants.swap(0, 1);
            }
            let mut w = scan(vec![Job::batch(1, 0..1).wants(wants).then(Act::Nothing)]);
            w.launch(2);
            w.arrive(span(1));
            w.ask(0, 1);
            w.work(0);
            let item = Some(Ok(What::Bytes(span(1))));
            assert_eq!(w.seen[0].1, [item, item, None]);
            w
        }, |w| w.expect(&[], Ok(())));
    }
}

// 32, 43 — a limit without ordering cannot defer a required failure by position.
#[test]
fn unordered_limit_fails_immediately() {
    all(|| {
        let config = Config { limit: Some(1), ordered: false, ..Config::default() };
        let mut w = World::new(config, 16, 2, 2, vec![
            Job::batch(1, 0..1).wants([need(1)]), Job::batch(2, 1..2).wants([need(2)]),
        ]);
        w.launch(2);
        w.fail(span(2), 32);
        w.arrive(span(2));
        assert!(w.owner.ended().is_some());
        w
    }, |w| w.expect(&[], Err(Stop::Failed(32))));
}

// 34, 37, 41, 44 — subscribe after the optional failure with another input still missing.
#[test]
fn a_failed_retry_cannot_park_behind_a_second_input() {
    all(|| {
        let recipe = || Job::make(2, 7).then(Act::Fail(vec![], 34));
        let user = Job::explore(1, 0..1).wants([Want::news(value(7))])
            .then(Act::Lacks {
                rows: None, wants: vec![Want::must(value(7)), need(2)], news: vec![recipe()],
            });
        let mut w = scan(vec![user, recipe()]);
        w.ask(0, 2);
        assert_eq!(w.work(0), Saw::Packet(vec![1]));
        assert_eq!(w.work(0), Saw::Reads(vec![span(2)]));
        w.ask(1, 2);
        w.work(1);
        assert_eq!(w.step(0), Saw::Done(Err(Stop::Failed(34))));
        w
    }, |w| w.expect(&[], Err(Stop::Failed(34))));
}

// 44, 46–47 — evidence may fail before or after required refinement. Advice itself is typed elsewhere.
#[test]
fn optional_evidence_cannot_fail_projection_or_hide_a_bad_footer() {
    for fatal in [false, true] {
        all(|| {
            let done = Act::Explored(vec![Job::batch(2, 0..1)]);
            let explorer = Job::explore(1, 0..1).wants([need(1), news(2)])
                .then(Act::On {
                    place: 0, ok: vec![done.clone()], failed: vec![Act::Fail(vec![], 99)],
                    missing: vec![more([need(1)]), done],
                });
            let mut w = scan(vec![explorer]);
            w.fail(span(2), 46);
            if fatal {
                w.fail(span(1), 44);
            }
            w.launch(2);
            w
        }, |w| {
            if fatal {
                w.expect(&[], Err(Stop::Failed(44)));
            } else {
                w.expect(&[(2, 1)], Ok(()));
            }
        });
    }
}

// A second observer of a failed value is still here when the first retries.
#[test]
fn retry_with_another_news_consumer_preserves_readiness() {
    let old = Job::make(3, 7).wants([need(1)]);
    let fresh = Job::make(4, 7).wants([need(1)]);
    let first = Job::batch(1, 0..1).wants([Want::news(value(7))])
        .then(Act::Lacks { wants: vec![Want::must(value(7))], news: vec![fresh], rows: None });
    let second = Job::batch(2, 1..2).wants([Want::news(value(7))]);
    let mut w = scan(vec![first, second, old]);
    w.read(0, span(1));
    w.fail(span(1), 37);
    w.arrive(span(1));
    w.bad.clear();
    w.ask(0, 1);
    assert_eq!(w.work(0), Saw::Reads(vec![span(1)]));
    w.run().expect(&[(1, 1), (2, 1)], Ok(()));
}
