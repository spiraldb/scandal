use super::*;

fn offer(i: u32) -> Want {
    Want::spec(Key::Bytes(span(i)))
}

// 2, 8, 53, 55–58, 61, 238, 246, 249, 261 — a held neighbour must not join a live read.
#[test]
fn a_ready_or_out_owner_cannot_issue_even_as_a_neighbour() {
    for take in [false, true] {
        let make = || {
            let head = Job::batch(1, 0..1).wants([need(1), Want::spec(bytes(2, 8, 16))])
                .then(Act::Nothing);
            let tail = Job::batch(2, 1..2).wants([need(2)]);
            let mut w = scan(vec![head, tail]);
            w.reads = 1;
            w.read(0, span(1));
            w.arrive(span(1));
            if take {
                w.reads = 0;
                w.ask(0, 1);
                w.reads = 1;
            }
            w.read(1, span(2));
            w
        };
        all(make, |w| w.expect(&[(2, 1)], Ok(())));
    }
}

// 49–50, 54, 62–63, 66, 245 — More promotes only the surviving prefix of a likely trailer.
#[test]
fn promoted_prefix_passes_a_queued_offer() {
    let make = || {
        let header = Job::batch(1, 0..1)
            .wants([need(1), offer(2), Want::spec(bytes(3, 0, 16))])
            .then(more([offer(2), need(3)]));
        let mut w = scan(vec![header]);
        w.reads = 1;
        w.read(0, span(1));
        w.arrive(span(1));
        w.ask(0, 1);
        assert_eq!(w.work(0), Saw::Reads(vec![span(3)]));
        w
    };
    all(make, |w| {
        w.expect(&[(1, 1)], Ok(()));
        assert!(w.issued.iter().all(|s| s.end == 8));
    });
}

// 54, 62–63, 66 — containment on refile also reuses a flying or already landed trailer.
#[test]
fn narrowing_a_launched_read_keeps_the_original_backing() {
    let extent = Span::new(2, 0, 16);
    all(|| {
        let mut w = scan(vec![Job::batch(1, 0..1)
            .wants([need(1), Want::spec(Key::Bytes(extent))]).then(more([need(2)]))]);
        w.launch(2);
        w
    }, |w| {
        w.expect(&[(1, 1)], Ok(()));
        assert_eq!(w.seen.last(), Some(&(1, vec![Some(Ok(What::Bytes(extent)))])));
    });
}

// 55–57, 59–61, 238, 252 — a flying input and a retained declaration cannot authorize a sibling.
#[test]
fn withdrawn_dictionary_has_no_live_path_to_its_children() {
    all(|| {
        let explorer = Job::explore(1, 0..1).wants([news(1), Want::spec(value(7))])
            .then(Act::Explored(vec![]));
        let maker = Job::make(2, 7).wants([need(2), need(3)]);
        let mut w = scan(vec![explorer, maker]);
        w.reads = 1;
        w.read(0, span(1));
        assert!(matches!(w.step(0), Saw::Reads(_)));
        w.arrive(span(1));
        w
    }, |w| {
        w.expect(&[], Ok(()));
        assert_eq!(w.issued.len(), 2);
    });
}

// 49, 64–65, 67–68, 253 — retire the last consumer, then reacquire while K flies or is here.
#[test]
fn a_second_consumer_finds_the_same_attempt() {
    for landed in [false, true] {
        let make = || {
            let maker = || Job::make(3, 7).wants([need(2)]).then(Act::Made(77));
            let a = Job::batch(1, 0..1).wants([need(1), Want::spec(value(7))]).then(Act::Nothing);
            let b = Job::batch(2, 1..2).then(Act::Lacks {
                wants: vec![Want::must(value(7))], rows: None, news: vec![maker()],
            });
            let mut w = scan(vec![a, b, maker()]);
            w.launch(2);
            w.arrive(span(1));
            w.ask(0, 1);
            if landed {
                w.arrive(span(2));
            }
            w.work(0);
            w
        };
        all(make, |w| {
            w.expect(&[(2, 1)], Ok(()));
            assert_eq!(w.issued.len(), 2);
            assert_eq!(w.seen.last(), Some(&(2, vec![Some(Ok(What::Made(77)))])));
        });
    }
}

// 69–70, 245 — news actually blocking the head outranks a later Must; removing it demotes K.
#[test]
fn urgency_comes_from_current_consumers() {
    for retire in [false, true] {
        all(|| {
            let k = Job::make(4, 7).wants([need(4)]);
            let a = Job::batch(1, 0..1).wants([Want::news(value(7)), Want::news(value(8))]);
            let b = Job::batch(2, 1..2).wants([need(2), Want::spec(value(7))]);
            let a = if retire { a.then(Act::Nothing) } else { a };
            let mut w = scan(vec![a, b, k, Job::make(5, 8)]);
            if retire {
                // Resident evidence retires the head before any read can leave.
                w.reads = 0;
                w.ask(0, 5);
                assert_eq!(w.work(0), Saw::Packet(vec![1]));
                w.reads = 1;
                assert_eq!(w.work(0), Saw::Reads(vec![span(2)]));
            } else {
                w.reads = 1;
                w.read(1, span(4));
            }
            w
        }, |w| {
            let rows = [(1, 1), (2, 1)];
            w.expect(&rows[usize::from(retire)..], Ok(()));
        });
    }
}

// 51–53, 262 — once rechecked, the same caller can issue immediately before the next update.
#[test]
fn tightening_cannot_starve_a_survivor() {
    for turns in [1, 3] {
        let mut job = Job::batch(1, 0..1).wants([need(1)]).rechecks();
        for i in 1..=turns {
            job = job.then(more([need(i)]));
            if i < turns {
                job = job.then(more([need(i + 1)]));
            }
        }
        let mut w = scan(vec![job]);
        for i in 1..=turns {
            w.tighten();
            w.ask(0, 1);
            assert_eq!(w.step(1), Saw::Idle);
            assert_eq!(w.work(0), Saw::Reads(vec![span(i)]));
            w.arrive(span(i));
            if i < turns {
                w.ask(0, 1);
                w.bank.set_memory(0, &mut vec![]);
                assert!(matches!(w.work(0), Saw::NeedMemory(_)));
                w.raise_memory(1024);
            }
        }
        w.run().expect(&[(1, 1)], Ok(()));
        assert_eq!(w.at_issue, (1..=u64::from(turns)).collect::<Vec<_>>());
    }
}

// 49, 50, 245 — promotion happens before the maker publishes its input list.
#[test]
fn a_late_make_report_inherits_the_new_urgency() {
    all(|| {
        let maker = || Job::make(3, 7).then(more([need(3)]));
        let batch = Job::batch(1, 0..1).wants([need(1), Want::spec(value(7)), offer(2)])
            .then(Act::Lacks {
                wants: vec![Want::must(value(7)), offer(2)], news: vec![maker()], rows: None,
            });
        let mut w = scan(vec![batch, maker()]);
        w.reads = 1;
        w.read(0, span(1));
        w.reads = 0;
        w.ask(1, 3);
        w.arrive(span(1));
        w.ask(0, 1);
        w.work(0);
        w.reads = 1;
        assert_eq!(w.work(1), Saw::Reads(vec![span(3)]));
        w
    }, |w| w.expect(&[(1, 1)], Ok(())));
}

// 51–53, 59, 261 — even an indirectly named run must have a current path from a row job.
#[test]
fn stale_advice_blocks_the_makers_runs_too() {
    all(|| {
        let leaf = Job::make(2, 7).wants([need(2)]);
        let row = Job::batch(1, 0..1).wants([Want::must(value(7))]).rechecks().then(Act::Nothing);
        let mut w = scan(vec![row, leaf]);
        w.tighten();
        w
    }, |w| {
        w.expect(&[], Ok(()));
        assert!(w.issued.is_empty());
    });
}

// 54, 58, 71 — a large stale prefix cannot hide or enlarge the surviving suffix.
#[test]
fn a_replaced_group_issues_only_its_last_member() {
    for n in [2, 128] {
        let offers = (0..n).map(|i| Want::spec(bytes(2, i, i + 1)));
        let last = Span::new(2, n - 1, n);
        let batch = Job::batch(1, 0..1).wants([need(1)].into_iter().chain(offers))
            .then(more([Want::must(Key::Bytes(last))]));
        let mut w = scan(vec![batch]);
        w.reads = 1;
        w.read(0, span(1));
        w.arrive(span(1));
        w.ask(0, 1);
        assert_eq!(w.work(0), Saw::Reads(vec![last]));
        w.run().expect(&[(1, 1)], Ok(()));
    }
}

// A maker may still be discovering inputs when its last user withdraws.
#[test]
fn a_maker_returning_for_more_after_withdrawal_is_unused() {
    let user = Job::batch(1, 1..2).wants([Want::spec(value(7))]).then(more([need(1)]));
    let maker = Job::make(2, 7).then(more([need(2)]));
    let mut w = scan(vec![user, maker]);
    w.ask(0, 2);
    w.ask(1, 1);
    assert_eq!(w.work(1), Saw::Reads(vec![span(1)]));
    assert_eq!(w.work(0), Saw::Idle);
    w.run().expect(&[(1, 1)], Ok(()));
    assert_eq!(w.issued, [span(1)]);
}

#[test]
fn ready_makers_precede_even_the_batch_at_zero() {
    let batch = Job::batch(1, 0..1).wants([Want::spec(value(7))]);
    let mut w = scan(vec![batch, Job::make(2, 7)]);
    w.ask(0, 2);
    w.run().expect(&[(1, 1)], Ok(()));
}

#[test]
fn a_makers_own_stale_wants_need_judgment() {
    let user = Job::batch(1, 0..1).wants([Want::must(value(7))]);
    let maker = Job::make(2, 7).rechecks().wants([need(2)]).then(Act::Made(7));
    let mut w = scan(vec![user, maker]);
    w.tighten();
    w.ask(0, 2);
    w.run().expect(&[(1, 1)], Ok(()));
    assert!(w.issued.is_empty());
}

// The head wants the later bytes. The earlier neighbour is exactly one gap away.
#[test]
fn a_join_reaches_backwards_to_the_gap_boundary() {
    let head = Job::batch(1, 0..1).wants([Want::must(bytes(1, 12, 20))]);
    let tail = Job::batch(2, 1..2).wants([need(1)]);
    let config = Config { gap: 4, ..Config::default() };
    let mut w = World::new(config, 20, 1, 1, vec![head, tail]);
    w.read(0, Span::new(1, 0, 20));
    w.run().expect(&[(1, 1), (2, 1)], Ok(()));
}
