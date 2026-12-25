use super::*;

// 1, 5, 239, 254, 255 — parent and child are both named; only the child's bytes can land.
#[test]
fn a_dependency_diamond_is_not_a_cycle() {
    all(|| {
        let child = Job::make(3, 3).wants([need(1)]).then(Act::Made(33));
        let batch = Job::batch(1, 0..1).wants([Want::must(value(2)), Want::must(value(3))])
            .then(Act::Lacks { wants: vec![Want::must(value(3))], news: vec![child.clone()], rows: None });
        let parent = Job::make(2, 2).wants([Want::must(value(3))]).then(Act::Made(22));
        scan(vec![batch, parent, child])
    }, |w| {
        w.expect(&[(1, 1)], Ok(()));
        assert_eq!(w.issued, [span(1)]);
        let child = Some(Ok(What::Made(33)));
        assert_eq!(w.seen, [
            (3, vec![Some(Ok(What::Bytes(span(1))))]), (2, vec![child]),
            (1, vec![Some(Ok(What::Made(22))), child]), (1, vec![child]),
        ]);
    });
}

// 1, 2, 239, 254 — no caller can bring news to a real cycle.
#[test]
fn a_closed_dependency_cycle_is_stuck() {
    all(|| scan(vec![
        Job::batch(1, 0..1).wants([Want::must(value(1))]),
        Job::make(2, 1).wants([Want::must(value(2))]),
        Job::make(3, 2).wants([Want::must(value(1))]),
    ]), |w| w.expect(&[], Err(Stop::Fault(Fault::Stuck))));
}

// 5, 9, 11, 240 — all three arrivals satisfy one wait, in any order.
#[test]
fn only_the_last_private_input_readies_the_job() {
    all(|| scan(vec![Job::batch(1, 0..1).wants([need(1), need(2), need(3)])]), |w| {
        w.expect(&[(1, 1)], Ok(()));
        let have = (1..=3).map(|i| Some(Ok(What::Bytes(span(i))))).collect();
        assert_eq!(w.seen, [(1, have)]);
    });
}

// 6–7, 9, 11–13, 248 — a full take still leaves another read; one woken peer never polls.
#[test]
fn publication_reaches_all_readers_even_if_one_disappears() {
    let make = || {
        let job = Job::batch(1, 0..1).then(more([need(1), need(2)]));
        let mut w = World::new(Config::default(), 16, 2, 3, vec![job]);
        w.reads = 1;
        w.ask(0, 1);
        assert_eq!(w.step(1), Saw::Idle);
        assert_eq!(w.step(2), Saw::Idle);
        assert!(matches!(w.work(0), Saw::Reads(_)));
        assert!(matches!(w.workers[1].0, Doing::Free));
        assert!(matches!(w.workers[2].0, Doing::Free));
        w
    };
    for active in [1, 2] {
        let mut w = make();
        assert!(matches!(w.step(active), Saw::Reads(_)));
        assert_eq!(w.step(active), Saw::Idle);
        w.apply(Event::Arrive(1));
        w.apply(Event::Arrive(0));
        w.ask(active, 1);
        assert!(matches!(w.work(active), Saw::Output(_)));
        w.run().expect(&[(1, 1)], Ok(()));
    }
}

// 18–24, 26–31 — simulate shell close during an outing, with a sleeper and a live flight.
#[test]
fn close_drains_work_and_discards_late_publication() {
    let make = || {
        let explorer = Job::explore(1, 0..2).then(Act::Explored(vec![
            Job::batch(3, 0..1).wants([need(3)]),
        ]));
        let batch = Job::batch(2, 2..3).wants([need(1), need(2)]);
        let mut w = World::new(Config::default(), 16, 1, 3, vec![explorer, batch]);
        w.reads = 1;
        assert!(matches!(w.step(0), Saw::Reads(_)));
        w.ask(0, 1);
        assert_eq!(w.step(1), Saw::Idle);
        w.fail(span(1), 24).fail(span(2), 24);
        w.cancel();
        assert_eq!(w.step(1), Saw::Done(Err(Stop::Cancelled)));
        w
    };
    all(make, |w| {
        w.expect(&[], Err(Stop::Cancelled));
        assert_eq!(w.issued.len(), 1);
        assert!(w.seen.iter().all(|(tag, _)| *tag == 1));
        let mut bank = w.bank.clone();
        let mut account = bank.account(w.scan);
        assert!(!account.end(&mut vec![]));
        assert!(!account.draw(1, true, Who(0)));
        assert!(account.fly(1, 0, true, Who(0)).is_err());
        assert_eq!(account.deliver(0, Who(0)), None);
    });
}

// 14, 26–28 — a competing cancellation before delivery, after it or after EOF.
#[test]
fn cancel_and_completion_have_one_terminal_result() {
    all(|| {
        let mut w = scan(vec![Job::batch(1, 0..1).wants([need(1)])]);
        w.cancels = 1;
        w
    }, |w| {
        if w.trace.contains(&Event::Cancel) {
            assert_eq!(w.ended(), Err(Stop::Cancelled));
            assert!(w.rows().is_empty() || w.rows() == [(1, 1)]);
        } else {
            w.expect(&[(1, 1)], Ok(()));
        }
    });
}

// 247, 256, 257, 260 — a discarded flight lands after replacement at the same position.
#[test]
fn an_old_failure_cannot_wake_a_new_wait() {
    let make = || {
        let child = Job::batch(2, 0..1).wants([need(3)]);
        let explorer = Job::explore(1, 0..1).wants([news(1), news(2)])
            .then(Act::Explored(vec![child]));
        let mut w = scan(vec![explorer]);
        w.launch(2);
        w.arrive(span(1));
        w.ask(0, 1);
        assert_eq!(w.work(0), Saw::Reads(vec![span(3)]));
        w.fail(span(2), 256);
        w
    };
    all(make, |w| {
        w.expect(&[(2, 1)], Ok(()));
        assert_eq!(w.seen.last(), Some(&(2, vec![Some(Ok(What::Bytes(span(3))))])));
    });
}

// 255, 256 — delayed news from an earlier pass must not satisfy the next wait on the same id.
#[test]
fn refile_replaces_the_entire_wait() {
    all(|| {
        let mut w = scan(vec![Job::batch(1, 0..1).wants([news(1), news(2)])
            .then(more([need(3)]))]);
        w.launch(2);
        w.arrive(span(1));
        w
    }, |w| {
        w.expect(&[(1, 1)], Ok(()));
        assert_eq!(w.seen.len(), 2);
        assert_eq!(w.seen[1].1, [Some(Ok(What::Bytes(span(3))))]);
    });
}

// 5–7, 10–12, 248 — all schedules of two competing readers after a full take.
#[test]
fn two_readers_follow_the_split_remainder() {
    all(|| {
        let head = Job::batch(2, 0..1).wants([need(2)]);
        let tail = Job::batch(3, 1..2).wants([need(3)]);
        let root = Job::explore(1, 0..2).then(Act::Lacks {
            rows: Some(1..2), wants: vec![], news: vec![head],
        }).then(Act::Explored(vec![tail]));
        let mut w = scan(vec![root]);
        w.reads = 1;
        w
    }, |w| {
        w.expect(&[(2, 1), (3, 1)], Ok(()));
        assert_eq!(w.seen.iter().filter(|(id, _)| *id == 1).count(), 2);
    });
}

// 14, 26, 27, 29–30 — end is sticky even if an abandoned read arrives during close.
#[test]
fn cancellation_races_a_failed_arrival() {
    all(|| {
        let mut w = scan(vec![Job::batch(1, 0..1).wants([need(1)])]);
        w.read(0, span(1));
        w.fail(span(1), 29);
        w.cancels = 1;
        w
    }, |w| {
        let first = w.trace.iter().find(|e| matches!(e, Event::Cancel | Event::Arrive(_)));
        let stop = if first == Some(&Event::Cancel) { Stop::Cancelled } else { Stop::Failed(29) };
        w.expect(&[], Err(stop));
    });
}

// A second worker can take the next batch once the packet reaches its budget.
#[test]
fn a_full_packet_leaves_the_next_batch_ready() {
    let config = Config { packet: 10, ..Config::default() };
    let jobs = vec![Job::batch(1, 0..1).cost(4), Job::batch(2, 1..2).cost(6), Job::batch(3, 2..3)];
    let mut w = World::new(config, 8, 1, 2, jobs);
    assert_eq!(w.step(0), Saw::Packet(vec![1, 2]));
    w.ask(1, 3);
    assert_eq!(w.work(1), Saw::Idle);
    w.run().expect(&[(1, 1), (2, 1), (3, 1)], Ok(()));
}

#[test]
fn a_cut_batch_cannot_be_addressed_by_its_old_explorers_id() {
    let root = Job::explore(1, 0..1).then(Act::Explored(vec![Job::batch(2, 0..1)]));
    let mut w = scan(vec![root]);
    w.ask(0, 1);
    let old = w.id(1).unwrap();
    assert_eq!(w.work(0), Saw::Packet(vec![2]));
    assert_eq!(w.owner.place(old), None);
    w.run().expect(&[(2, 1)], Ok(()));
}
