use super::*;

// 41, 33, 35, 36, 42, 44, 237 — the opener asks for More after its bytes succeeded.
#[test]
fn a41_failure_reaches_a_consumer_even_while_it_runs() {
    let make = || {
        let k = Job::make(3, 7).wants([need(1)]).then(more([need(1), need(2)]));
        let batch = Job::batch(1, 0..1).wants([Want::must(value(7)), need(9), news(8)])
            .then(Act::On {
                place: 2, ok: vec![Act::Lacks {
                    rows: None, wants: vec![Want::must(value(7)), need(9)], news: vec![k.clone()],
                }],
                failed: vec![], missing: vec![],
            }).then(Act::Nothing);
        let mut w = scan(vec![batch, k]);
        w.fail(span(2), 41);
        w
    };
    all(make, |w| w.expect(&[], Err(Stop::Failed(41))));

    // Keep Z outstanding indefinitely. Leave the batch filed, ready or out when K fails.
    for place in [Place::Filed, Place::Ready, Place::Out] {
        let mut w = make();
        w.launch(3);
        w.arrive(span(1));
        w.ask(0, 3);
        assert_eq!(w.work(0), Saw::Reads(vec![span(2)]));
        if place != Place::Filed {
            w.arrive(span(8));
        }
        if place == Place::Out {
            w.ask(1, 1);
        }
        w.arrive(span(2));
        assert!(w.owner.ended().is_some(), "failure was deferred");
        assert_eq!(w.step(0), Saw::Done(Err(Stop::Failed(41))));
        w.run().expect(&[], Err(Stop::Failed(41)));
    }
}

fn judged() -> Act {
    Act::Bounds {
        at_least: 1, then: vec![Act::Nothing],
        older: vec![more([need(1)])],
    }
}

// 52, 51, 53, 246, 248, 261 — pause before publication, tighten before or after filing.
#[test]
fn b52_only_current_wants_can_leave() {
    let make = || {
        let batch = Job::batch(1, 0..1).rechecks().then(judged())
            .then(Act::Bounds { at_least: 1, then: vec![Act::Nothing], older: vec![Act::Rows(1)] });
        let mut w = scan(vec![batch]);
        w.tightenings = 1;
        w
    };
    all(make, |w| {
        assert!(w.at_issue.iter().all(|&version| version == 0));
        // A tightening after issue may still discard the batch, or come after the last snapshot.
        let old = *w.run_versions.last().expect("no judgment") == 0;
        if old {
            assert_eq!(w.issued, [span(1)]);
        }
        w.expect(if old { &[(1, 1)] } else { &[] }, Ok(()));
    });

    for before_report in [true, false] {
        let mut w = make();
        w.ask(0, 1);
        // Hold issue until a caller with new bounds gets to choose.
        w.bank.set_memory(0, &mut vec![]);
        if before_report {
            w.apply(Event::Tighten);
            assert_eq!(w.step(1), Saw::Idle);
        }
        assert!(matches!(w.work(0), Saw::NeedMemory(_)));
        if !before_report {
            w.apply(Event::Tighten);
        }
        w.raise_memory(1024);
        w.ask(1, 1);
        assert_eq!(w.step(0), Saw::Idle);
        w.work(1);
        w.run().expect(&[], Ok(()));
        assert!(w.issued.is_empty());
    }
}

// 81, 82, 88, 94, 99, 259 — a surviving slice owns the entire backing through the last alias.
#[test]
fn c81_one_charge_for_the_gap_and_all_slices() {
    let make = || {
        let leaf = Job::make(3, 7).wants([Want::must(bytes(1, 0, 1))]).then(Act::Made(7));
        let a = Job::batch(1, 0..1).wants([Want::must(value(7))]);
        let b = Job::batch(2, 1..2).wants([Want::must(bytes(1, 63, 64))]).then(Act::Nothing);
        let c = Job::make(4, 8).wants([Want::must(bytes(1, 31, 32))]).then(Act::Fail(vec![], 81));
        let d = Job::batch(5, 2..3).wants([Want::news(value(8))])
            .then(Act::Lacks { wants: vec![Want::must(value(7))], news: vec![leaf.clone()], rows: None });
        let config = Config { gap: 64, packet: 1, ..Config::default() };
        World::new(config, 64, 1, 2, vec![a, b, d, leaf, c])
    };
    let extent = Span::new(1, 0, 64);
    all(make, |w| {
        w.expect(&[(1, 1), (5, 1)], Ok(()));
        assert_eq!(w.issued, [extent]);
        assert_eq!(w.seen.iter().filter(|(tag, _)| *tag == 3).count(), 1);
    });

    // Model the parked array by retaining the charge of the first byte. Real slices and
    // compaction, and ensuring an array cannot escape its charge, belong to the types.
    let mut w = make();
    w.read(0, extent);
    assert_eq!(w.bank.drawn(), 64);
    w.arrive(extent);
    w.ask(0, 3);
    let Doing::Holding(tasks) = &w.workers[0].0 else { unreachable!() };
    let slice = tasks[0].have[0].as_ref().unwrap().as_ref().unwrap().clone();
    let mut next = w.work(0);
    assert!(!w.bank.clone().account(w.scan).draw(1, false, Who(22)));
    while w.owner.ended().is_none() && w.delivered.len() < 2 {
        next = match next {
            Saw::Packet(_) => w.work(0),
            Saw::Output(_) => w.step(0),
            other => panic!("{other:?}"),
        };
    }
    assert_eq!(w.bank.drawn(), 64);
    drop(slice);
    w.run().expect(&[(1, 1), (5, 1)], Ok(()));
}

// 114, 10, 14, 67, 257 — cut at physical 4, not at the next candidate, 7.
#[test]
fn d114_both_halves_see_the_same_crossing_leaf() {
    // The region types supply these survivors after deletes and ancestor validity.
    // The owner checks extents and preserves position, count and shared identity.
    let survivors = [0, 2, 7, 8, 9];
    let make = || {
        let halves = [0..4, 4..10].map(|range| {
            let count = survivors.iter().filter(|row| range.contains(*row)).count();
            Job::batch(10 + range.start as u32, range).wants([Want::must(value(4))])
                .then(Act::Rows(count as u64))
        });
        let mut children = Vec::from(halves);
        children.push(Job::make(3, 4).wants([need(1)]).then(Act::Made(44)));
        scan(vec![Job::explore(1, 0..10).then(Act::Explored(children))])
    };
    all(make, |w| {
        w.expect(&[(10, 2), (14, 3)], Ok(()));
        assert_eq!(w.delivered[1].at, 4);
        assert_eq!(w.issued, [span(1)]);
        for tag in [10, 14] {
            assert!(w.seen.contains(&(tag, vec![Some(Ok(What::Made(44)))])));
        }
    });

    for bad in [3..8, 4..11] {
        all(|| scan(vec![Job::explore(1, 0..10).then(Act::Explored(vec![
            Job::batch(2, 0..4), Job::batch(3, bad.clone()),
        ]))]), |w| w.expect(&[], Err(Stop::Fault(Fault::Rows))));
    }
}

// Each pass consumes every available fact. Only still missing columns go in the next list.
fn gather(columns: &[u32], place: usize, mut missing: Vec<u32>) -> Vec<Act> {
    if place == columns.len() {
        // Column 4 is inconclusive. It can be dropped once the other three are here.
        if missing.is_empty() || missing == [4] {
            return vec![Act::Explored(vec![Job::batch(2, 0..4).then(Act::Rows(2))])];
        }
        if missing.len() == columns.len() {
            return vec![Act::Fail(vec![], 152)]; // no news at all
        }
        let mut next = vec![more(missing.iter().copied().map(news))];
        next.extend(gather(&missing, 0, vec![]));
        return next;
    }
    let ok = gather(columns, place + 1, missing.clone());
    missing.push(columns[place]);
    vec![Act::On {
        place, ok, failed: vec![Act::Fail(vec![], 152)],
        missing: gather(columns, place + 1, missing),
    }]
}

// 152, 55–57, 149–151, 153, 238, 255 — a fourth read never has to settle.
#[test]
fn e152_late_facts_replace_the_whole_wait() {
    // The proof itself (including nullable ancestors) belongs to the evidence types.
    // Script its consequence: dictionary + non-null zone + exclusion suffice.
    let make = || {
        let mut explorer = Job::explore(1, 0..4).wants([news(1), news(2), news(3), news(4)]);
        explorer.acts.extend(gather(&[1, 2, 3, 4], 0, vec![]));
        let mut w = scan(vec![explorer]);
        w.reads = 1;
        w
    };
    all(make, |w| w.expect(&[(2, 2)], Ok(())));
    let mut w = make();
    for _ in 0..4 {
        assert!(matches!(w.step(0), Saw::Reads(_)));
    }
    for i in 1..=3 {
        w.arrive(span(i));
        w.ask(0, 1);
        let next = w.work(0);
        if i == 3 {
            assert_eq!(next, Saw::Packet(vec![2]));
        }
    }
    assert!(matches!(w.work(0), Saw::Output(_)));
    assert_eq!(w.step(0), Saw::Done(Ok(())));
    assert_eq!(w.air[0].span, span(4));
    w.run().expect(&[(2, 2)], Ok(()));
}
