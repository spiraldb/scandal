use super::*;

// 89–91, 95, 260 — an abandoned flight still occupies a slot and the whole charge.
#[test]
fn withdrawal_does_not_free_the_device() {
    let make = || {
        let head = Job::batch(1, 0..1).wants([need(1), Want::spec(Key::Bytes(span(2)))])
            .then(more([need(3)]));
        let mut w = World::new(Config::default(), 16, 2, 2, vec![head]);
        w.launch(2);
        w.arrive(span(1));
        w.ask(0, 1);
        w.work(0);
        assert!(!w.owner.wanted(w.air[0].flight));
        w.read(0, span(3));
        assert_eq!((w.bank.taken(), w.bank.drawn()), (2, 16));
        w.fail(span(2), 91);
        w
    };
    all(make, |w| w.expect(&[(1, 1)], Ok(())));
}

// 82, 90, 98, 100–101 — pay for the surviving range on the follow-on wave.
#[test]
fn narrowed_more_cannot_spend_the_same_credit_twice() {
    all(|| {
        let head = Job::batch(1, 0..1).wants([Want::must(bytes(1, 0, 456))]);
        let tail = Job::batch(2, 1..2).wants([need(2), Want::spec(bytes(3, 0, 128))])
            .then(more([Want::must(bytes(3, 0, 64))]));
        let mut w = World::new(Config::default(), 512, 2, 2, vec![head, tail]);
        w.launch(2);
        w.arrive(span(2));
        w.ask(0, 2);
        w.work(0);
        assert!(matches!(w.step(1), Saw::NeedMemory(_)));
        assert_eq!(w.bank.drawn(), 456);
        w
    }, |w| {
        w.expect(&[(1, 1), (2, 1)], Ok(()));
        assert_eq!(w.issued.last(), Some(&Span::new(3, 0, 64)));
    });
}

// 85, 90, 94, 100 — a ready output still pays for its allocation while the head stalls.
#[test]
fn finished_rows_remain_charged_until_delivery() {
    all(|| {
        let a = Job::batch(1, 0..1).wants([need(1)]);
        let b = Job::batch(2, 1..2).wants([Want::must(room(12))]);
        let mut w = World::new(Config::default(), 20, 2, 2, vec![a, b]);
        w.ask(0, 2);
        w.read(1, span(1));
        w.work(0);
        assert_eq!(w.owner.counts().finished, 1);
        assert_eq!(w.bank.drawn(), 20);
        w
    }, |w| w.expect(&[(1, 1), (2, 1)], Ok(())));
}

// 93, 95, 100–101, 108, 251 — debt must reach a Make nested under a later consumer too.
#[test]
fn the_head_can_fund_a_shared_openers_more() {
    for grant in [false, true] {
        all(|| {
            let k = Job::make(3, 7).wants([need(1)]).then(more([need(1), Want::must(room(8))]));
            let a = Job::batch(1, 0..1).wants([Want::must(value(7))]);
            let b = Job::batch(2, 1..2).wants([Want::must(value(7))]);
            let mut w = World::new(Config::default(), 8, 1, 2, vec![a, b, k]);
            w.read(0, span(1));
            w.arrive(span(1));
            w.ask(1, 3);
            w.work(1);
            assert!(matches!(w.step(0), Saw::NeedMemory(_)));
            let packet = if grant {
                w.raise_memory(16);
                w.step(0)
            } else {
                w.apply(Event::Head(0))
            };
            assert_eq!(packet, Saw::Packet(vec![3]));
            assert_eq!(w.bank.drawn(), 16);
            w
        }, |w| w.expect(&[(1, 1), (2, 1)], Ok(())));
    }
}

// 89–91, 100, 108 — release wakes another scan on this bank, including after cancellation.
#[test]
fn a_peer_cannot_take_the_same_slot_or_memory() {
    for (memory, slots) in [(8, 2), (16, 1)] {
        for cancel in [false, true] {
            let make = |i| World::new(Config::default(), memory, slots, 1,
                vec![Job::batch(i, 0..1).wants([need(i)])]);
            let mut pair = Pair::new(make(1), make(2));
            assert_eq!(pair.apply(0, Event::Step(0)), Saw::Reads(vec![span(1)]));
            let refused = pair.apply(1, Event::Step(0));
            if slots == 1 {
                assert_eq!(refused, Saw::Idle);
            } else {
                assert!(matches!(refused, Saw::NeedMemory(_)));
            }
            if cancel {
                pair.apply(0, Event::Cancel);
                assert_eq!((pair.bank().taken(), pair.bank().drawn()), (1, 8));
            }
            pair.apply(0, Event::Arrive(0));
            for i in 0..2 {
                while let Some(event) = pair.scans[i].events().first().copied() {
                    pair.apply(i, event);
                }
            }
            if cancel {
                pair.check_end(0).expect(&[], Err(Stop::Cancelled));
            } else {
                pair.check_end(0).expect(&[(1, 1)], Ok(()));
            }
            pair.check_end(1).expect(&[(2, 1)], Ok(()));
        }
    }
}

// 82, 93–95, 100 — cold explorers share a descendant. Only one header fits beside it.
#[test]
fn a_parked_explorers_descendant_spends_real_credit() {
    let make = || {
        let parent = Job::make(3, 7).wants([need(3), Want::must(value(8))]);
        let child = Job::make(4, 8).wants([need(4)]);
        let head = Job::explore(1, 0..1).wants([Want::must(value(7))]);
        let next = Job::explore(2, 1..2).wants([Want::must(value(8)), need(2)]);
        let mut w = World::new(Config::default(), 16, 4, 2, vec![head, next, parent, child]);
        w.launch(2);
        assert!(matches!(w.step(1), Saw::NeedMemory(_)));
        assert_eq!(w.bank.drawn(), 16);
        assert!(!w.issued.contains(&span(2)));
        w
    };
    all(make, |w| {
        w.expect(&[], Ok(()));
        assert_eq!(w.issued.len(), 3);
    });
}

// 93, 96–97 — a later live batch cannot use the ahead cap to strand the earliest explorer.
#[test]
fn ahead_never_excludes_the_head() {
    all(|| {
        let root = Job::explore(1, 0..1).then(Act::Explored(vec![Job::batch(3, 0..1)]));
        let tail = Job::batch(2, 1..2).wants([need(2)]);
        let config = Config { ahead: 1, packet: 1, ..Config::default() };
        let mut w = World::new(config, 8, 1, 2, vec![root, tail]);
        w.read(0, span(2));
        w.ask(1, 1);
        w
    }, |w| w.expect(&[(3, 1), (2, 1)], Ok(())));
}

// 82, 100 — gaps consume physical space, even when both logical pieces would fit.
#[test]
fn a_gap_cannot_be_bridged_on_credit_for_just_the_ends() {
    all(|| {
        let job = Job::batch(1, 0..1).wants([need(1), Want::must(bytes(1, 24, 32))]);
        let config = Config { gap: 16, ..Config::default() };
        let mut w = World::new(config, 16, 1, 2, vec![job]);
        match w.step(0) {
            Saw::NeedMemory(_) => w.raise_memory(32),
            Saw::Reads(ref spans) => assert_eq!(spans[0].len(), 8),
            other => panic!("{other:?}"),
        }
        w
    }, |w| w.expect(&[(1, 1)], Ok(())));
}

// 31, 72, 85 — eviction moves a made allocation into Effects before the next delivery.
#[test]
fn a_retired_maker_releases_its_grant_outside_the_transition() {
    all(|| {
        let a = Job::batch(1, 0..1).wants([Want::must(value(1))]);
        let maker = Job::make(3, 1).wants([Want::must(room(8))]);
        let b = Job::batch(2, 1..2).wants([need(2)]);
        let config = Config { keep: 0, packet: 1, ..Config::default() };
        let mut w = World::new(config, 8, 1, 2, vec![a, b, maker]);
        w.ask(0, 3);
        w.work(0);
        assert_eq!(w.bank.drawn(), 8);
        w.ask(0, 1);
        w.work(0);
        assert_eq!(w.bank.drawn(), 0);
        w
    }, |w| w.expect(&[(1, 1), (2, 1)], Ok(())));
}
