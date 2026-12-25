//! Small scans in every order of their events. The world checks every rule after each transition;
//! each test adds what the scan must come to.

mod world;

use world::*;

fn config() -> Config {
    Config { packet: 1_500, ..Config::default() }
}

/// An explorer cuts two batches. Both name a dictionary, one of them reads evidence that prunes it.
fn explorer_with_dictionary_and_evidence() -> World {
    let dictionary = || Job::make(9, 7).wants([Want::must(bytes(0, 900, 950))]).then(Act::Made(70));
    let first = Job::batch(1, 0..10).wants([Want::must(bytes(0, 0, 100)), Want::must(value(7))]).then(Act::Rows(10));
    let pruned = Act::Lacks { wants: vec![Want::must(bytes(0, 100, 150)), Want::must(value(7))], news: vec![dictionary()], rows: None };
    let second = Job::batch(2, 10..20)
        .wants([Want::must(bytes(0, 100, 200)), Want::must(value(7)), Want::news(bytes(0, 800, 820))])
        .then(Act::On { place: 2, ok: vec![pruned, Act::Rows(5)], failed: vec![Act::Rows(10)], missing: vec![Act::Rows(10)] });
    let explorer = Job::explore(0, 0..20).then(Act::Explored(vec![dictionary(), first, dictionary(), second]));
    World::new(config(), 1 << 20, 2, 2, vec![explorer])
}

#[test]
fn an_explorer_a_dictionary_and_evidence() {
    let orders = every_order(explorer_with_dictionary_and_evidence, |world| {
        assert_eq!(world.ended(), Ok(()));
        let rows = world.rows();
        assert_eq!(rows[0], (1, 10));
        assert!(rows[1] == (2, 5) || rows[1] == (2, 10), "{rows:?}");
        let made = world.seen.iter().filter(|(tag, _)| *tag == 9).count();
        assert_eq!(made, 1, "the dictionary is made once");
    });
    assert!(orders.ends > 1, "{orders:?}");
    println!("{orders:?}");
}

/// The dictionary asks for more, and that read fails while a batch that must have it waits for other bytes.
fn a_needed_failure_behind_a_value() -> World {
    let more = Act::Lacks { wants: vec![Want::must(bytes(0, 900, 950)), Want::must(bytes(0, 950, 990))], news: vec![], rows: None };
    let dictionary = Job::make(9, 7).wants([Want::must(bytes(0, 900, 950))]).then(more).then(Act::Made(70));
    let looker = Job::batch(1, 0..10).wants([Want::news(value(7))]).then(Act::Rows(3));
    let needer = Job::batch(2, 10..20).wants([Want::must(value(7)), Want::must(bytes(1, 0, 50))]).then(Act::Rows(4));
    let mut world = World::new(config(), 1 << 20, 4, 2, vec![dictionary, looker, needer]);
    world.fail(Span::new(0, 950, 990), 41);
    world
}

#[test]
fn a_needed_failure_ends_the_scan_whatever_else_waits() {
    let orders = every_order(a_needed_failure_behind_a_value, |world| {
        assert_eq!(world.ended(), Err(Stop::Failed(41)));
        assert_eq!(world.needed, Some(41));
    });
    println!("{orders:?}");
}

/// Speculation that fails harms nobody, and a joined read that fails is read again for what is needed.
fn speculation_fails_beside_needed_bytes() -> World {
    let batch = Job::batch(1, 0..10).wants([Want::must(bytes(0, 0, 100)), Want::spec(bytes(0, 100, 120))]).then(Act::Rows(10));
    let other = Job::batch(2, 10..20).wants([Want::must(bytes(0, 200, 300))]).then(Act::Rows(10));
    let mut world = World::new(config(), 1 << 20, 4, 2, vec![batch, other]);
    world.fail(Span::new(0, 100, 120), 5);
    world
}

#[test]
fn a_joined_read_that_fails_is_read_again_for_what_is_needed() {
    let orders = every_order(speculation_fails_beside_needed_bytes, |world| {
        assert_eq!(world.ended(), Ok(()));
        assert_eq!(world.rows(), [(1, 10), (2, 10)]);
        assert_eq!(world.needed, None);
    });
    println!("{orders:?}");
}

/// Three batches under an ordered limit of twelve rows; the last one fails.
fn an_ordered_limit() -> World {
    let batch = |tag: u32, rows: std::ops::Range<u64>| {
        let start = rows.start * 10;
        Job::batch(tag, rows).wants([Want::must(bytes(0, start, start + 10))]).then(Act::Rows(8))
    };
    let config = Config { limit: Some(12), ..config() };
    let mut world = World::new(config, 1 << 20, 2, 2, vec![batch(1, 0..10), batch(2, 10..20), batch(3, 20..30)]);
    world.fail(Span::new(0, 200, 210), 3);
    world
}

#[test]
fn an_ordered_limit_cuts_the_last_batch_and_forgets_a_later_failure() {
    let orders = every_order(an_ordered_limit, |world| {
        assert_eq!(world.ended(), Ok(()));
        assert_eq!(world.rows(), [(1, 8), (2, 4)]);
    });
    println!("{orders:?}");
}

/// Two batches recheck under the host's bounds, which tighten twice. Tighter bounds prune the second.
fn bounds_that_tighten() -> World {
    let judge = |keep: Vec<Want>| Act::Bounds {
        at_least: 1,
        then: vec![Act::Lacks { wants: vec![], news: vec![], rows: None }, Act::Nothing],
        older: vec![Act::Lacks { wants: keep, news: vec![], rows: None }],
    };
    let batch = |tag: u32, rows: std::ops::Range<u64>| {
        let wants = vec![Want::must(bytes(0, rows.start * 10, rows.start * 10 + 10))];
        let mut job = Job::batch(tag, rows).wants(wants.clone()).rechecks();
        for _ in 0..3 {
            job = job.then(Act::On { place: 0, ok: vec![Act::Rows(1)], failed: vec![Act::Fail(vec![], 1)], missing: vec![judge(wants.clone())] });
        }
        job
    };
    let mut world = World::new(config(), 1 << 20, 1, 2, vec![batch(1, 0..10), batch(2, 10..20)]);
    world.tightenings = 2;
    world
}

#[test]
fn bounds_that_tighten_never_stop_a_scan() {
    let orders = every_order(bounds_that_tighten, |world| {
        assert_eq!(world.ended(), Ok(()));
        assert!(world.rows().len() <= 2);
    });
    println!("{orders:?}");
}

/// Memory for one read at a time, and a host that may step on debt or cancel.
fn little_memory() -> World {
    let batch = |tag: u32, rows: std::ops::Range<u64>| {
        let start = rows.start * 10;
        Job::batch(tag, rows).wants([Want::must(bytes(0, start, start + 100))]).room(50).then(Act::Rows(1))
    };
    let mut world = World::new(config(), 120, 2, 2, vec![batch(1, 0..10), batch(2, 10..20)]);
    world.debts = true;
    world.cancels = 1;
    world
}

#[test]
fn little_memory_debt_and_a_cancel() {
    let orders = every_order(little_memory, |world| {
        let end = world.ended();
        assert!(end == Ok(()) || end == Err(Stop::Cancelled), "{end:?}");
        if end == Ok(()) {
            assert_eq!(world.rows(), [(1, 1), (2, 1)]);
        }
    });
    println!("{orders:?}");
}
