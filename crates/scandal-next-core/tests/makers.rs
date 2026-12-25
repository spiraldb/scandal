//! Shared values and debt, in every order of events: makers that lose their users, values that are
//! made again, and memory that only the first position may overdraw.

mod world;

use world::*;

fn config() -> Config {
    Config { packet: 1, ..Config::default() }
}

/// A batch speculates on a value and then wants bytes of its own instead, while the maker of the
/// value asks for more.
fn a_maker_loses_its_only_user() -> World {
    let more = Act::Lacks { wants: vec![Want::must(bytes(0, 900, 950))], news: vec![], rows: None };
    let maker = Job::make(9, 7).then(more).then(Act::Made(70));
    let own = Act::Lacks { wants: vec![Want::must(bytes(0, 0, 10))], news: vec![], rows: None };
    let batch = Job::batch(1, 0..10).wants([Want::spec(value(7))]).then(own).then(Act::Rows(1));
    World::new(config(), 1 << 20, 2, 2, vec![maker, batch])
}

#[test]
fn a_maker_that_no_want_names_any_more_is_kept_and_harms_nobody() {
    let orders = every_order(a_maker_loses_its_only_user, |world| {
        assert_eq!(world.ended(), Ok(()));
        assert_eq!(world.rows(), [(1, 1)]);
    });
    println!("{orders:?}");
}

/// Two batches look at a value whose read fails. The first asks for it again with a new recipe and
/// must have it; the second has not looked yet in some orders.
fn a_failed_value_is_made_again() -> World {
    let again = Job::make(8, 7).wants([Want::must(bytes(0, 950, 990))]).then(Act::Made(71));
    let retry = Act::Lacks { wants: vec![Want::must(value(7))], news: vec![again], rows: None };
    let first = Job::batch(1, 0..10)
        .wants([Want::news(value(7))])
        .then(Act::On { place: 0, ok: vec![Act::Rows(3)], failed: vec![retry, Act::Rows(1)], missing: vec![Act::Fail(vec![], 99)] });
    let second = Job::batch(2, 10..20)
        .wants([Want::news(value(7))])
        .then(Act::On { place: 0, ok: vec![Act::Rows(3)], failed: vec![Act::Rows(2)], missing: vec![Act::Fail(vec![], 98)] });
    let maker = Job::make(9, 7).wants([Want::must(bytes(0, 900, 950))]).then(Act::Made(70));
    let mut world = World::new(config(), 1 << 20, 2, 2, vec![maker, first, second]);
    world.fail(Span::new(0, 900, 950), 5);
    world
}

#[test]
fn a_value_made_again_is_news_to_those_who_had_not_looked() {
    let orders = every_order(a_failed_value_is_made_again, |world| {
        assert_eq!(world.ended(), Ok(()));
        let rows = world.rows();
        assert_eq!(rows[0], (1, 1));
        assert!(rows[1] == (2, 2) || rows[1] == (2, 3), "{rows:?}");
    });
    println!("{orders:?}");
}

/// No memory at all. The first batch needs room; so does the maker of a value that only the second
/// batch must have. Only steps on debt can move the scan, and they owe the first position alone.
fn no_memory_and_a_maker_for_later() -> World {
    let maker = Job::make(9, 7).room(8).then(Act::Made(70));
    let first = Job::batch(1, 0..10).room(8).then(Act::Rows(1));
    let second = Job::batch(2, 10..20).wants([Want::must(value(7))]).then(Act::Rows(1));
    let mut world = World::new(config(), 0, 2, 2, vec![maker, first, second]);
    world.debts = true;
    world
}

#[test]
fn debt_reaches_the_first_position_past_a_maker_that_only_later_rows_need() {
    let mut world = no_memory_and_a_maker_for_later();
    assert_eq!(world.step(0), Saw::NeedMemory(8));
    assert_eq!(world.apply(Event::Head(0)), Saw::Packet(vec![1]));
    let orders = every_order(no_memory_and_a_maker_for_later, |world| {
        assert_eq!(world.ended(), Ok(()));
        assert_eq!(world.rows(), [(1, 1), (2, 1)]);
    });
    println!("{orders:?}");
}

#[test]
fn a_ready_maker_goes_before_the_batch_at_the_first_position() {
    let batch = Job::batch(1, 0..1).wants([Want::spec(value(7))]);
    let mut world = World::new(config(), 1 << 20, 2, 2, vec![batch, Job::make(9, 7)]);
    assert_eq!(world.step(0), Saw::Packet(vec![9]));
    assert_eq!(world.step(1), Saw::Packet(vec![1]));
    world.run();
    assert_eq!(world.ended(), Ok(()));
}

/// A value that must be had is made by a job whose wants depend on the host's bounds.
#[test]
fn a_maker_that_rechecks_is_judged_again_before_its_bytes_are_read() {
    let same = Act::Lacks { wants: vec![Want::must(bytes(2, 0, 10))], news: vec![], rows: None };
    let maker = Job::make(9, 7)
        .wants([Want::must(bytes(2, 0, 10))])
        .rechecks()
        .then(Act::On { place: 0, ok: vec![Act::Made(70)], failed: vec![], missing: vec![same] })
        .then(Act::Made(70));
    let batch = Job::batch(1, 0..10).wants([Want::must(value(7))]);
    let mut world = World::new(config(), 1 << 20, 2, 2, vec![maker, batch]);
    world.tighten();
    assert_eq!(world.step(0), Saw::Packet(vec![9]), "the maker is judged under the new bounds first");
    assert_eq!(world.work(0), Saw::Reads(vec![Span::new(2, 0, 10)]), "the section that reports it issues for it");
    world.run();
    assert_eq!(world.ended(), Ok(()));
}
