//! One rule each, in the one order of events that shows it.

mod world;

use world::*;

fn ready(tag: u32, rows: std::ops::Range<u64>) -> Job {
    Job::batch(tag, rows)
}

fn reads(tag: u32, rows: std::ops::Range<u64>, object: u32, start: u64, end: u64) -> Job {
    Job::batch(tag, rows).wants([Want::must(bytes(object, start, end))])
}

#[test]
fn neighbours_in_the_queue_are_joined_up_to_the_most_bytes_of_a_read() {
    let jobs = || vec![reads(1, 0..10, 0, 0, 100), reads(2, 10..20, 0, 100, 200), reads(3, 20..30, 0, 300, 400)];
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, jobs());
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(0, 0, 200), Span::new(0, 300, 400)]));
    let mut world = World::new(Config { gap: 100, ..Config::default() }, 1 << 20, 4, 1, jobs());
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(0, 0, 400)]));
    let mut world = World::new(Config { join: 150, ..Config::default() }, 1 << 20, 4, 1, jobs());
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(0, 0, 100), Span::new(0, 100, 200), Span::new(0, 300, 400)]));
    world.run();
    assert_eq!(world.rows(), [(1, 1), (2, 1), (3, 1)]);
}

#[test]
fn a_read_that_memory_refuses_is_not_passed_by_a_later_one() {
    let jobs = vec![reads(1, 0..10, 0, 0, 100), reads(2, 10..20, 1, 0, 150), reads(3, 20..30, 2, 0, 10)];
    let mut world = World::new(Config::default(), 120, 4, 2, jobs);
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(0, 0, 100)]));
    assert_eq!(world.step(1), Saw::NeedMemory(150));
}

#[test]
fn a_joined_read_falls_back_to_its_first_run_when_memory_is_short() {
    let jobs = vec![reads(1, 0..10, 0, 0, 100), reads(2, 10..20, 0, 100, 200)];
    let mut world = World::new(Config::default(), 150, 4, 1, jobs);
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(0, 0, 100)]));
}

#[test]
fn a_job_whose_room_is_refused_ends_the_packet() {
    let jobs = vec![ready(1, 0..10).room(8), ready(2, 10..20).room(8), ready(3, 20..30)];
    let mut world = World::new(Config::default(), 10, 4, 2, jobs);
    assert_eq!(world.step(0), Saw::Packet(vec![1]));
    assert_eq!(world.step(1), Saw::NeedMemory(8));
}

#[test]
fn a_packet_holds_its_time_of_work_and_one_job_under_a_limit() {
    let jobs = || vec![ready(1, 0..10), ready(2, 10..20), ready(3, 20..30)];
    let mut world = World::new(Config { packet: 1_500, ..Config::default() }, 1 << 20, 4, 1, jobs());
    assert_eq!(world.step(0), Saw::Packet(vec![1, 2]));
    let mut world = World::new(Config { packet: 1_500, limit: Some(100), ..Config::default() }, 1 << 20, 4, 1, jobs());
    assert_eq!(world.step(0), Saw::Packet(vec![1]));
}

#[test]
fn explorers_are_started_only_as_far_ahead_as_the_scan_allows() {
    let jobs = vec![Job::explore(1, 0..10), Job::explore(2, 10..20), Job::explore(3, 20..30)];
    let mut world = World::new(Config { ahead: 1, ..Config::default() }, 1 << 20, 4, 2, jobs);
    assert_eq!(world.step(0), Saw::Packet(vec![1]));
    assert_eq!(world.step(1), Saw::Idle);
    assert_eq!(world.work(0), Saw::Packet(vec![2]), "the first position is started whatever the count");
}

/// A batch that waits for evidence and speculates on a value, whose maker reads meanwhile.
fn a_batch_and_a_value_it_speculates_on(then: Option<Act>) -> Vec<Job> {
    let batch = Job::batch(1, 0..10).wants([Want::news(bytes(1, 0, 10)), Want::spec(value(7))]);
    let maker = Job::make(9, 7).wants([Want::must(bytes(0, 900, 950))]);
    vec![maker, then.into_iter().fold(batch, Job::then)]
}

#[test]
fn a_maker_that_no_want_names_goes_when_more_are_kept_than_allowed() {
    let own = Act::Lacks { wants: vec![Want::must(bytes(0, 0, 10))], news: vec![], rows: None };
    let mut world = World::new(Config { keep: 0, ..Config::default() }, 1 << 20, 4, 1, a_batch_and_a_value_it_speculates_on(Some(own)));
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(1, 0, 10), Span::new(0, 900, 950)]));
    world.arrive(Span::new(1, 0, 10));
    assert_eq!(world.step(0), Saw::Packet(vec![1]));
    assert!(world.owner.maker(Name(7)).is_some());
    world.work(0);
    assert!(world.owner.maker(Name(7)).is_none(), "nobody names it and none are kept");
    world.run();
    assert_eq!(world.ended(), Ok(()));
}

#[test]
fn a_failed_value_that_no_want_names_is_not_kept() {
    let mut jobs = a_batch_and_a_value_it_speculates_on(None);
    jobs.push(reads(2, 10..20, 2, 0, 10));
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, jobs);
    world.fail(Span::new(0, 900, 950), 5);
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(1, 0, 10), Span::new(2, 0, 10), Span::new(0, 900, 950)]));
    world.arrive(Span::new(1, 0, 10));
    assert_eq!(world.step(0), Saw::Packet(vec![1]));
    world.work(0);
    assert!(world.owner.maker(Name(7)).is_some(), "it is kept while its read is in the air");
    world.arrive(Span::new(0, 900, 950));
    assert!(world.owner.maker(Name(7)).is_none());
    world.run();
    assert_eq!(world.ended(), Ok(()));
    assert_eq!(world.needed, None);
}

#[test]
fn a_must_on_a_value_that_failed_fails_unless_the_report_brings_a_recipe() {
    let must = Act::Lacks { wants: vec![Want::must(value(7))], news: vec![], rows: None };
    let batch = Job::batch(1, 0..10)
        .wants([Want::news(value(7))])
        .then(Act::On { place: 0, ok: vec![Act::Rows(1)], failed: vec![must, Act::Rows(1)], missing: vec![Act::Rows(1)] });
    let maker = Job::make(9, 7).wants([Want::must(bytes(0, 900, 950))]);
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, vec![maker, batch]);
    world.fail(Span::new(0, 900, 950), 5);
    world.run();
    assert_eq!(world.ended(), Err(Stop::Failed(5)));
}

#[test]
fn reports_that_break_a_rule_end_the_scan_as_a_fault() {
    let outside = Job::explore(1, 0..10).then(Act::Explored(vec![ready(2, 5..15)]));
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, vec![outside]);
    world.run();
    assert_eq!(world.ended(), Err(Stop::Fault(Fault::Rows)));

    let unnamed = Job::batch(1, 0..10).wants([Want::must(value(7))]);
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, vec![unnamed]);
    world.run();
    assert_eq!(world.ended(), Err(Stop::Fault(Fault::Unnamed)));

    let rows_from_a_maker = Job::make(9, 7).then(Act::Rows(1));
    let user = Job::batch(1, 0..10).wants([Want::must(value(7))]);
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, vec![rows_from_a_maker, user]);
    world.run();
    assert_eq!(world.ended(), Err(Stop::Fault(Fault::Role)));

    let circle = |tag: u32, name: u64, other: u64| Job::make(tag, name).wants([Want::must(value(other))]);
    let user = Job::batch(1, 0..10).wants([Want::must(value(7))]);
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, vec![circle(8, 7, 6), circle(9, 6, 7), user]);
    world.run();
    assert_eq!(world.ended(), Err(Stop::Fault(Fault::Stuck)));
}

#[test]
fn the_first_end_stands() {
    let mut world = World::new(Config::default(), 1 << 20, 4, 1, vec![ready(1, 0..10)]);
    world.run();
    assert_eq!(world.ended(), Ok(()));
    world.cancel();
    assert_eq!(world.owner.ended(), Some(&Ok(())));
}
