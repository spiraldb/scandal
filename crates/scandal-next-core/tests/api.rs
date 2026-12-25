//! The smallest scan: it shows how the scripted world is used.

mod world;

use world::*;

#[test]
fn one_batch_reads_its_bytes_and_hands_out_its_rows() {
    let batch = Job::batch(1, 0..10).wants([Want::must(bytes(0, 0, 100))]).then(Act::Rows(10));
    let mut world = World::new(Config::default(), 1 << 20, 4, 2, vec![batch]);
    assert_eq!(world.step(0), Saw::Reads(vec![Span::new(0, 0, 100)]));
    world.run();
    assert_eq!(world.rows(), [(1, 10)]);
    assert_eq!(world.ended(), Ok(()));
}

#[test]
fn the_smallest_scan_in_every_order() {
    let make = || {
        let batch = Job::batch(1, 0..10).wants([Want::must(bytes(0, 0, 100))]).then(Act::Rows(10));
        World::new(Config::default(), 1 << 20, 4, 2, vec![batch])
    };
    let orders = every_order(make, |world| assert_eq!(world.rows(), [(1, 10)]));
    assert!(orders.ends > 0);
}
