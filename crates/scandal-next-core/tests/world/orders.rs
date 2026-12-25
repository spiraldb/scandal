//! A small scan in every order of its events.

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

use super::{Event, World};

/// What [`every_order`] went through.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Orders {
    /// Different states reached.
    pub states: usize,
    /// States in which nothing more could happen.
    pub ends: usize,
    /// The most events on one path.
    pub longest: usize,
}

/// Runs the world that `make` builds in every order of its events, depth first, and visits each
/// state once. [`World::apply`] checks the rules after every transition; `at_end` is called in every
/// state in which nothing more can happen, after it is known that every worker was told the same end.
/// A scan that can never end is a failure.
///
/// A world cannot be copied (its charges are counted by their drops), so each path is replayed from
/// a new world. Keep scans small: two or three workers, a handful of jobs.
pub fn every_order(make: impl Fn() -> World, at_end: impl Fn(&World)) -> Orders {
    let mut orders = Orders::default();
    let mut visited = HashSet::new();
    let mut paths: Vec<Vec<Event>> = vec![Vec::new()];
    while let Some(path) = paths.pop() {
        let mut world = make();
        for event in &path {
            world.apply(*event);
        }
        let mut hasher = DefaultHasher::new();
        world.key().hash(&mut hasher);
        // Equal owner states may have different read histories or worker observations.
        (&world.issued, &world.successful, &world.seen).hash(&mut hasher);
        (&world.at_issue, &world.run_versions).hash(&mut hasher);
        if !visited.insert(hasher.finish()) {
            continue;
        }
        orders.states += 1;
        orders.longest = orders.longest.max(path.len());
        let events = world.events();
        if events.is_empty() {
            orders.ends += 1;
            let _ = world.ended();
            at_end(&world);
        }
        for event in events {
            let mut next = path.clone();
            next.push(event);
            paths.push(next);
        }
    }
    assert!(orders.ends > 0, "the scan cannot end: {orders:?}");
    orders
}
