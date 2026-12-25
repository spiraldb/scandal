//! Bridge to today's scripts. Drain runnable workers between device events.
use super::{Rng, Log, Trial, When, Cause, ErrorAt, RetryOn, shape, mask, ranges, byte, shuffle};
use Trial::*;

use super::super::{more, news, need, span, world::*};

mod values;
mod events;

impl World {
    fn random_finish(&mut self, seed: u64) {
        let mut rng = Rng(seed);
        for _ in 0..512 {
            let events = self.events();
            if events.is_empty() {
                return;
            }
            self.apply(events[rng.pick(events.len())]);
        }
        panic!("no end: {:?}", self.trace);
    }

    fn drain_workers(&mut self) {
        for _ in 0..512 {
            let Some(event) = self.events().into_iter().find(|e| matches!(e, Event::Step(_) | Event::Work(_))) else {
                return;
            };
            self.apply(event);
        }
        panic!("workers did not quiesce: {:?}", self.trace);
    }
}

impl Log {
    fn finish(mut self, w: &World) -> Self {
        self.reads = w.issued.iter().map(|s| (s.object, s.start..s.end)).collect();
        self.rows = w.delivered.iter().map(|d| (d.at, d.rows)).collect();
        if w.workers.iter().all(|(doing, _)| matches!(doing, Doing::Done(_))) {
            self.end = Some(w.ended().map_err(|stop| match stop {
                Stop::Failed(code) => code,
                other => panic!("{other:?}"),
            }));
        }
        self
    }
}

impl Trial {
    pub(super) fn present(self, seed: u64) -> Log {
        match self {
            Collision | Repeat(_) | Shrink(_) | Page(_) | Abandon => return self.values(seed),
            Overlap(when) => return values::overlap(when, seed),
            Join(_) | Dictionary(_) => {}
            _ => return self.events(seed),
        }
        let mut log = Log::default();
        let order = self.order(seed);
        let columns = 0..order.len() as u32;
        let jobs = match self {
            Self::Join(_) => vec![Job::batch(1, 0..1).wants(columns.map(need))],
            Self::Dictionary(_) => vec![
                Job::batch(1, 0..1).wants(columns.skip(1).map(need).chain([Want::must(value(2))])),
                Job::make(2, 2).wants([need(0)]).then(Act::Made(2)),
            ],
            _ => unreachable!(),
        };
        let mut w = World::new(Config::default(), 4096, order.len(), 1, jobs);
        w.reads = order.len();
        w.drain_workers();
        for (i, column) in order.into_iter().enumerate() {
            let before = w.seen.len();
            w.arrive(span(column));
            if matches!(w.workers[0].0, Doing::Free) {
                log.wakes += 1;
            }
            w.drain_workers();
            for (tag, _) in &w.seen[before..] {
                if *tag == 2 {
                    log.made_at.push(i + 1);
                }
            }
        }
        log.finish(&w)
    }
}

fn world(jobs: Vec<Job>) -> World {
    World::new(Config { packet: 1, ..Config::default() }, 4096, 8, 2, jobs)
}
