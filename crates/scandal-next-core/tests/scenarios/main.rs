//! Contract tests against the public transitions. The catalogue numbers refer to reviews/defects.md.
#![allow(clippy::unwrap_used, clippy::panic)]

#[path = "../world/mod.rs"]
mod world;
mod hardest;
mod failure;
mod wait;
mod demand;
mod memory;
mod random;
mod contracts;

use world::*;

fn scan(jobs: Vec<Job>) -> World {
    World::new(Config { packet: 1, ..Config::default() }, 1024, 4, 2, jobs)
}

fn more(wants: impl IntoIterator<Item = Want>) -> Act {
    Act::Lacks { wants: wants.into_iter().collect(), news: vec![], rows: None }
}

fn span(object: u32) -> Span {
    Span::new(object, 0, 8)
}

fn need(object: u32) -> Want {
    Want::must(Key::Bytes(span(object)))
}

fn news(object: u32) -> Want {
    Want::news(Key::Bytes(span(object)))
}

fn all(make: impl Fn() -> World, check: impl Fn(&World)) {
    let orders = every_order(make, |w| {
        w.settled();
        check(w);
    });
    assert!(orders.ends > 0);
}

impl World {
    fn settled(&self) {
        self.check();
        assert_eq!(self.first_end, Some(self.ended()), "{}", self.story());
        assert!(self.air.is_empty());
        assert!(!self.bank.clone().account(self.scan).end(&mut vec![]));
        assert_eq!((self.bank.drawn(), self.bank.taken()), (0, 0), "{}", self.story());
        assert_eq!(self.owner.counts(), Counts::default(), "{}", self.story());
    }

    fn expect(&self, rows: &[(u32, u64)], end: Ended) {
        self.settled();
        assert_eq!(self.ended(), end, "{}", self.story());
        assert_eq!(self.rows(), rows, "{}", self.story());
        assert!(self.delivered.windows(2).all(|pair| pair[0].at < pair[1].at));
    }

    fn ask(&mut self, worker: usize, tag: u32) {
        assert_eq!(self.step(worker), Saw::Packet(vec![tag]), "{}", self.story());
    }

    fn read(&mut self, worker: usize, expected: Span) {
        assert_eq!(self.step(worker), Saw::Reads(vec![expected]), "{}", self.story());
    }

    fn launch(&mut self, total: usize) {
        while self.air.len() < total {
            assert!(matches!(self.step(0), Saw::Reads(_)), "{}", self.story());
        }
        assert_eq!(self.air.len(), total);
    }
}
