//! Two scripts, one bank. Move the bank to whichever script is about to step.
//! The inactive World has a placeholder bank. Its owner and charges never move.
use super::*;

pub struct Pair {
    pub scans: [World; 2],
    active: usize,
}

impl Pair {
    pub fn new(mut first: World, mut second: World) -> Self {
        assert!(first.trace.is_empty() && second.trace.is_empty());
        second.scan = first.bank.open();
        second.base = first.workers.len() as u64;
        Self { scans: [first, second], active: 0 }
    }

    pub fn bank(&self) -> &Bank {
        &self.scans[self.active].bank
    }

    fn select(&mut self, index: usize) {
        if self.active != index {
            let [a, b] = &mut self.scans;
            std::mem::swap(&mut a.bank, &mut b.bank);
            self.active = index;
        }
    }

    pub fn apply(&mut self, index: usize, event: Event) -> Saw {
        self.select(index);
        let saw = self.scans[index].apply(event);
        let current = &mut self.scans[index];
        let foreign = std::mem::take(&mut current.foreign);
        let drawn = current.bank.drawn() - current.external;
        let flights = current.air.len();
        let other = &mut self.scans[1 - index];
        other.peer_flights = flights;
        other.external = drawn;
        for Who(who) in foreign {
            let worker = (who - other.base) as usize;
            if matches!(other.workers[worker].0, Doing::Asleep(_)) {
                other.workers[worker].0 = Doing::Free;
            }
        }
        self.select(1 - index);
        self.scans[1 - index].check();
        saw
    }

    pub fn check_end(&mut self, index: usize) -> &World {
        self.select(index);
        self.scans[index].check();
        assert_eq!(self.bank().drawn(), 0);
        assert_eq!(self.bank().taken(), 0);
        &self.scans[index]
    }
}
