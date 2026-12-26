//! A device learns across queries. Each sample covers a full wave of
//! deliveries. Individual interarrival times can be zero on a slow store.
use scandal_next_core::stage::Marks;

use super::Transfer;

#[derive(Clone, Copy)]
struct Rate {
    low: f64,
    high: f64,
}

impl Rate {
    fn pair(a: f64, b: f64) -> Self {
        Self { low: a.min(b), high: a.max(b) }
    }

    // Even the slower wave wins by more than the spread at lower depth.
    fn beats(self, other: Self) -> bool {
        self.low > other.high + (other.high - other.low)
    }
}

enum Search {
    Start,
    Growing(Rate),
    Confirm(Rate),
    Shrinking(usize, Rate),
    Steady(Rate),
}

pub(super) struct Depth {
    pub(super) readers: usize,
    limit: usize,
    search: Search,
    first: Option<f64>,
    skip: usize,
    solo: usize,
    end: u64,
    bytes: u64,
    count: usize,
}

impl Depth {
    pub(super) fn new(readers: usize, limit: usize) -> Self {
        assert!((1..=limit).contains(&readers));
        Self {
            readers, limit, search: Search::Start, first: None,
            skip: if readers == 1 { 0 } else { readers },
            end: 0, bytes: 0, count: 0, solo: 0,
        }
    }

    pub(super) fn start_at(&mut self, readers: usize) {
        *self = Self::new(readers, self.limit);
    }

    pub(super) fn land(&mut self, busy: usize, bytes: u64, t: Transfer, queued: u64, service: u64) {
        if busy != self.readers || self.skip > 0 || queued == 0 {
            // Drain the old flights before timing fewer readers. Never
            // charge a gap between submissions to the next busy wave.
            if busy == self.readers { self.skip = self.skip.saturating_sub(1); }
            self.end = if queued == 0 { 0 } else { self.end.max(t.end) };
            self.count = 0;
            self.bytes = 0;
            return
        }
        if t.end <= t.start || bytes == 0 { return }
        if self.count == 0 && self.end == 0 { self.end = t.start; }
        self.bytes = self.bytes.saturating_add(bytes);
        self.count += 1;
        if self.count < self.readers.max(2) || t.end <= self.end { return }

        let rate = self.bytes as f64 / (t.end - self.end) as f64;
        self.count = 0;
        self.bytes = 0;
        self.end = t.end;
        // At the measured drain rate, would the backlog still be here
        // when another reader could land its first bytes?
        let drain = (queued as f64 / rate) as u64;
        let backlog = !Marks::new(1, 0, drain, service, 0).below_low();
        self.compare(rate, backlog);
    }

    fn compare(&mut self, rate: f64, backlog: bool) {
        let n = self.readers;
        let up = n.saturating_mul(2).min(self.limit);
        if !backlog && matches!(self.search, Search::Start | Search::Steady(_)) { return }
        if let Search::Growing(before) = self.search {
            // Keep doubling on a gain closer to linear scaling than to
            // no gain. Otherwise remeasure after the old flights clear.
            if backlog && up > n && rate - before.high > before.high * 2. - rate {
                self.readers = up;
                self.search = Search::Growing(Rate::pair(rate, rate));
            } else {
                self.search = Search::Confirm(before);
            }
            return
        }
        let Some(first) = self.first.take() else {
            self.first = Some(rate);
            return
        };
        let here = Rate::pair(first, rate);
        let grow = match self.search {
            Search::Start => true,
            Search::Growing(_) => unreachable!(),
            Search::Confirm(before) => here.beats(before),
            Search::Shrinking(old, before) if before.beats(here) => {
                self.readers = old;
                self.skip = old;
                self.search = Search::Steady(before);
                return
            }
            Search::Shrinking(..) => false,
            // At one there is no lower depth to test. Additional lanes
            // can appear without changing serial throughput. Retry after
            // each doubling of the number of observations at one.
            Search::Steady(before) if n == 1 && here.high * 2. >= before.low => {
                self.solo = self.solo.saturating_add(1);
                if !self.solo.is_power_of_two() { return }
                true
            }
            // A whole wave gained or lost per two waves. Require both
            // samples to agree before reopening a settled comparison.
            Search::Steady(before) if here.high * 2. < before.low => true,
            Search::Steady(before) if here.low > before.high * 2. => false,
            Search::Steady(_) => return,
        };
        if grow && backlog && up > n {
            self.search = Search::Growing(here);
            self.readers = up;
        } else if n > 1 {
            self.search = Search::Shrinking(n, here);
            self.readers = n.div_ceil(2);
            self.skip = self.readers;
        } else {
            self.search = Search::Steady(here);
        }
    }
}
