//! Compare delivered bytes over whole waves. Individual interarrival
//! times can be zero even on a very slow store.
use super::Transfer;

#[derive(Clone, Copy)]
struct Rate {
    low: f64,
    high: f64,
}

impl Rate {
    fn beats(self, other: Self) -> bool {
        self.low > other.high + (other.high-other.low)
    }
}

enum Search {
    Grow(Option<Rate>),
    Shrink(usize, Rate),
    Hold(Rate),
}

pub(super) struct Depth {
    pub(super) readers: usize,
    limit: usize,
    end: u64,
    bytes: u64,
    count: usize,
    skip: usize,
    first: Option<f64>,
    search: Search,
}

impl Depth {
    pub(super) fn new(readers: usize, limit: usize) -> Self {
        Self { readers, limit, skip: if readers == 1 { 0 } else { readers }, end: 0, bytes: 0, count: 0,
            first: None, search: Search::Grow(None) }
    }

    pub(super) fn start_at(&mut self, readers: usize) {
        assert!((1..=self.limit).contains(&readers));
        *self = Self::new(readers, self.limit);
    }

    pub(super) fn idle(&mut self) {
        self.end = 0;
        self.count = 0;
        self.bytes = 0;
    }

    pub(super) fn land(&mut self, busy: usize, bytes: u64, t: Transfer) {
        if busy != self.readers {
            self.end = t.end;
            return
        }
        if t.end <= t.start || bytes == 0 { return }
        if self.skip != 0 { self.skip -= 1; self.end = t.end; return }
        if self.count == 0 && self.end == 0 { self.end = t.start; }
        self.bytes = self.bytes.saturating_add(bytes);
        self.count += 1;
        let wave = if matches!(self.search, Search::Grow(Some(_))) { self.readers } else { self.readers.max(2) };
        if self.count < wave || t.end <= self.end { return }
        let rate = self.bytes as f64 / (t.end - self.end) as f64;
        self.count = 0;
        self.bytes = 0;
        self.end = t.end;
        let n = self.readers;
        if let Search::Hold(s) = self.search && rate * 2. < s.low { self.search = Search::Grow(Some(Rate {low:rate, high:rate})); self.first = None; self.readers = n.saturating_mul(2).min(self.limit); return }
        let up = n.saturating_mul(2).min(self.limit);
        if let Search::Grow(Some(before)) = self.search {
            // Closer to linear scaling than to no gain. Otherwise let
            // the old flights clear before deciding on the way back.
            if up > n && rate - before.high > before.high * 2. - rate {
                self.search = Search::Grow(Some(Rate { low: rate, high: rate }));
                self.readers = up;
                return
            }
            self.search = Search::Shrink(n, before);
            return
        }
        let Some(first) = self.first.take() else {
            self.first = Some(rate);
            return
        };
        let here = Rate { low: first.min(rate), high: first.max(rate) };
        match self.search {
            Search::Hold(steady) if here.low <= steady.high * 2. && steady.low <= here.high * 2. => return,
            Search::Shrink(old, before) if old == n && up > n && here.low > before.high => {
                self.readers = up;
                self.search = Search::Grow(Some(here));
            }
            Search::Shrink(old, before) if old != n && before.beats(here) => {
                self.readers = old;
                self.skip = old;
                self.search = Search::Hold(before);
            }
            Search::Hold(s) if here.low > s.high => {
                self.search = Search::Shrink(n, here);
                self.readers = n.div_ceil(2);
                self.skip = self.readers;
            }
            Search::Grow(_) | Search::Hold(_) if up > n => {
                self.search = Search::Grow(Some(here));
                self.readers = up;
            }
            _ if n > 1 => {
                self.search = Search::Shrink(n, here);
                self.readers = n.div_ceil(2);
                self.skip = self.readers;
            }
            _ => self.search = Search::Hold(here),
        }
    }
}
