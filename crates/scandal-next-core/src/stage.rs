#[derive(Clone, Copy, Debug)]
pub struct Marks {
    pub cover_ns: u64,
    pub gap_ns: u64,
    pub low_ns: u64,
    pub high_ns: u64,
}

impl Marks {
    /// Stock at the observed drain interval. For issue include flights and use the host's
    /// latency until a wave has landed, then the mean flight. Else pass zero.
    /// Whoever leaves pays for a move, so it stays until the others are short by more.
    pub fn new(stock: u64, workers: usize, gap_ns: u64, flight_ns: u64, move_ns: u64) -> Self {
        let low_ns = gap_ns.saturating_mul(workers as u64).saturating_add(flight_ns);
        Self {
            cover_ns: stock.saturating_mul(gap_ns),
            gap_ns,
            low_ns,
            high_ns: low_ns.saturating_add(move_ns),
        }
    }

    pub fn below_low(self) -> bool {
        self.cover_ns < self.low_ns
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role { Explore, Io, Cpu }


impl Role {
    /// Keep a productive role up to high, otherwise take the largest low deficit.
    pub fn choose(current: Option<Self>, offers: impl IntoIterator<Item=(Self, Option<Marks>)>) -> Option<Self> {
        let mut best = None;
        let mut deficit = 0;
        for (role, marks) in offers {
            let Some(m) = marks else { continue };
            if Some(role) == current && m.cover_ns < m.high_ns { return current; }
            let short = m.low_ns.saturating_sub(m.cover_ns);
            if short > deficit {
                best = Some(role);
                deficit = short;
            }
        }
        best
    }
}
