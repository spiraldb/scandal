//! Every constant and the lookahead target.

use crate::scan::Lookahead;

/// Widest gap one read may bridge, and only while the gaps stay below the useful bytes.
pub const MAX_GAP: u64 = 64 << 10;
/// Coalescing stops here. A single need may be larger.
pub const MAX_READ: u64 = 8 << 20;
/// A batch ends at the last leaf boundary within these, or at the first one.
pub const BATCH_ROWS: u64 = 32 << 10;
pub const BATCH_BYTES: usize = 4 << 20;
/// The byte bound is a worker's share of the lookahead target, but not less than this.
pub const MIN_BATCH_BYTES: usize = 256 << 10;
/// Batches one exploring step may cut.
pub const REGION_BATCHES: usize = 8;
/// Resolved cells kept for the rest of the scan, beyond those in use.
pub const CELL_BYTES: usize = 64 << 20;
/// Expected rejection of evidence not consulted yet.
pub const PRIOR_REJECTION: f64 = 0.25;
/// Useless consultations in a row before a source is skipped, and the longest skip.
pub const FUTILE: u32 = 4;
pub const MAX_SKIP: u32 = 1024;
/// Until the link is full, lookahead multiplies by this once per round trip.
pub const GROWTH: usize = 2;
/// The link is taken to be full once a round trip raises the delivered bandwidth by less than this.
pub const STILL_RISING: f64 = 1.25;
/// Under a limit, explore until the rows expected to survive exceed what is missing by this.
pub const LIMIT_MARGIN: f64 = 1.25;
/// Round trips of data to keep on the way once the link is known.
pub const GAIN: f64 = 2.0;

/// Whether to read now what is needed only if rows survive. `useful` is the share of such bytes that
/// turned out to be needed. Waiting costs a round trip, worth `round_trip` bytes. Reading costs the
/// share that is not needed.
pub fn speculate(useful: f64, round_trip: usize, bytes: usize) -> bool {
    useful * round_trip as f64 >= (1.0 - useful) * bytes as f64
}

/// What has been measured so far. Rates are bytes per nanosecond.
#[derive(Clone, Copy, Default)]
pub struct Link {
    /// Of all workers, while busy.
    pub consumption: Option<f64>,
    /// Most delivered in the lifetime of any read.
    pub bandwidth: Option<f64>,
    /// Mean over reads issued with little else on the way. Their own transfer is still included.
    pub latency: Option<u64>,
}

impl Link {
    fn rate(&self) -> Option<f64> {
        let bandwidth = self.bandwidth?;
        Some(self.consumption.map_or(bandwidth, |consumption| consumption.min(bandwidth)))
    }

    /// Bytes the scan could have received and consumed in one round trip.
    pub fn round_trip(&self) -> Option<f64> {
        match self.latency? {
            0 => Some(0.0),
            latency => Some(self.rate()? * latency as f64),
        }
    }
}

/// The byte target. It starts at one region per worker, grows until the link is full, and then
/// follows what the link delivers and the workers consume.
pub struct Window {
    lookahead: Lookahead,
    workers: usize,
    memory: usize,
    /// Bytes of a typical region, unknown until the first one is cut.
    region: Option<usize>,
    /// Bytes of the first region. Later ones follow the target, so they cannot define it.
    first: usize,
    /// The target until the link has been full.
    startup: Option<usize>,
    grown_at: u64,
    /// Delivered bandwidth at that time.
    bandwidth: f64,
}

impl Window {
    pub fn new(lookahead: Lookahead, workers: usize, memory: usize) -> Self {
        Self { lookahead, workers: workers.max(1), memory, region: None, first: 1, startup: Some(0), grown_at: 0, bandwidth: 0.0 }
    }

    /// What an exploring task is expected to yield.
    pub fn region(&self) -> usize { self.region.unwrap_or(1).max(1) }

    pub fn target(&self, link: &Link) -> usize {
        let each = self.first.saturating_mul(self.workers);
        let target = match (self.lookahead, self.startup, link.round_trip()) {
            (Lookahead::Fixed(bytes), ..) => return bytes,
            (_, None, Some(round_trip)) => {
                // Workers that the link cannot feed need no region of their own.
                let fed = match (link.rate(), link.consumption) {
                    (Some(rate), Some(consumption)) => rate / consumption,
                    _ => 1.0,
                };
                (round_trip * GAIN + each as f64 * fed) as usize
            }
            (_, startup, _) => each.max(startup.unwrap_or(0)),
        };
        target.min(self.memory)
    }

    pub fn batch_bytes(&self, link: &Link) -> usize {
        match (self.lookahead, self.region) {
            (Lookahead::Adaptive, None) => MIN_BATCH_BYTES,
            _ => (self.target(link) / self.workers).clamp(MIN_BATCH_BYTES, BATCH_BYTES),
        }
    }

    pub fn cut(&mut self, batches: usize, bytes: usize) {
        if batches > 0 {
            let bytes = bytes / batches;
            if self.region.is_none() {
                self.first = bytes.max(1);
            }
            self.region = Some(self.region.map_or(bytes, |region| (region * 7 + bytes) / 8));
        }
    }

    /// The target keeps a worker from exploring. Once a read issued under this target is back,
    /// the target grows, unless the last growth brought no more bandwidth. True if it grew.
    pub fn held_back(&mut self, now: u64, last_issue_seen: Option<u64>, link: &Link) -> bool {
        let (Lookahead::Adaptive, Some(_)) = (self.lookahead, self.startup) else { return false };
        if last_issue_seen.is_none_or(|issued| issued < self.grown_at) {
            return false;
        }
        let bandwidth = link.bandwidth.unwrap_or(0.0);
        if link.latency == Some(0) || bandwidth < self.bandwidth * STILL_RISING {
            self.startup = None;
            return false;
        }
        let from = self.target(link);
        self.startup = Some(from.saturating_mul(GROWTH));
        (self.grown_at, self.bandwidth) = (now, bandwidth);
        self.target(link) > from
    }
}
