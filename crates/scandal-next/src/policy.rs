//! Every constant and the lookahead target.

use crate::scan::Lookahead;

/// Widest gap one read may bridge, and only while the gaps stay below the useful bytes.
pub const MAX_GAP: u64 = 64 << 10;
/// Coalescing stops here. A single need may be larger.
pub const MAX_READ: u64 = 8 << 20;
/// A batch ends at the last leaf boundary within these, or at the first one. The bytes are its share
/// of the leaves it covers, and at least one leaf of each column fits.
pub const BATCH_ROWS: u64 = 32 << 10;
pub const BATCH_BYTES: usize = 4 << 20;
/// The byte bound is a worker's share of the lookahead target, but not less than this.
pub const MIN_BATCH_BYTES: usize = 256 << 10;
/// Batches one exploring step may cut, and small regions that it may join into one.
pub const REGION_BATCHES: usize = 8;
pub const STEP_REGIONS: usize = 64;
/// Attempts to move a cut through a struct to where no column has to be opened for it.
pub const DIVIDE_LOOKS: usize = 8;
/// A leaf is divided between batches if each gets at least this many candidates, or [`BATCH_BYTES`].
/// Its bytes are read and opened once. Smaller parts cost more, because decoding has to skip what
/// comes before them.
pub const SPLIT_ROWS: u64 = 64 << 10;
/// Cells looked at in one attempt to make room.
pub const EVICT_LOOKS: usize = 16;
/// What a round trip is worth in bytes before anything is known of the link. Between a local disk,
/// where waiting is cheap, and an object store.
pub const UNKNOWN_ROUND_TRIP: usize = 1 << 20;
/// Expected share of the bytes that a format calls likely which turn out to be needed.
pub const LIKELY: f64 = 0.5;
/// Runs looked at to find the one that holds a span. Only runs that overlap make it look twice.
pub const RAISE_LOOKS: usize = 8;
/// Expected rejection of evidence not consulted yet.
pub const PRIOR_REJECTION: f64 = 0.25;
/// Useless consultations in a row before a source is skipped, and the longest skip.
pub const FUTILE: u32 = 4;
pub const MAX_SKIP: u32 = 1024;
/// Share of the time a condition takes that may go into measuring how it would do otherwise.
pub const TRIAL_SHARE: f64 = 1.0 / 32.0;
/// Under a limit, explore until the rows expected to survive exceed what is missing by this.
pub const LIMIT_MARGIN: f64 = 1.25;
/// Round trips of data to keep on the way.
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
    /// Of a read that has the link to itself, without its transfer.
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

/// The byte target. Until the link is known it is one region per worker. Then it is a few round trips
/// of what the link delivers, so it grows for as long as reading further ahead brings more.
pub struct Window {
    lookahead: Lookahead,
    workers: usize,
    memory: usize,
    /// Bytes of a typical batch, and of the first one. Later ones follow the target, so they cannot
    /// define it.
    region: Option<usize>,
    first: usize,
}

impl Window {
    pub fn new(lookahead: Lookahead, workers: usize, memory: usize) -> Self {
        Self { lookahead, workers: workers.max(1), memory, region: None, first: MIN_BATCH_BYTES }
    }

    /// What an exploring task is expected to yield.
    pub fn region(&self) -> usize { self.region.unwrap_or(MIN_BATCH_BYTES).max(1) }

    pub fn target(&self, link: &Link) -> usize {
        let each = self.first.max(MIN_BATCH_BYTES).saturating_mul(self.workers);
        let target = match (self.lookahead, link.round_trip()) {
            (Lookahead::Fixed(bytes), _) => return bytes,
            (_, Some(round_trip)) => {
                let on_the_way = (round_trip * GAIN) as usize;
                match (link.rate(), link.consumption) {
                    // Workers that the link cannot feed need no region of their own.
                    (Some(rate), Some(consumption)) => on_the_way + (each as f64 * rate / consumption) as usize,
                    _ => on_the_way.max(each),
                }
            }
            _ => each,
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
}
