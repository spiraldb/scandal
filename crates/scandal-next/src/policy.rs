//! Every constant and the lookahead target.

use crate::scan::Lookahead;

/// Widest gap one read may bridge, and only while the gaps stay below the useful bytes. Bridging saves
/// a read, so it may not cost more than a round trip is worth either.
pub const MAX_GAP: u64 = 64 << 10;
/// Coalescing stops here. A single need may be larger.
pub const MAX_READ: u64 = 8 << 20;
/// Group adjacent legal cuts into leaves before scheduling.
pub const RUN_BYTES: u64 = 16 << 10;
/// A batch ends at the last leaf boundary within these, or at the first one. The bytes are its share
/// of the leaves it covers, and at least one leaf of each column fits.
pub const BATCH_ROWS: u64 = 32 << 10;
pub const BATCH_BYTES: usize = 4 << 20;
/// The byte bound is a worker's share of the lookahead target, but not less than this.
pub const MIN_BATCH_BYTES: usize = 256 << 10;
/// Batches one exploring step may cut, and small regions that it may join into one.
pub const REGION_BATCHES: usize = 8;
pub const STEP_REGIONS: usize = 64;
/// A leaf is divided between batches if each gets at least this many candidates, or [`BATCH_BYTES`].
/// Its bytes are read and opened once. Smaller parts cost more, because decoding has to skip what
/// comes before them.
pub const SPLIT_ROWS: u64 = 64 << 10;
/// Cells looked at in one attempt to make room.
pub const EVICT_LOOKS: usize = 16;
/// Bytes read that a worker is expected to open and decode in a nanosecond, before any have been.
/// Compressed Parquet columns take 0.1 to 0.4.
pub const CONSUMPTION: f64 = 0.3;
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
/// Give overlapping transfers one region to reveal the rate before replacing the preset.
pub const WARMUP_BYTES: u64 = MIN_BATCH_BYTES as u64 * REGION_BATCHES as u64;
/// Round trips of data to keep on the way.
pub const GAIN: f64 = 2.0;

/// Whether to read now what is needed only if rows survive. `useful` is the share of such bytes that
/// turned out to be needed. Waiting costs a round trip, worth `round_trip` bytes. Reading costs the
/// share that is not needed.
pub fn speculate(useful: f64, round_trip: usize, bytes: usize) -> bool {
    useful * round_trip as f64 >= (1.0 - useful) * bytes as f64
}

/// What has been measured so far, or the host's estimate. Rates are bytes per nanosecond.
#[derive(Clone, Copy)]
pub struct Link {
    /// Of all workers, while busy.
    pub consumption: f64,
    /// Recent peak delivery rate.
    pub bandwidth: f64,
    /// Smoothed delay after subtracting transfer and bounding queueing.
    pub latency: u64,
}

impl Link {
    fn rate(&self) -> f64 { self.consumption.min(self.bandwidth) }

    /// Bytes the scan could have received and consumed in one round trip.
    pub fn round_trip(&self) -> f64 { if self.latency == 0 { 0.0 } else { self.rate() * self.latency as f64 } }
}

/// Peak rate over two blocks of four rounds. A read issued since the last
/// boundary ends the round even if the queue never drains.
#[derive(Default)]
pub struct Estimator {
    last: u64,
    round: u64,
    rounds: u8,
    previous: f64,
    current: f64,
    shortest: Option<(u64, u32)>,
    mean: f64,
}

impl Estimator {
    pub fn observe(&mut self, issued: u64, now: u64, bytes: u32) -> (f64, u64) {
        if issued >= self.round {
            self.round = now;
            self.rounds = (self.rounds + 1) % 4;
            if self.rounds == 0 { self.previous = std::mem::take(&mut self.current); }
        }
        // Only count time this read was outstanding. A gap before issue belongs
        // to the host. With overlapping reads the last delivery starts the interval.
        let busy = now.saturating_sub(issued.max(self.last));
        self.last = self.last.max(now);
        let elapsed = now.saturating_sub(issued);
        let interval = if busy == 0 { elapsed } else { busy };
        self.current = self.current.max(f64::from(bytes) / interval.max(1) as f64);
        let rate = self.current.max(self.previous);

        // For jitter from half to 1.5 times the mean, the fastest delay bounds
        // the mean at twice that delay and a single sample at three times it.
        // Attribute the excess to queueing or stragglers.
        let shortest = self.shortest.get_or_insert((elapsed, bytes));
        *shortest = (*shortest).min((elapsed, bytes));
        let delay = |time: u64, size| time.saturating_sub((f64::from(size) / rate).round() as u64) as f64;
        let low = delay(shortest.0, shortest.1);
        if low == 0.0 { return (rate, shortest.0); }
        let sample = delay(elapsed, bytes).min(3.0 * low);
        self.mean = if self.mean == 0.0 { low } else { ((63.0 * self.mean + sample) / 64.0).min(2.0 * low) };
        (rate, self.mean as u64)
    }
}

/// The byte target: one region per worker, and a few round trips of what the link delivers, so it grows
/// for as long as reading further ahead brings more.
pub struct Window {
    lookahead: Lookahead,
    memory: usize,
    /// Bytes of a typical batch, and of the first one. Later ones follow the target, so they cannot
    /// define it.
    region: Option<usize>,
    first: usize,
}

impl Window {
    pub fn new(lookahead: Lookahead, memory: usize) -> Self {
        Self { lookahead, memory, region: None, first: MIN_BATCH_BYTES }
    }

    /// What an exploring task is expected to yield.
    pub fn region(&self) -> usize { self.region.unwrap_or(MIN_BATCH_BYTES).max(1) }

    pub fn target(&self, link: &Link, workers: usize) -> usize {
        if let Lookahead::Fixed(bytes) = self.lookahead { return bytes; }
        // Allow for workers the link can feed, with at least one batch plus a refill.
        let batch = self.first.max(MIN_BATCH_BYTES) as f64;
        let fed = workers as f64 * link.rate() / link.consumption;
        let target = (link.round_trip() * GAIN + batch * fed).max(batch + link.round_trip());
        (target as usize).min(self.memory)
    }

    pub fn batch_bytes(&self, link: &Link, workers: usize) -> usize {
        match (self.lookahead, self.region) {
            (Lookahead::Adaptive, None) => MIN_BATCH_BYTES,
            _ => (self.target(link, workers) / workers).clamp(MIN_BATCH_BYTES, BATCH_BYTES),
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

#[test]
fn delivery_excludes_host_gaps_and_forgets_a_fast_pipe() {
    let mut estimator = Estimator::default();
    // Two reads with 100 ns of latency, then 10 ns per transfer.
    estimator.observe(0, 110, 100);
    assert_eq!(estimator.observe(0, 120, 100), (10.0, 100));
    // No overlap, long arbitrary gaps. After the old peak expires the
    // estimate is the isolated delivery rate, including the read latency.
    for i in 1..=8 {
        let issued = i * 1_000_000;
        estimator.observe(issued, issued + 200, 100);
    }
    assert_eq!(estimator.observe(10_000_000, 10_000_200, 100).0, 0.5);
    assert_eq!(estimator.observe(10_000_000, 10_000_300, 100).0, 1.0);
}

#[test]
fn overlapping_reads_track_mean_delay_under_jitter_and_stragglers() {
    let mut estimator = Estimator::default();
    for i in 0..100 {
        let start = i * 2000;
        let delay = if i % 2 == 0 { 50 } else { 150 };
        for j in 1..=4 {
            let (_, mean) = estimator.observe(start, start + delay + j * 10, 100);
            if i >= 90 { assert!((90..=110).contains(&mean), "round {i}, delay {mean}"); }
        }
    }
    // Two outstanding stragglers arrive after the ordinary reads, at 5x and 10x.
    for late in [500, 1000] {
        let (rate, delay) = estimator.observe(198_000, 198_000 + late + 10, 100);
        assert!((900.0..=1100.0).contains(&(rate * delay as f64)));
    }
}
