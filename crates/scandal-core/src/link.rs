//! Since the host pulls a read when it can start, waiting and service
//! have the same interval. Halve the sums once per completed wave.

use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::{Mutex, atomic::AtomicU64};
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::{Mutex, atomic::AtomicU64};

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Estimate {
    pub latency_ns: u64,
    pub bytes_per_s: u64,
}

impl Estimate {
    /// An NVMe disk in the same machine.
    pub const LOCAL_DISK: Self = Self {
        latency_ns: 100_000,
        bytes_per_s: 3_000_000_000,
    };
    /// An object store in the same region.
    pub const OBJECT_STORE: Self = Self {
        latency_ns: 30_000_000,
        bytes_per_s: 1_000_000_000,
    };

    /// Estimated elapsed nanoseconds. Only work already queued can hide
    /// a dependent read. Independent reads share a trip.
    pub fn cost_ns(self, bytes: f64, trips: f64, queued: u64, cpu_ns: f64) -> f64 {
        let each = 1e9 / self.bytes_per_s.max(1) as f64;
        let wait = (self.latency_ns as f64 - queued as f64 * each).max(0.);
        cpu_ns + bytes * each + trips * wait
    }

    pub fn round_trip_bytes(self) -> u64 {
        let bytes = u128::from(self.latency_ns) * u128::from(self.bytes_per_s) / 1_000_000_000;
        u64::try_from(bytes).unwrap_or(u64::MAX)
    }
}

/// Units of work and the time each took: how much of that every unit costs
/// again, and how much is for having begun.
#[derive(Clone, Copy, Default, Debug)]
struct Work {
    n: f64,
    size: f64,
    ns: f64,
    squares: f64,
    products: f64,
}

impl Work {
    fn add(&mut self, size: u64, ns: u64) {
        // Centred sums. A constant input has exactly zero deviation,
        // including across changes in the weight of previous waves.
        let dx = size as f64 - self.size;
        let dy = ns as f64 - self.ns;
        let old = self.n;
        self.n += 1.;
        self.size += dx / self.n;
        self.ns += dy / self.n;
        self.squares += dx * dx * (old / self.n);
        self.products += dx * dy * (old / self.n);
    }

    fn halve(&mut self) {
        self.n /= 2.;
        self.squares /= 2.;
        self.products /= 2.;
    }

    // The normal equation for a transfer speed v is v * Sxy = Sxx.
    // Fit it together with a weak pair at zero and twice the mean size.
    // Scale the host line to the measured mean duration, preserving its
    // wait/transfer ratio. The pair ages one wave at a time. Without
    // covariation the measurements tell us only the level.
    fn link(&self, prior: Estimate, weight: f64) -> (f64, f64) {
        let speed = (self.size + prior.round_trip_bytes() as f64) / self.ns;
        let xx = self.size * self.size * weight;
        let xy = xx / speed;
        let each = ((self.products + xy) / (self.squares + xx)).clamp(0., self.ns / self.size);
        // Solve for speed directly, never by inverting a small fitted
        // price. Scale both equations before squaring their coefficients.
        let norm = self.products.hypot(xy);
        let rate = ((self.products / norm) * self.squares + (xy / norm) * xx) / norm;
        ((self.ns - each * self.size).max(0.), rate)
    }
}

#[derive(Default)]
struct Totals {
    elapsed_ns: u64,
    quickest: u64,
    peak: f64,
    reads: Work,
    weight: f64,
    /// Time with a read under way: the closed intervals, and the last one with the end of that before it.
    busy: f64,
    from: u64,
    to: u64,
    before: u64,
    /// A read that began after this ends the wave.
    wave: u64,
}

/// Landings share the sums. Whoever decides reads what the last one made of them,
/// and may see a part of the one after it.
#[derive(Default)]
pub struct Link {
    prior: Estimate,
    #[expect(
        clippy::disallowed_types,
        reason = "Use the same lock and poison recovery as the Loom model."
    )]
    totals: Mutex<Totals>,
    // Setup, mean size, busy throughput, duration, speed, delivery and service.
    told: [AtomicU64; 7],
    out: AtomicU64,
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "Convert continuous rate estimates to whole bytes and nanoseconds. The flight count is bounded by the host."
)]
impl Link {
    /// What the host expects, until the first read has landed.
    pub fn new(prior: Estimate) -> Self {
        Self {
            prior,
            ..Self::default()
        }
    }

    pub fn flying(&self) -> usize {
        self.out.load(Acquire) as usize
    }

    pub fn issue(&self) {
        self.out.fetch_add(1, Release);
    }

    /// A read of [`Self::issue`] is no longer out, however it ended.
    pub fn settle(&self) {
        self.out.fetch_sub(1, Release);
    }

    /// Sum of flight durations. Unlike the throughput estimate this retains
    /// past waves and counts simultaneous transfers separately.
    pub fn elapsed_ns(&self) -> u64 {
        self.totals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .elapsed_ns
    }

    pub fn land(&self, bytes: u64, started: u64, landed: u64) {
        if landed <= started {
            return;
        }
        let mut t = self.totals.lock().unwrap_or_else(|e| e.into_inner());
        t.elapsed_ns = t.elapsed_ns.saturating_add(landed - started);
        if bytes == 0 {
            return;
        }
        if started >= t.wave {
            // Stop ageing when the weight reaches the precision of a unit observation.
            t.weight = (if t.reads.n == 0. { 0.5 } else { t.weight / 2. }).max(f64::EPSILON);
            t.reads.halve();
            t.busy /= 2.;
            t.wave = t.to.max(landed);
            // A lone reader can refresh the service floor without
            // mistaking a longer queue for a slower device.
            if self.flying() <= 1 && t.quickest != 0 {
                t.quickest = t.quickest.midpoint(landed - started);
            }
        }
        t.reads.add(bytes, landed - started);
        t.peak = t.peak.max(bytes as f64 / (landed - started) as f64);
        t.quickest = match t.quickest {
            0 => landed - started,
            best => best.min(landed - started),
        };
        // Reads that overlap use the time once.
        if started > t.to {
            (t.before, t.from) = (t.to, started);
            t.busy += (landed - started) as f64;
        } else {
            t.busy += landed.saturating_sub(t.to) as f64;
            let from = started.max(t.before);
            if from < t.from {
                t.busy += (t.from - from) as f64;
                t.from = from;
            }
        }
        t.to = t.to.max(landed);
        let (begun, rate) = t.reads.link(self.prior, t.weight);
        let drain = t.reads.size * t.reads.n / t.busy;
        // Overlapping transfers expose setup once. Subtract at most
        // one fitted wait from busy time. Never count a transfer as
        // faster than all completed samples running in parallel.
        let shared = begun.min(self.prior.latency_ns as f64);
        let transfer = (t.busy - shared).max(t.reads.size / rate.max(drain));
        let delivery = t.reads.size * t.reads.n / transfer;
        let service = t.quickest as f64;
        // A fit through nearly equal durations can give an arbitrarily
        // high speed. Even discounting setup on every stream, only the
        // shortest service interval could have been all setup.
        let ceiling = drain * t.reads.ns / (t.reads.ns - service.min(begun));
        for (told, now) in self.told.iter().zip([
            begun,
            t.reads.size,
            drain,
            t.reads.ns,
            rate.max(drain),
            delivery.max(rate).min(ceiling),
            if t.reads.n == 1. {
                f64::INFINITY
            } else {
                // A small description can set the time floor. A mean
                // request also needs at least its bytes at peak speed.
                service.max(t.reads.size / t.peak)
            },
        ]) {
            told.store(now.to_bits(), Relaxed);
        }
    }

    fn told(&self, i: usize) -> f64 {
        f64::from_bits(self.told[i].load(Relaxed))
    }

    /// A wave shares one startup among the reads that can overlap.
    /// At full depth each additional request occupies the same share.
    pub fn gap(&self, depth: usize) -> u64 {
        self.capacity().round_trip_bytes() / depth.max(1) as u64
    }

    /// All active transfers share the available bandwidth.
    pub fn depth(&self, pulls: usize) -> usize {
        let overlap = (self.told(3) * self.told(2) / self.told(1)).round() as usize;
        overlap.max(self.flying().saturating_add(pulls))
    }

    /// Completions in one uncongested service interval. Excess time in
    /// the host queue must not increase demand for more readers.
    pub fn parallel(&self) -> usize {
        let service = self.told(6);
        if service == 0. {
            return usize::MAX;
        }
        (service * self.told(2) / self.told(1)).ceil() as usize
    }

    /// Transfer capacity observed across streams. Only landings can
    /// increase it. Individual reads still pay the fitted wire price.
    pub fn capacity(&self) -> Estimate {
        let mut link = self.estimate();
        if self.told(5) > 0. {
            link.bytes_per_s = (self.told(5) * 1e9).round() as u64;
            link.latency_ns = link.latency_ns.min(self.told(6) as u64);
        }
        link
    }

    /// Mean bytes in the same sample as the issue-to-landing time.
    pub fn mean_bytes(&self) -> f64 {
        self.told(1)
    }

    /// Average time from issue to landing.
    pub fn mean_ns(&self) -> u64 {
        if self.told(2) > 0. {
            self.told(3) as u64
        } else {
            self.prior.latency_ns
        }
    }

    /// Bytes in a second while reads are under way, at the depth they have now.
    pub fn drain(&self) -> u64 {
        (self.told(2) * 1e9) as u64
    }

    /// What a read costs before its first byte, and what the device can bring: at least what
    /// all reads bring together, and what one reader sees once its bytes come.
    pub fn estimate(&self) -> Estimate {
        let rate = self.told(4);
        if rate == 0. {
            return self.prior;
        }
        Estimate {
            latency_ns: self.told(0).round() as u64,
            bytes_per_s: (rate * 1e9).round() as u64,
        }
    }
}

#[cfg(all(test, not(scandal_loom)))]
mod tests {
    use super::*;

    const LOCAL: Estimate = Estimate::LOCAL_DISK;
    const STORE: Estimate = Estimate::OBJECT_STORE;

    #[test]
    fn gap_minimizes_work_over_all_partitions_of_one_object() {
        // Compare exact costs in byte-nanoseconds with the depth factored out.
        for depth in [1, 4, 17, 256] {
            let link = Link::new(STORE);
            let gap = link.gap(depth);
            for stride in [1, gap, gap + 1, 1_000_000] {
                let starts = [0, 2, stride, 2 * stride, 2 * stride + gap, 30_000_000];
                let mut spans = starts.map(|s| s..s + 1 + s % 7);
                spans.sort_by_key(|r| r.start);
                let price = |mask: Option<usize>| {
                    let mut end = 0;
                    let mut work = 0u128;
                    for (i, r) in spans.iter().enumerate() {
                        if i == 0
                            || mask.map_or_else(
                                || r.start.saturating_sub(end) > gap,
                                |m| m & (1 << (i - 1)) != 0,
                            )
                        {
                            work += u128::from(STORE.latency_ns) * u128::from(STORE.bytes_per_s);
                            end = r.start;
                        }
                        work +=
                            u128::from(r.end.saturating_sub(end)) * 1_000_000_000 * depth as u128;
                        end = end.max(r.end);
                    }
                    work
                };
                let best = (0..1 << (spans.len() - 1)).map(|m| price(Some(m))).min();
                assert_eq!(Some(price(None)), best);
            }
        }
    }

    // One reader at a time, with a delay that varies by 2%.
    fn serial(link: &Link, now: &mut u64, truth: Estimate) {
        let mut seed = 23u64;
        for _ in 0..16 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let bytes = (1 + (seed >> 32) % 32) << 16;
            let start = *now;
            *now += truth.latency_ns * (980 + (seed >> 40) % 41) / 1000
                + bytes * 1_000_000_000 / truth.bytes_per_s;
            link.land(bytes, start, *now);
        }
    }

    // Whatever the host expected or an earlier device did, 10 times too much or too little.
    #[test]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "This test perturbs the integral estimate by a floating point factor."
    )]
    fn a_few_reads_replace_what_was_believed() {
        for truth in [LOCAL, STORE] {
            for wrong in [0.1, 1., 10.] {
                let other = Estimate {
                    latency_ns: (truth.latency_ns as f64 * wrong) as u64,
                    bytes_per_s: (truth.bytes_per_s as f64 / wrong) as u64,
                };
                let (link, mut now) = (Link::new(other), 0);
                link.land(4 << 20, 3, 3);
                link.land(0, 0, 9_000_000);
                assert_eq!(link.estimate(), other);
                serial(&link, &mut now, other);
                serial(&link, &mut now, truth);
                let trip =
                    link.estimate().round_trip_bytes() as f64 / truth.round_trip_bytes() as f64;
                assert!(
                    (0.7..1.4).contains(&trip),
                    "{truth:?} after {other:?}: {:?}",
                    link.estimate()
                );
            }
        }
    }

    #[test]
    fn delivery_grows_only_after_concurrent_transfers_land() {
        let link = Link::new(STORE);
        let initial = STORE.round_trip_bytes();
        for _ in 0..8 {
            link.issue();
        }
        assert_eq!(link.capacity().round_trip_bytes(), initial);
        let serial = Link::new(STORE);
        for n in 1..=8 {
            serial.land(1_000_000, 0, STORE.latency_ns + n * 1_000_000);
            assert_eq!(serial.capacity().bytes_per_s, STORE.bytes_per_s);
            link.land(1_000_000, 0, STORE.latency_ns + 1_000_000);
            link.settle();
            assert!(link.capacity().round_trip_bytes().abs_diff(initial * n) < n + 1);
        }
    }

    #[test]
    fn a_serial_queue_cannot_multiply_the_available_slots() {
        let link = Link::new(STORE);
        let bytes = STORE.round_trip_bytes();
        let varied = Link::new(STORE);
        for n in 1..=64 {
            link.land(bytes, 0, (n + 1) * STORE.latency_ns);
            varied.land(bytes + n, 0, (n + 1) * STORE.latency_ns);
        }
        // One wait and one transfer fit in the first service interval.
        // The other reads queue behind a single wire.
        assert!(link.depth(0) > 16);
        assert_eq!(link.parallel(), 2);
        assert_eq!(varied.parallel(), 2);
        assert!(link.capacity().latency_ns <= 2 * STORE.latency_ns);
        assert_eq!(link.capacity().bytes_per_s, STORE.bytes_per_s);
    }

    #[test]
    fn continuously_refilled_streams_do_not_divide_the_rate() {
        for streams in [2, 8, 32] {
            let link = Link::default();
            let mut available = vec![0; streams];
            let mut end = 0;
            for i in 0..512 {
                let issued = available[i % streams];
                end = end.max(issued + STORE.latency_ns) + 2_000_000;
                available[i % streams] = end;
                link.land(2_000_000, issued, end);
            }
            // All bytes over all the time, latency included if there are too few readers to hide it.
            let wave = (STORE.latency_ns + 2_000_000).max(streams as u64 * 2_000_000);
            let rate = streams as u64 * 2_000_000 * 1_000_000_000 / wave;
            assert!(
                link.drain().abs_diff(rate) < rate / 20,
                "{streams}: {} for {rate}",
                link.drain()
            );
        }
    }

    #[test]
    fn overlapping_reads_use_the_time_once_and_idle_time_is_none() {
        let link = Link::default();
        for (start, end) in [(0, 10), (0, 10), (5, 20), (100, 110), (15, 120), (102, 130)] {
            link.land(1000, start, end);
        }
        assert_eq!(link.elapsed_ns(), 10 + 10 + 15 + 10 + 105 + 28);
        // Busy from 0 to 130. The sums halved at 5, which began a wave, and at 100.
        let t = link.totals.lock().unwrap();
        assert_eq!((t.from, t.to, t.before), (20, 130, 20));
    }

    #[test]
    fn faster_large_reads_leave_only_the_observed_throughput() {
        let link = Link::new(STORE);
        link.land(2000, 0, 1000);
        link.land(1000, 0, 2000);
        assert_eq!(link.estimate().bytes_per_s, 1_500_000_000);
        assert_eq!(link.mean_bytes(), 1500.);
        assert_eq!(link.estimate().round_trip_bytes(), 2250);
    }

    #[test]
    fn equal_durations_and_constant_sizes_have_no_roundoff_spread() {
        let t = (1 << 27) + 1;
        let link = Link::new(STORE);
        link.land((1 << 25) + 3, 0, t);
        link.land((1 << 26) + 3, 1, t + 1);
        let expected = link.drain();
        assert!(link.estimate().bytes_per_s.abs_diff(expected) <= 1);
        assert!(link.estimate().round_trip_bytes() < u64::MAX);
    }

    #[test]
    fn one_size_moves_the_level_and_keeps_the_split() {
        let link = Link::new(STORE);
        for i in 0..4096 {
            let start = i * 40_000_000;
            link.land(16_384, start, start + 30_000_000 + i % 2);
            assert!(link.gap(1).abs_diff(STORE.round_trip_bytes()) < 20_000);
            assert!(link.estimate().latency_ns.abs_diff(30_000_000) < 20_000);
            assert!(link.estimate().bytes_per_s.abs_diff(STORE.bytes_per_s) < 1_000_000);
        }
    }

    #[test]
    fn different_sizes_displace_the_prior() {
        for (time, speed) in [
            (STORE.latency_ns / 10, STORE.bytes_per_s / 10),
            (STORE.latency_ns * 10, STORE.bytes_per_s * 10),
        ] {
            let link = Link::new(Estimate {
                latency_ns: time,
                bytes_per_s: speed,
            });
            for i in 0..12 {
                let bytes = if i % 2 == 0 { 16_384 } else { 1 << 20 };
                let start = i * 40_000_000;
                link.land(bytes, start, start + STORE.latency_ns + bytes);
            }
            assert!(link.estimate().latency_ns.abs_diff(STORE.latency_ns) < STORE.latency_ns / 100);
            assert!(
                link.estimate().bytes_per_s.abs_diff(STORE.bytes_per_s) < STORE.bytes_per_s / 100
            );
        }
    }
}

#[cfg(all(test, scandal_loom, feature = "loom"))]
#[test]
fn loom_landing() {
    loom::model(|| {
        let prior = Estimate {
            latency_ns: 500,
            bytes_per_s: 1_000_000_000,
        };
        let link = loom::sync::Arc::new(Link::new(prior));
        for i in 0..3 {
            link.land(1_000_000, i * 2_000_000, i * 2_000_000 + 1_100_000);
        }
        let other = link.clone();
        let worker = loom::thread::spawn(move || other.land(1_000_000, 6_000_000, 7_100_000));
        assert_eq!(link.drain(), 1_000_000_000_000_000 / 1_100_000);
        worker.join().unwrap();
        assert_eq!(link.drain(), 1_000_000_000_000_000 / 1_100_000);
    });
}
