//! Since the host pulls a read when it can start, waiting and service
//! have the same interval. Halve the sums once per completed wave.

use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex, atomic::AtomicU64};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex, atomic::AtomicU64};

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Estimate {
    pub latency_ns: u64,
    pub bytes_per_s: u64,
}

impl Estimate {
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
pub struct Work {
    n: f64,
    size: f64,
    ns: f64,
    squares: f64,
    products: f64,
}

impl Work {
    pub fn add(&mut self, size: u64, ns: u64) {
        let (size, ns) = (size as f64, ns as f64);
        self.n += 1.;
        self.size += size;
        self.ns += ns;
        self.squares += size * size;
        self.products += size * ns;
    }

    fn halve(&mut self) {
        for sum in [
            &mut self.n,
            &mut self.size,
            &mut self.ns,
            &mut self.squares,
            &mut self.products,
        ] {
            *sum /= 2.;
        }
    }

    /// For each thing, whatever it is for.
    pub fn rate(&self) -> Option<f64> {
        (self.size > 0.).then(|| self.ns / self.size)
    }

    /// For each piece and for each thing in it, by least squares. While all pieces
    /// were as large as each other nothing is known to be for having begun.
    pub fn price(&self) -> Option<(f64, f64)> {
        let most = self.rate()?;
        let spread = self.n * self.squares - self.size * self.size;
        let each = if spread > 0. {
            ((self.n * self.products - self.size * self.ns) / spread).clamp(0., most)
        } else {
            most
        };
        Some(((self.ns - each * self.size) / self.n, each))
    }
}

#[derive(Default)]
struct Totals {
    reads: Work,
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
    // Bits of the price of a read, bytes and bytes for each ns while busy, and the mean wait.
    told: [AtomicU64; 5],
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

    pub fn land(&self, bytes: u64, started: u64, landed: u64) {
        if bytes == 0 || landed <= started {
            return;
        }
        let mut t = self.totals.lock().unwrap_or_else(|e| e.into_inner());
        if started >= t.wave {
            t.reads.halve();
            t.busy /= 2.;
            t.wave = t.to.max(landed);
        }
        t.reads.add(bytes, landed - started);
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
        let Some((begun, each)) = t.reads.price() else {
            unreachable!("a nonempty read was just recorded")
        };
        for (told, now) in self.told.iter().zip([
            begun,
            each,
            t.reads.size / t.reads.n,
            t.reads.size / t.busy,
            t.reads.ns / t.reads.n,
        ]) {
            told.store(now.to_bits(), Relaxed);
        }
    }

    fn told(&self, i: usize) -> f64 {
        f64::from_bits(self.told[i].load(Relaxed))
    }

    /// ns of a reader for a read, and for each byte of it. None before the first landing.
    pub fn price(&self) -> Option<(f64, f64)> {
        (self.told(3) > 0.).then(|| (self.told(0), self.told(1)))
    }

    /// Bytes that are worth reading to save a read, never more than reads have had so far.
    pub fn gap(&self) -> u64 {
        (self.told(0) / self.told(1)).min(self.told(2)) as u64
    }

    /// Average time from issue to landing.
    pub fn mean_ns(&self) -> u64 {
        if self.told(3) > 0. {
            self.told(4) as u64
        } else {
            self.prior.latency_ns
        }
    }

    /// Bytes in a second while reads are under way, at the depth they have now.
    pub fn drain(&self) -> u64 {
        (self.told(3) * 1e9) as u64
    }

    /// What a read costs before its first byte, and what the device can bring: at least what
    /// all reads bring together, and what one reader sees once its bytes come.
    pub fn estimate(&self) -> Estimate {
        let drain = self.told(3);
        if drain == 0. {
            return self.prior;
        }
        // When larger reads were no slower, the fit cannot identify a
        // transfer rate. We still observed throughput across busy intervals.
        let each = self.told(1);
        let rate = if each > 0. {
            drain.max(1. / each)
        } else {
            drain
        };
        Estimate {
            latency_ns: self.told(0).round() as u64,
            bytes_per_s: (rate * 1e9).round() as u64,
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    const LOCAL: Estimate = Estimate {
        latency_ns: 100_000,
        bytes_per_s: 3_000_000_000,
    };
    const STORE: Estimate = Estimate {
        latency_ns: 30_000_000,
        bytes_per_s: 1_000_000_000,
    };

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
        assert_eq!(link.estimate().round_trip_bytes(), 2250);
    }

    #[test]
    fn equal_sizes_leave_gaps_open() {
        let mut work = Work::default();
        for _ in 0..5 {
            work.add(100, 700)
        }
        assert_eq!(work.price(), Some((0., 7.)));
        work.add(200, 800);
        assert_eq!(work.price(), Some((600., 1.)));
    }
}

#[cfg(all(test, loom, feature = "loom"))]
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
/// One term of the expected cost of finishing a plan. A dependent
/// wave is needed only for bytes still outstanding in this step.
/// Later independent work is priced at the link's drain rate.
#[derive(Clone, Copy, Default, Debug)]
pub struct Remaining {
    pub bytes: f64,
    pub cpu_ns: f64,
    pub later: f64,
}

impl Remaining {
    pub fn cost(self, link: Estimate, queued: u64) -> f64 {
        link.cost_ns(self.bytes + self.later, f64::from(self.bytes > 0.), queued, self.cpu_ns)
    }

    /// Change in cost on success, and what remains to pay on failure.
    /// Any inputs the step buys stay bought in both outcomes.
    pub fn replace(self, link: Estimate, queued: u64, step: Self, bought: f64) -> (f64, f64) {
        let after = Self { bytes: (self.bytes - bought).max(0.), ..self };
        (step.cost(link, queued) - self.cost(link, queued), after.cost(link, queued))
    }

    pub fn saving(self, link: Estimate, queued: u64, step: Self, bought: f64, resolved: f64) -> f64 {
        let (change, residual) = self.replace(link, queued, step, bought);
        -change - (1. - resolved) * residual
    }
}

#[cfg(test)]
mod finish_tests {
    use super::*;

    #[test]
    fn a_miss_keeps_the_exact_suffix_and_only_missing_bytes_wait() {
        let link = Estimate { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 };
        let work = |bytes| Remaining { bytes, ..Default::default() };
        let exact = work(10_000_000.);
        let map = work(16_000.);
        assert_eq!(exact.saving(link, 0, map, 0., 1.), 9_984_000.);
        assert_eq!(exact.saving(link, 0, map, 0., 0.), -30_016_000.);
        assert_eq!(exact.saving(link, 0, map, 16_000., 0.5), -10_008_000.);
        let disk = Estimate { latency_ns: 100_000, ..link };
        let gain = exact.saving(disk, 0, work(1000.), 0., 0.8);
        // Exact A leaves B on 1% of rows, whether or not the map hits.
        let suffix = 0.01 * 500_000_000.;
        let finish = exact.cost(disk, 0) + suffix;
        let after = 101_000. + 0.2 * exact.cost(disk, 0) + suffix;
        assert!((gain - (finish - after)).abs() < 1e-6);
        assert!(work(100.).saving(link, 0, exact, 0., 1.) < 0.);
    }

    #[test]
    fn a_footer_samples_the_link_before_a_serial_choice() {
        let link = Link::new(Estimate { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 });
        link.land(16_384, 1, 30_016_001);
        let measured = link.estimate();
        let data = Remaining { bytes: 10_000_000., ..Default::default() };
        let index = Remaining { bytes: 16_384., ..Default::default() };
        assert!(data.saving(measured, 0, index, 0., 1.) > 0.);
        assert_eq!(data.saving(measured, 0, Remaining::default(), 0., 1.), data.cost(measured, 0));
    }
}
