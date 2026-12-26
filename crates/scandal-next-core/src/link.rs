//! What was done, over the time that somebody was at it.
//!
//! A delivery has two times. From the moment a reader took the read to its
//! landing it occupies the reader. From its issue to its landing is how long
//! its rows wait, which includes the device's queue. All sums halve when a read
//! that began after the last halving lands, so what is told is of the last few
//! waves, however many reads that is.

use std::sync::atomic::Ordering::Relaxed;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::{Mutex, atomic::AtomicU64};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::{Mutex, atomic::AtomicU64};

#[cfg(all(test,feature="counts",not(loom)))]
thread_local! { pub(crate) static FIT_AT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) }; }

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Estimate {
    pub latency_ns: u64,
    pub bytes_per_s: u64,
}

impl Estimate {
    pub fn round_trip_bytes(self) -> u64 {
        let bytes = u128::from(self.latency_ns) * u128::from(self.bytes_per_s) / 1_000_000_000;
        bytes.min(u128::from(u64::MAX)) as u64
    }
}

/// Units of work and the time each took: how much of that every unit costs
/// again, and how much is for having begun.
#[derive(Clone, Copy, Default, Debug)]
pub struct Work { n: f64, size: f64, ns: f64, squares: f64, products: f64 }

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
        for sum in [&mut self.n, &mut self.size, &mut self.ns, &mut self.squares, &mut self.products] { *sum /= 2.; }
    }

    /// For each thing, whatever it is for.
    pub fn rate(&self) -> Option<f64> { (self.size > 0.).then(|| self.ns / self.size) }

    /// For each piece and for each thing in it, by least squares. While all pieces
    /// were as large as each other nothing is known to be for having begun.
    pub fn price(&self) -> Option<(f64, f64)> {
        let most = self.rate()?;
        let spread = self.n * self.squares - self.size * self.size;
        let each = if spread > 0. {
            ((self.n * self.products - self.size * self.ns) / spread).clamp(0., most)
        } else { most };
        Some(((self.ns - each * self.size) / self.n, each))
    }
}

#[derive(Default)]
struct Totals {
    reads: Work,
    waits: f64,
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
    pub(crate) prior: Estimate,
    totals: Mutex<Totals>,
    // Bits of the price of a read, bytes and bytes for each ns while busy, and the mean wait.
    told: [AtomicU64; 5],
    // Reads that are out, and the sum of when they were issued.
    out: [AtomicU64; 2],
}

impl Link {
    /// What the host expects, until the first read has landed.
    pub fn new(prior: Estimate) -> Self { Self { prior, ..Self::default() } }

    pub fn issue(&self, reads: usize, now: u64) {
        self.out[0].fetch_add(reads as u64, Relaxed);
        self.out[1].fetch_add(now.wrapping_mul(reads as u64), Relaxed);
    }

    /// A read of [`Self::issue`] is no longer out, however it ended.
    pub fn settle(&self, issued: u64) {
        self.out[0].fetch_sub(1, Relaxed);
        self.out[1].fetch_sub(issued, Relaxed);
    }

    pub fn land(&self, bytes: u64, issued: u64, started: u64, landed: u64) {
        let started = started.max(issued);
        if bytes == 0 || landed <= started { return }
        let mut t = self.totals.lock().unwrap_or_else(|e| e.into_inner());
        if started >= t.wave {
            t.reads.halve();
            t.waits /= 2.;
            t.busy /= 2.;
            t.wave = t.to.max(landed);
        }
        t.reads.add(bytes, landed - started);
        t.waits += (landed - issued) as f64;
        // Reads that overlap use the time once.
        if started > t.to {
            (t.before, t.from) = (t.to, started);
            t.busy += (landed - started) as f64;
        } else {
            t.busy += landed.saturating_sub(t.to) as f64;
            let from = started.max(t.before);
            if from < t.from { t.busy += (t.from - from) as f64; t.from = from; }
        }
        t.to = t.to.max(landed);
        let (begun, each) = t.reads.price().unwrap();
        for (told, now) in self.told.iter().zip([begun, each, t.reads.size / t.reads.n, t.reads.size / t.busy, t.waits / t.reads.n]) {
            told.store(now.to_bits(), Relaxed);
        }
    }

    fn told(&self, i: usize) -> f64 { f64::from_bits(self.told[i].load(Relaxed)) }

    /// ns of a reader for a read, and for each byte of it. None before the first landing.
    pub fn price(&self) -> Option<(f64, f64)> { (self.told(3) > 0.).then(|| (self.told(0), self.told(1))) }

    /// Bytes that are worth reading to save a read, never more than reads have had so far.
    pub fn gap(&self) -> u64 { (self.told(0) / self.told(1)).min(self.told(2)) as u64 }

    /// From issue to landing. While reads take longer than those before them, as long as they have been out.
    pub fn wait_ns(&self, now: u64) -> u64 {
        let [reads, issued] = self.out.each_ref().map(|n| n.load(Relaxed));
        // An issue between the two loads can make the sum the larger one.
        let age = (now.wrapping_mul(reads).wrapping_sub(issued) as i64).max(0) as u64;
        self.mean_ns().max(age.checked_div(reads).unwrap_or(0))
    }

    pub fn mean_ns(&self) -> u64 {
        if self.told(3) > 0. { self.told(4) as u64 } else { self.prior.latency_ns }
    }

    /// Bytes in a second while reads are under way, at the depth they have now.
    pub fn drain(&self) -> u64 { (self.told(3) * 1e9) as u64 }

    /// What a read costs before its first byte, and what the device can bring: at least what
    /// all reads bring together, and what one reader sees once its bytes come.
    pub fn estimate(&self) -> Estimate {
        #[cfg(all(test,feature="counts",not(loom)))]
        FIT_AT.update(|at| at.or_else(|| Some(crate::lock_count())));
        if self.told(3) == 0. { return self.prior }
        Estimate { latency_ns: self.told(0).round() as u64, bytes_per_s: (self.told(3).max(1. / self.told(1)) * 1e9).round() as u64 }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    const LOCAL: Estimate = Estimate { latency_ns: 100_000, bytes_per_s: 3_000_000_000 };
    const STORE: Estimate = Estimate { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 };

    // One reader at a time, with a delay that varies by 2%.
    fn serial(link: &Link, now: &mut u64, truth: Estimate) {
        let mut seed = 23u64;
        for _ in 0..16 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let bytes = (1 + (seed >> 32) % 32) << 16;
            let start = *now;
            *now += truth.latency_ns * (980 + (seed >> 40) % 41) / 1000 + bytes * 1_000_000_000 / truth.bytes_per_s;
            link.land(bytes, start, start, *now);
        }
    }

    // Whatever the host expected or an earlier device did, 10 times too much or too little.
    #[test]
    fn a_few_reads_replace_what_was_believed() {
        for truth in [LOCAL, STORE] {
            for wrong in [0.1, 1., 10.] {
                let other = Estimate {
                    latency_ns: (truth.latency_ns as f64 * wrong) as u64,
                    bytes_per_s: (truth.bytes_per_s as f64 / wrong) as u64,
                };
                let (link, mut now) = (Link::new(other), 0);
                link.land(4 << 20, 3, 3, 3);
                link.land(0, 0, 0, 9_000_000);
                assert_eq!(link.estimate(), other);
                serial(&link, &mut now, other);
                serial(&link, &mut now, truth);
                let trip = link.estimate().round_trip_bytes() as f64 / truth.round_trip_bytes() as f64;
                assert!((0.7..1.4).contains(&trip), "{truth:?} after {other:?}: {:?}", link.estimate());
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
                link.land(2_000_000, issued, issued, end);
            }
            // All bytes over all the time, latency included if there are too few readers to hide it.
            let wave = (STORE.latency_ns + 2_000_000).max(streams as u64 * 2_000_000);
            let rate = streams as u64 * 2_000_000 * 1_000_000_000 / wave;
            assert!(link.drain().abs_diff(rate) < rate / 20, "{streams}: {} for {rate}", link.drain());
        }
    }

    #[test]
    fn overlapping_reads_use_the_time_once_and_idle_time_is_none() {
        let link = Link::default();
        for (start, end) in [(0, 10), (0, 10), (5, 20), (100, 110), (15, 120), (102, 130)] {
            link.land(1000, start, start, end);
        }
        // Busy from 0 to 130. The sums halved at 5, which began a wave, and at 100.
        let t = link.totals.lock().unwrap();
        assert_eq!((t.from, t.to, t.before), (20, 130, 20));
    }

    #[test]
    fn a_straggler_shows_before_it_lands() {
        let link = Link::default();
        link.issue(2, 0);
        link.settle(0);
        link.land(1, 0, 0, 10);
        assert_eq!((link.wait_ns(10), link.wait_ns(500)), (10, 500));
        link.settle(0);
        assert_eq!(link.wait_ns(500), 10);
    }

    #[test]
    fn equal_sizes_leave_gaps_open() {
        let mut work = Work::default();
        for _ in 0..5 { work.add(100, 700) }
        assert_eq!(work.price(), Some((0., 7.)));
        work.add(200, 800);
        assert_eq!(work.price(), Some((600., 1.)));
    }
}

#[cfg(all(test, loom, feature = "loom"))]
#[test]
fn loom_landing() {
    loom::model(|| {
        let prior = Estimate { latency_ns: 500, bytes_per_s: 1_000_000_000 };
        let link = loom::sync::Arc::new(Link::new(prior));
        for i in 0..3 {
            link.land(1_000_000, i * 2_000_000, i * 2_000_000, i * 2_000_000 + 1_100_000);
        }
        let other = link.clone();
        let worker = loom::thread::spawn(move || other.land(1_000_000, 6_000_000, 6_000_000, 7_100_000));
        assert_eq!(link.drain(), 1_000_000_000_000_000 / 1_100_000);
        worker.join().unwrap();
        assert_eq!(link.drain(), 1_000_000_000_000_000 / 1_100_000);
    });
}
