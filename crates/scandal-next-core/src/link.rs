//! A rolling window of deliveries. Each slot is a complete observation, so a
//! concurrent reader can see an older sample but never half of a new one.
//!
//! A delivery has two times. From the moment a reader took the read to its
//! landing is time on the link, and fits its latency and rate. From its issue
//! to its landing is how long a region waits, which includes the device's queue.

use std::sync::atomic::Ordering::Relaxed;

#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, AtomicUsize};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::atomic::{AtomicU64, AtomicUsize};

const WINDOW: usize = 8;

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

#[derive(Default)]
pub struct Link {
    pub(crate) prior: Estimate,
    next: AtomicUsize,
    samples: [AtomicU64; WINDOW],
    waits: [AtomicU64; WINDOW],
}

// Keep the high 10 significant bits and a six-bit shift for each magnitude.
// The other 32 bits hold the landing time in microseconds, modulo 2^32.
fn pack(n: u64) -> u64 {
    let shift = 54u32.saturating_sub(n.leading_zeros());
    (n >> shift) | (u64::from(shift) << 10)
}

fn unpack(n: u64) -> f64 {
    ((n & 1023) << ((n >> 10) & 63)) as f64
}

// Shifts above 54 are unused. Keep short, whole microsecond durations exact
// so rounding cannot move a sample window across the evidence threshold.
const MICROS: u64 = 56 << 10;

fn duration(sample: u64) -> f64 {
    let bits = (sample >> 16) & 0xffff;
    if bits >= MICROS { ((bits - MICROS) * 1000) as f64 } else { unpack(bits) }
}

impl Link {
    pub fn new(prior: Estimate) -> Self {
        Self { prior, next: AtomicUsize::new(0), samples: std::array::from_fn(|_| AtomicU64::new(0)), waits: std::array::from_fn(|_| AtomicU64::new(0)) }
    }

    pub fn land(&self, bytes: u64, issued_ns: u64, started_ns: u64, landed_ns: u64) {
        let started_ns = started_ns.max(issued_ns);
        if bytes == 0 || landed_ns <= started_ns {
            return;
        }
        let elapsed = landed_ns - started_ns;
        let time = if elapsed.is_multiple_of(1000) && elapsed / 1000 < 8192 {
            MICROS + elapsed / 1000
        } else { pack(elapsed) };
        let sample = (landed_ns / 1000 << 32) | (time << 16) | pack(bytes);
        let slot = self.next.fetch_add(1, Relaxed) % WINDOW;
        self.samples[slot].store(sample, Relaxed);
        self.waits[slot].store(landed_ns - issued_ns, Relaxed);
    }

    /// Queue cover includes transfer and queueing, unlike base latency.
    /// Use the same rolling observations, even before a rate can be fitted.
    pub fn mean_ns(&self, wave: usize) -> u64 {
        if self.next.load(Relaxed) < wave { return self.prior.latency_ns; }
        let mut sum = 0.;
        let mut count = 0;
        for slot in &self.waits {
            let wait = slot.load(Relaxed);
            if wait != 0 {
                sum += wait as f64;
                count += 1;
            }
        }
        if count == 0 { self.prior.latency_ns } else { (sum / count as f64) as u64 }
    }

    /// Call once per scheduling decision. Assume the last window spans less
    /// than 2^31 microseconds, so signed offsets also order a clock wrap.
    pub fn estimate(&self) -> Estimate {
        #[cfg(all(test,feature="counts",not(loom)))]
        FIT_AT.update(|at| at.or_else(|| Some(crate::lock_count())));
        let mut reads = [(0i32, 0., 0.); WINDOW];
        let mut n = 0;
        let mut origin = None;
        for slot in &self.samples {
            let sample = slot.load(Relaxed);
            if sample != 0 {
                let us = (sample >> 32) as i32;
                let offset = us.wrapping_sub(*origin.get_or_insert(us));
                reads[n] = (offset, unpack(sample), duration(sample));
                n += 1;
            }
        }
        if n < 3 {
            return self.prior;
        }
        let reads = &mut reads[..n];
        reads.sort_unstable_by_key(|r| r.0);

        // Across overlapping reads the wire advances only once. Charge the
        // bytes delivered since the previous completion to that interval.
        // Use the first read of each burst to measure unqueued latency.
        let (mut busy_bytes, mut busy_ns) = (0., 0.);
        let (mut block_bytes, mut block_ns, mut peak) = (0., 0., 0f64);
        let (mut count, mut x, mut y, mut xx, mut xy) = (0., 0., 0., 0., 0.);
        let mut previous = f64::NEG_INFINITY;
        let mut i = 0;
        while i < n {
            let (us, mut bytes, mut duration) = reads[i];
            i += 1;
            while i < n && reads[i].0 == us {
                bytes += reads[i].1;
                duration = duration.max(reads[i].2);
                i += 1;
            }
            let end = f64::from(us) * 1000.;
            let gap = end - previous;
            if duration > gap + 1000. {
                busy_bytes += bytes;
                busy_ns += gap;
                // Gaps may include idle time between waves even when
                // requests overlap. Keep the fastest substantial interval.
                block_bytes += bytes;
                block_ns += gap;
                if block_bytes >= 65536. && block_ns >= 50000. {
                    peak = peak.max(block_bytes / block_ns);
                    block_bytes = 0.;
                    block_ns = 0.;
                }
            } else {
                count += 1.;
                x += bytes;
                y += duration;
                xx += bytes * bytes;
                xy += bytes * duration;
            }
            previous = end;
        }
        if x + busy_bytes < 1_048_576. && y + busy_ns < 1_000_000. {
            return self.prior;
        }

        // Serial reads give duration = latency + bytes / rate. A single
        // size cannot identify both parameters, so retain the host rate.
        let variance = count * xx - x * x;
        let covariance = count * xy - x * y;
        let rate = if busy_ns > 0. && busy_bytes >= 65536. {
            peak.max(busy_bytes / busy_ns)
        } else if variance > 0.01 * x * x && covariance > 0. {
            variance / covariance
        } else {
            self.prior.bytes_per_s as f64 / 1e9
        };
        if rate <= 0. {
            return self.prior;
        }
        Estimate {
            latency_ns: ((y - x / rate) / count).max(0.).round() as u64,
            bytes_per_s: (rate * 1e9).round() as u64,
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    const LOCAL: Estimate = Estimate { latency_ns: 100_000, bytes_per_s: 3_000_000_000 };
    const STORE: Estimate = Estimate { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 };

    #[test]
    fn prior_and_price() {
        let link = Link::new(STORE);
        link.land(4 << 20, 3, 3, 3);
        link.land(0, 0, 0, 9_000_000);
        link.land(7, 0, 0, 30_000_000);
        assert_eq!(link.estimate(), STORE);
        for i in 1..=WINDOW as u64 {
            link.land(32, i * 1000, i * 1000, i * 1000 + 500);
        }
        assert_eq!(link.estimate(), STORE);
        assert_eq!(link.estimate().round_trip_bytes(), 30_000_000);
        assert_eq!(LOCAL.round_trip_bytes(), 300_000);
    }

    // Each wave pays a jittered delay, then the link drains at capacity.
    // Deliver callbacks in reverse order, including across a clock wrap.
    fn device(link: &Link, now: &mut u64, truth: Estimate, streams: usize) {
        let mut seed = 23u64;
        let mut random = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            seed >> 32
        };
        for start in (0..64).step_by(streams) {
            let issued = *now;
            *now += truth.latency_ns * (980 + random() % 41) / 1000;
            let mut deliveries = Vec::new();
            for _ in 0..streams {
                let bytes = (1 + random() % 32) << 16;
                *now += bytes * 1_000_000_000 / truth.bytes_per_s;
                deliveries.push((bytes, *now));
            }
            for (bytes, end) in deliveries.into_iter().rev() {
                link.land(bytes, issued, issued, end);
            }
            let n = start + streams;
            if [8, 32, 64].contains(&n) {
                let est = link.estimate();
                let error = |a: u64, b: u64| 100. * (a as f64 / b as f64 - 1.);
                let latency = error(est.latency_ns, truth.latency_ns);
                let rate = error(est.bytes_per_s, truth.bytes_per_s);
                eprintln!("{truth:?} x{streams} n={n}: latency {latency:.3}% rate {rate:.3}%");
                if n >= WINDOW {
                    assert!(latency.abs() < 5. && rate.abs() < 3.);
                }
            }
        }
    }

    #[test]
    fn generated_links() {
        let mut now = (1u64 << 32) * 1000 - 2_000_000;
        let link = Link::new(STORE);
        device(&link, &mut now, LOCAL, 1);
        device(&link, &mut now, Estimate { latency_ns: 900_000, bytes_per_s: 400_000_000 }, 1);
        device(&Link::new(LOCAL), &mut now, STORE, 8);
    }

    #[test]
    fn continuously_refilled_streams_do_not_divide_the_rate() {
        for streams in [2, 8, 32] {
            let link = Link::new(LOCAL);
            let mut available = vec![0; streams];
            let mut end = 0;
            for i in 0..128 {
                let issued = available[i % streams];
                end = end.max(issued + STORE.latency_ns) + 2_000_000;
                available[i % streams] = end;
                link.land(2_000_000, issued, issued, end);
                if i >= WINDOW {
                    assert!(link.estimate().bytes_per_s.abs_diff(STORE.bytes_per_s) < 2_000_000);
                }
            }
        }
    }

    #[test]
    fn simultaneous_completions_share_the_interval() {
        let link = Link::new(LOCAL);
        let mut now = 0;
        for size in [1, 3, 2, 4] {
            let issued = now;
            now += STORE.latency_ns + size * 4_000_000;
            for _ in 0..4 {
                link.land(size * 1_000_000, issued, issued, now);
            }
        }
        let est = link.estimate();
        assert!(est.bytes_per_s.abs_diff(STORE.bytes_per_s) < 10_000_000);
        assert!(est.latency_ns.abs_diff(STORE.latency_ns) < 300_000);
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
        let observed = link.estimate();
        worker.join().unwrap();
        let after = link.estimate();
        assert!(observed == prior || observed == after);
        assert!(after.latency_ns.abs_diff(100_000) < 2000);
    });
}
