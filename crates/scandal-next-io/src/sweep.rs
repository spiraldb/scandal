//! Closed-loop source. Service lanes work in parallel, then deliver in
//! issue order on one wire. A lane is occupied until its bytes land.
use super::{Link, Transfer, depth::Depth};
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug)]
struct Device {
    ns: u64,
    gb_s: u64,
    lanes: usize,
    jitter: u64, // +/- per thousand
}

impl Device {
    fn delay(self, i: usize) -> u64 {
        let bits = (i as u64).wrapping_mul(6364136223846793005).rotate_left(17);
        self.ns * (1000 - self.jitter + (bits >> 32) % (2 * self.jitter + 1)) / 1000
    }
}

const CACHE: Device = Device { ns: 1000, gb_s: 25, lanes: 1024, jitter: 50 };
const DISK: Device = Device { ns: 100_000, gb_s: 7, lanes: 64, jitter: 50 };
const STORE: Device = Device { ns: 30_000_000, gb_s: 1, lanes: 1024, jitter: 50 };

struct Trace {
    // (delay, transfer, lanes, bytes)
    reads: Vec<(u64, u64, usize, u64)>,
}

impl Trace {
    fn new(n: usize, device: impl Fn(usize) -> (Device, u64)) -> Self {
        let reads = (0..n).map(|i| {
            let (d, bytes) = device(i);
            (d.delay(i), bytes.div_ceil(d.gb_s), d.lanes, bytes)
        }).collect();
        Self { reads }
    }

    // Independent fixed-depth oracle. Request i needs both a thread and
    // a service lane, so it starts service at landing i-min(depth,lanes).
    fn best(&self, limit: usize) -> (u64, usize) {
        let mut ends = vec![0; self.reads.len() + 1];
        let max = self.reads.iter().map(|r| r.2).max().unwrap();
        (1..=limit.min(max)).map(|depth| {
            let mut now = 0;
            for (i, &(delay, wire, lanes, _)) in self.reads.iter().enumerate() {
                let start = ends[(i+1).saturating_sub(depth.min(lanes))];
                now = now.max(start + delay) + wire;
                ends[i+1] = now;
            }
            (now - ends[self.reads.len()/20], depth)
        }).min().unwrap()
    }

    fn run(&self, mut depth: usize, mut land: impl FnMut(usize, u64, Transfer, u64) -> usize) -> (u64, usize) {
        let mut ends = vec![0];
        let mut pending = VecDeque::new();
        let mut queued: u64 = self.reads.iter().map(|r| r.3).sum();
        let (mut now, mut peak) = (0, 0);
        let warm = self.reads.len()/20;
        for i in 0..self.reads.len() {
            while pending.len() < depth && ends.len() <= self.reads.len() {
                let (delay, wire, lanes, bytes) = self.reads[ends.len()-1];
                let service = now.max(ends[ends.len().saturating_sub(lanes)]);
                let end = (service + delay).max(*ends.last().unwrap()) + wire;
                queued -= bytes;
                ends.push(end);
                pending.push_back((bytes, Transfer { start: now, end }));
            }
            if i >= warm { peak = peak.max(pending.len()); }
            let (bytes, transfer) = pending.pop_front().unwrap();
            now = transfer.end;
            depth = land(pending.len()+1, bytes, transfer, queued);
        }
        (now - ends[warm], peak)
    }
}

#[test]
fn fixed_depth_matches_event_queue() {
    for device in [CACHE, DISK, STORE] {
        let trace = Trace::new(4000, |i| (device, if i%2 == 0 { 4096 } else { 65536 }));
        let brute = (1..=128).map(|d| (trace.run(d, |_,_,_,_| d).0, d)).min().unwrap();
        assert_eq!(trace.best(128), brute);
    }
}

fn check(n: usize, limit: usize, devices: &[(Device, Device)], sizes: &[u64]) {
    let mut misses = 0;
    for &(from, to) in devices {
        for &bytes in sizes {
            for mixed in [false, true] {
                if mixed && (from.ns != DISK.ns || from.lanes != DISK.lanes) { continue }
                let trace = Trace::new(n, |i| {
                    let size = if mixed && i%2 == 0 { 65536 } else { bytes };
                    (if i < n/2 { from } else { to }, size)
                });
                let (time, best) = trace.best(limit);
                for start in [1, best.div_ceil(10), (best*10).min(limit)] {
                    let mut control = Depth::new(start, limit);
                    let link = Link::default();
                    let (actual, peak) = trace.run(start, |busy, size, t, queued| {
                        link.land(size, t.start, t.start, t.end);
                        control.land(busy, size, t, queued, link.mean_ns(1));
                        control.readers
                    });
                    let ratio = actual as f64/time as f64;
                    let miss = ratio > 1.10 || peak > 2*best;
                    misses += usize::from(miss);
                    eprintln!("{}->{} {} {bytes} {mixed} {best} {start} {peak} {} {ratio:.5} {:.3} {}",
                        from.ns, to.ns, from.lanes, control.readers, peak as f64/best as f64,
                        if miss { "MISS" } else { "ok" });
                }
            }
        }
    }
    assert_eq!(misses,0);
}

#[test]
fn small() {
    check(40000,128,&[(CACHE,CACHE),(DISK,DISK),(STORE,STORE),(CACHE,STORE)],&[4096,1<<20]);
}

#[test]
#[ignore = "exhaustive fixed-depth comparison"]
fn sweep() {
    let mut devices = [CACHE, Device { lanes: 1, ..DISK }, Device { lanes: 8, ..DISK },
        DISK, Device { lanes: 512, ..DISK }, Device { ns: 1_000_000, ..STORE },
        STORE, Device { ns: 100_000_000, ..STORE }].map(|d| (d,d)).to_vec();
    devices.extend([(CACHE,STORE),(STORE,CACHE)]);
    let reads = std::env::var("SCANDAL_READS").map_or(262144, |s| s.parse().unwrap());
    check(reads,1024,&devices,&[4096,65536,1<<20,8<<20]);
}

// A serial sample cannot tell these devices apart. A continuously
// backlogged second query must be able to leave the learned plateau.
#[test]
fn more_lanes_at_unchanged_serial_speed() {
    let mut depth = Depth::new(1, 64);
    let link = Link::default();
    let mut epoch = 0;
    for lanes in [1, 16] {
        let device = Device { lanes, jitter: 0, ..DISK };
        let query = Trace::new(4096, |_| (device, 4096));
        let mut last = epoch;
        query.run(depth.readers, |busy, size, mut t, queued| {
            t.start += epoch;
            t.end += epoch;
            last = t.end;
            link.land(size, t.start, t.start, t.end);
            depth.land(busy, size, t, queued, link.mean_ns(1));
            depth.readers
        });
        epoch = last + 1_000_000_000;
        assert_eq!(depth.readers, lanes);
    }
}
