//! Closed-loop source. Service lanes work in parallel, then deliver in
//! issue order on one wire. A lane is occupied until its bytes land.
use super::Transfer;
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

    fn run(&self, mut depth: usize, mut land: impl FnMut(usize, u64, Transfer) -> usize) -> (u64, usize) {
        let mut ends = vec![0];
        let mut pending = VecDeque::new();
        let (mut now, mut peak) = (0, 0);
        let warm = self.reads.len()/20;
        for i in 0..self.reads.len() {
            while pending.len() < depth && ends.len() <= self.reads.len() {
                let (delay, wire, lanes, bytes) = self.reads[ends.len()-1];
                let service = now.max(ends[ends.len().saturating_sub(lanes)]);
                let end = (service + delay).max(*ends.last().unwrap()) + wire;
                ends.push(end);
                pending.push_back((bytes, Transfer { start: now, end }));
            }
            if i >= warm { peak = peak.max(pending.len()); }
            let (bytes, transfer) = pending.pop_front().unwrap();
            now = transfer.end;
            depth = land(pending.len()+1, bytes, transfer);
        }
        (now - ends[warm], peak)
    }
}

#[test]
fn fixed_depth_matches_event_queue() {
    for device in [CACHE, DISK, STORE] {
        let trace = Trace::new(4000, |i| (device, if i%2 == 0 { 4096 } else { 65536 }));
        let brute = (1..=128).map(|d| (trace.run(d, |_,_,_| d).0, d)).min().unwrap();
        assert_eq!(trace.best(128), brute);
    }
}
