//! Real threads, counted private work, a timer thread per device and a shared Bank.
//! Run with [rounds] [workers|all] [local store slow low burst pair] to narrow the sweep.
//! STAGES_LATENCY_US overrides the host estimate without changing the device.
//! STAGES_SWEEP runs every fixed assignment, otherwise the optimum by counted work.
mod measure;
mod pipeline;

use std::env;
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use measure::report;
use pipeline::run;
use scandal_next_core::stage::Role::{self, *};

const ROLES: [Role; 4] = [Explore, Io, Landing, Cpu];
static STEPS: AtomicU64 = AtomicU64::new(1);

#[inline(never)]
fn work(n: u64) {
    let mut x = n;
    for _ in 0..n {
        x = black_box(x.wrapping_mul(6364136223846793005).wrapping_add(1));
    }
    black_box(x);
}

fn burn(us: u64) {
    work(us * STEPS.load(Relaxed));
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode { Fixed, Adaptive, Flight, Look }

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    workers: usize,
    packets: usize,
    slots: usize,
    cost: [u64; 4],
    host: u64,
    latency: u64,
    estimate_us: u64,
    mode: Mode,
    // Worker range per role. Overlap only when there are fewer than four workers.
    split: [(usize, usize); 4],
}

impl Case {
    // A resident prefix. Decoding its first packet opens the next frontier.
    fn resident(self) -> usize {
        if self.name == "burst" { self.packets / 2 } else { 0 }
    }

    // Minimise the largest private load. Enumerate all positive role counts,
    // or assignments up to worker symmetry for one or two workers.
    fn splits(&self) -> Vec<[(usize, usize); 4]> {
        let w = self.workers;
        let mut splits = Vec::new();
        if w == 1 {
            splits.push([(0, 1); 4]);
        } else if w == 2 {
            // Keep Explore on worker zero. Assign a nonempty subset of the rest to one.
            for mask in 1..8 {
                splits.push(std::array::from_fn(|i| {
                    let id = (mask << 1 >> i) & 1;
                    (id, id + 1)
                }));
            }
        } else {
            for a in 1..w-2 {
                for b in a+1..w-1 {
                    for c in b+1..w {
                        splits.push([(0,a), (a,b), (b,c), (c,w)]);
                    }
                }
            }
        }
        splits.sort_by_key(|ranges| {
            let mut load = [0; 32];
            for (i, (&(a,b), cost)) in ranges.iter().zip(self.cost).enumerate() {
                let count = if i == 3 { self.packets } else { self.packets - self.resident() };
                for x in &mut load[a..b] { *x += count as u64 * cost * 1000 / (b-a) as u64; }
            }
            load.into_iter().max().unwrap()
        });
        splits
    }
}

fn main() {
    let fastest = (0..12).map(|_| {
        let start = Instant::now();
        work(1_000_000);
        start.elapsed().as_nanos() as u64
    }).min().unwrap();
    let rate = 1_000_000_000 / fastest;
    STEPS.store(rate, Relaxed);
    let args: Vec<_> = env::args().collect();
    let rounds = args.get(1).map_or(3, |r| r.parse().unwrap());
    eprintln!("{rate} steps/us");
    println!("case,w,cpu,round,mode,scan,n,finish_ms,core_ms,moves,wakes,idle_ms,empty_ms,dry_ms,peak,first_wave,starved_ms,split");
    for workers in [1, 2, 4, 8, 16, 32] {
        if args.get(2).is_some_and(|w| w != &workers.to_string() && w != "all") { continue }
        for (name, latency, slots, cpu, host, packets) in [
            ("local", 100, 64, 40, 1, 2048), ("local", 100, 64, 400, 1, 512),
            ("store", 30_000, 128, 40, 1, 512), ("store", 30_000, 128, 400, 1, 512),
            ("slow", 100, 64, 40, 200, 512), ("low", 100, 8, 40, 1, 2048),
            ("burst", 100, 64, 40, 1, 2048), ("pair", 100, 64, 40, 1, 512),
        ] {
            if args.len() > 3 && !args[3..].iter().any(|s| s == name) { continue }
            let estimate_us = env::var("STAGES_LATENCY_US").map_or(latency, |s| s.parse().unwrap());
            let mut case = Case { estimate_us, name, workers, slots, packets, latency, host,
                cost: [6, 3, 3, cpu], mode: Mode::Fixed, split: [(0, workers); 4] };
            let splits = case.splits();
            let mut modes = vec![(Mode::Adaptive, splits[0]), (Mode::Flight, splits[0]), (Mode::Look, splits[0])];
            let count = if env::var_os("STAGES_SWEEP").is_some() { splits.len() } else { 1 };
            modes.extend(splits.into_iter().take(count).map(|split| (Mode::Fixed, split)));
            for round in 0..rounds {
                for &(mode, split) in &modes {
                    case.mode = mode;
                    case.split = split;
                    report(case, round, run(case));
                }
                modes.reverse();
            }
        }
    }
}
