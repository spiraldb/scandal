//! What single transitions cost, with private work that takes no time: opening a region (every
//! slot declared and every input asked for), a read's first ask in the table of its object, a
//! landing that wakes, and a hit by key.

use std::mem;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

use crate::block::{Keyed, Region};
use crate::pipe::{Cx, Engine};
use crate::shape::Shape;

const ROUNDS: u64 = 64;

/// Nanoseconds and operations of: open, issue, land, hit in one's own scope, hit in a shared one.
type Sums = [(u64, u64); 5];

fn one(engine: &Keyed, thread: u64, threads: u64, each_round: u64, shared: &Region, gate: &Barrier) -> Sums {
    let mut cx = Cx::<Keyed>::new();
    let mut sums = Sums::default();
    let batch = engine.plan.pieces.last().expect("a batch");
    gate.wait();
    for round in 0..ROUNDS {
        // Positions of all threads rise together, and those of earlier rounds are behind the watermark.
        let base = (1 + round) * each_round;
        engine.retire(0, base * threads, &mut cx);
        let mut lap = |at: usize, ops: usize, since: Instant| sums[at] = (sums[at].0 + since.elapsed().as_nanos() as u64, sums[at].1 + ops as u64);
        let since = Instant::now();
        for pos in base..base + each_round {
            engine.open(pos * threads + thread, &mut cx);
        }
        // With a block for each key, the reads have turns of their own before they are issued.
        while let Some(token) = cx.cpu.pop() {
            engine.run(token, &mut cx);
        }
        lap(0, each_round as usize, since);
        let issues = mem::take(&mut cx.io);
        let (count, since) = (issues.len(), Instant::now());
        for issue in issues {
            engine.issue(issue, &mut cx);
        }
        lap(1, count, since);
        let flying = mem::take(&mut cx.fly);
        let (count, since) = (flying.len(), Instant::now());
        for read in flying {
            engine.land(read, &mut cx);
        }
        lap(2, count, since);
        let since = Instant::now();
        for (pos, region) in &cx.born {
            engine.locate(region, &engine.key(batch, *pos), false, &mut cx.stats);
        }
        lap(3, cx.born.len(), since);
        let (key, since) = (engine.key(batch, 0), Instant::now());
        for _ in 0..each_round {
            engine.locate(shared, &key, false, &mut cx.stats);
        }
        lap(4, each_round as usize, since);
        cx.cpu.clear();
        cx.born.clear();
        cx.out.clear();
    }
    sums
}

pub fn run(threads: &[usize], search: bool) {
    println!("shape,grain,threads,slots,open_ns,open_ns_per_slot,first_ask_of_a_read_ns,landing_that_wakes_ns,hit_ns,hit_in_a_shared_scope_ns");
    for shape in [Shape::Files, Shape::Large, Shape::Wide] {
        for each in [false, true] {
            for &count in threads {
                let each_round = if shape == Shape::Wide { 32 } else { 512 };
                let engine = Keyed::new(shape.plan(), each, search, (ROUNDS + 2) * each_round * count as u64);
                let shared = engine.region(0, false, &mut Default::default()).0;
                let gate = Barrier::new(count);
                let sums: Vec<Sums> = thread::scope(|scope| {
                    let threads: Vec<_> = (0..count as u64).map(|at| scope.spawn({
                        let (engine, shared, gate) = (&engine, &shared, &gate);
                        move || one(engine, at, count as u64, each_round, shared, gate)
                    })).collect();
                    threads.into_iter().map(|thread| thread.join().unwrap()).collect()
                });
                let mean = |at: usize| sums.iter().map(|sum| sum[at].0).sum::<u64>() as f64 / sums.iter().map(|sum| sum[at].1).sum::<u64>().max(1) as f64;
                let slots = engine.plan.pieces.len();
                let grain = if each { "each" } else { "block" };
                println!("{shape:?},{grain},{count},{slots},{:.0},{:.1},{:.0},{:.0},{:.0},{:.0}", mean(0), mean(0) / slots as f64, mean(1), mean(2), mean(3), mean(4));
            }
        }
    }
}
