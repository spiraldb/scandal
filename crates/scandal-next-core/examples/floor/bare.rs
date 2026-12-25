//! Unkeyed control. Each worker claims a batch and runs its private work.
//! The first batch in each group also pays for the dictionary.
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread;
use super::{on_core, shape::Plan};

pub fn raw(plan: &Plan, n: u64, workers: usize) -> u64 {
    let (next, gate) = (AtomicU64::new(0), Barrier::new(workers));
    thread::scope(|scope| {
        let threads: Vec<_> = (0..workers).map(|_| scope.spawn(|| {
            gate.wait();
            let before = on_core();
            loop {
                let pos = next.fetch_add(1, Relaxed);
                if pos >= n { return on_core() - before; }
                plan.direct(pos);
            }
        })).collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    })
}
