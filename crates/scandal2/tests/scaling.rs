//! Warm CPU scaling with synthetic payloads. Run in release mode with --ignored --nocapture.
//! Threads are unpinned. Timings include thread creation, joins and array construction.
//! Reads complete inline, so this measures neither storage nor async runtime performance.
#![allow(clippy::tests_outside_test_module, clippy::expect_used)]

#[path = "support/vector.rs"]
mod vector;

use parking_lot::Mutex;
use scandal2::{Action, Completion, Kind, Layout, Region, Scheduler};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use vector::Vector;

const BATCH: usize = 16_384;
const BYTES: usize = BATCH * size_of::<u64>();
const REGIONS: u64 = 32_768;
const ROWS: u64 = REGIONS * BATCH as u64;

struct Uniform;

impl Layout for Uniform {
    fn len(&self) -> u64 {
        REGIONS
    }

    fn region(&self, _: u64) -> Region {
        Region {
            metadata: false,
            bytes: BYTES,
        }
    }
}

fn scheduled(vector: &Vector, core: &Mutex<Scheduler>) -> u64 {
    let mut total = 0;
    let mut owner = core.lock();
    loop {
        match owner.poll() {
            Action::Read(read) => {
                assert_eq!(read.kind, Kind::Payload);
                owner
                    .complete(Completion::Payload(read.ordinal))
                    .expect("inline read");
            }
            Action::Compute(job) => {
                drop(owner);
                total += vector.checksum(job.ordinal * BATCH as u64, BATCH);
                owner = core.lock();
                owner
                    .complete(Completion::Computed(job.ordinal))
                    .expect("finished batch");
            }
            // Each worker holds at most one grant and reads complete under the lock.
            // With one slot per worker, Wait means only other workers' kernels remain.
            Action::Wait | Action::Done => return total,
        }
    }
}

fn measure(workers: usize, run: impl Fn(usize) -> u64 + Sync) -> Duration {
    let start = Instant::now();
    let total = thread::scope(|scope| {
        let run = &run;
        let handles: Vec<_> = (0..workers)
            .map(|id| scope.spawn(move || run(id)))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("worker finished"))
            .sum::<u64>()
    });
    let elapsed = start.elapsed();
    assert_eq!(total, ROWS * (ROWS + 1) / 2);
    elapsed
}

#[test]
#[ignore = "manual release-mode CPU scaling measurement"]
fn scaling() {
    let vector = Vector::new();
    eprintln!("{REGIONS} batches of {BATCH} rows, median of three after warmup");
    eprintln!("workers  mode       seconds  Mrows/s");
    for workers in [1, 2, 4, 8] {
        let chunk = REGIONS / workers as u64;
        let direct = || {
            measure(workers, |id| {
                let first = id as u64 * chunk;
                (first..first + chunk)
                    .map(|ordinal| vector.checksum(ordinal * BATCH as u64, BATCH))
                    .sum()
            })
        };
        let dynamic = || {
            let core = Mutex::new(
                Scheduler::new(Arc::new(Uniform), workers, workers * BYTES).expect("valid grants"),
            );
            let elapsed = measure(workers, |_| scheduled(&vector, &core));
            let mut owner = core.into_inner();
            assert_eq!(owner.poll(), Action::Done);
            assert_eq!(owner.error(), None);
            assert_eq!(owner.metrics().computed, REGIONS);
            elapsed
        };

        direct();
        dynamic();
        let mut baseline = [Duration::ZERO; 3];
        let mut scheduler = baseline;
        for i in 0..3 {
            if i % 2 == 0 {
                baseline[i] = direct();
                scheduler[i] = dynamic();
            } else {
                scheduler[i] = dynamic();
                baseline[i] = direct();
            }
        }
        for (mode, mut samples) in [("static", baseline), ("scheduled", scheduler)] {
            samples.sort_unstable();
            let seconds = samples[1].as_secs_f64();
            let rate = ROWS as f64 / seconds / 1e6;
            eprintln!("{workers:7}  {mode:9}  {seconds:7.4}  {rate:7.1}");
        }
    }
}
