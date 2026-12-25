//! A host of real threads, as strict about wakes as the contract allows: some hosts merge pending wakes,
//! and nobody looks again without one.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use scandal_next::plan::Span;
use scandal_next::scan::{Progress, Read, Wake};
use vortex_array::ExecutionCtx;
use vortex_error::vortex_err;

use crate::driver::{Engine, Outcome, Setup};
use crate::table::Rng;

/// Rings that nobody has answered yet.
#[derive(Default)]
struct Bell { merge: bool, rings: Mutex<usize>, woken: AtomicU64, heard: Condvar }

impl Bell {
    fn ring(&self) {
        let mut rings = self.rings.lock();
        if self.merge && *rings != 0 { return }
        *rings += 1;
        self.heard.notify_one();
    }
    /// False if it stays silent.
    fn wait(&self) -> bool {
        let mut rings = self.rings.lock();
        while *rings == 0 {
            if self.heard.wait_for(&mut rings, Duration::from_secs(10)).timed_out() {
                return false;
            }
            self.woken.fetch_add(1, SeqCst);
        }
        *rings -= 1;
        true
    }
}

struct Host<'a> {
    engine: &'a dyn Engine,
    setup: Mutex<Setup<'a>>,
    out: Mutex<Outcome>,
    cancelled: AtomicBool,
    steps: AtomicU64,
    empty: AtomicU64,
}

impl Host<'_> {
    /// Takes up to `max` reads and answers them in another order. False if there were none.
    fn read(&self, max: usize, rng: &mut Rng) -> bool {
        let after = self.cancelled.load(SeqCst);
        let mut reads = self.engine.take_reads(max);
        assert!(reads.len() <= max, "more reads than asked for");
        let any = !reads.is_empty();
        while !reads.is_empty() {
            if rng.one_in(2) {
                std::thread::sleep(Duration::from_micros(rng.below(50) as u64));
            }
            self.answer(reads.swap_remove(rng.below(reads.len())), after);
        }
        any
    }

    fn answer(&self, read: Read, after_cancel: bool) {
        let Span { object, offset, len } = read.span;
        assert!(len > 0, "an empty read");
        let (toy, fail) = { let setup = self.setup.lock(); (setup.toy, setup.fail) };
        let fails = fail.is_some_and(|(o, at)| o == object && (offset..offset + u64::from(len)).contains(&at));
        {
            let mut out = self.out.lock();
            out.reads += 1;
            out.bytes += u64::from(len);
            out.reads_after_cancel += u64::from(after_cancel);
            out.reads_failed += u64::from(fails);
            out.bytes_failed += if fails { len.into() } else { 0 };
        }
        self.engine.complete(read.id, if fails { Err(vortex_err!("injected failure")) } else { Ok(toy.device(read.span)) });
    }

    /// `None` when the scan is over for this worker.
    fn step(&self, ctx: &mut ExecutionCtx) -> Option<Progress> {
        let step = self.steps.fetch_add(1, SeqCst);
        let cancel = {
            let mut setup = self.setup.lock();
            (setup.before_step)(step);
            if step == setup.max_steps {
                self.fault(format!("no end after {step} steps"));
            }
            setup.cancel_at_step == Some(step + 1)
        };
        let progress = self.engine.step(ctx);
        if cancel {
            self.engine.cancel();
            self.cancelled.store(true, SeqCst);
        }
        match progress {
            Err(error) => {
                self.out.lock().error.get_or_insert(error.to_string());
                None
            }
            Ok(Progress::Done) => None,
            Ok(progress) => Some(progress),
        }
    }

    fn fault(&self, what: String) {
        self.out.lock().fault.get_or_insert(what);
        self.engine.cancel();
    }
}

/// Reads are done by the workers or by threads that do nothing else, as the seed has it.
pub fn run(engine: &dyn Engine, setup: Setup, ctx: &mut ExecutionCtx) -> Outcome {
    let mut rng = Rng::new(setup.seed ^ 0x7EAD);
    let (workers, readers) = (setup.workers, if rng.one_in(2) { 1 + rng.below(4) } else { 0 });
    let most = 1 + rng.below(4);
    let (stepping, reading) = (Arc::new(Bell { merge: setup.seed % 2 == 0, ..Default::default() }), Arc::new(Bell::default()));
    engine.set_wake({
        let (stepping, reading) = (Arc::clone(&stepping), Arc::clone(&reading));
        Arc::new(move |wake| if wake == Wake::Reads && readers > 0 { reading.ring() } else { stepping.ring() })
    });
    let left = AtomicUsize::new(workers);
    let host = Host { engine, setup: Mutex::new(setup), out: Mutex::default(), cancelled: AtomicBool::new(false), steps: AtomicU64::new(0), empty: AtomicU64::new(0) };
    std::thread::scope(|scope| {
        for _ in 0..readers {
            let mut rng = Rng::new(rng.next());
            let (host, left, reading) = (&host, &left, &reading);
            scope.spawn(move || while left.load(SeqCst) > 0 {
                // The scan may have nothing to read for as long as it likes.
                if !host.read(most, &mut rng) {
                    reading.wait();
                }
            });
        }
        for _ in 0..workers {
            let mut rng = Rng::new(rng.next());
            let (host, left, reading, stepping) = (&host, &left, &reading, &stepping);
            let mut ctx = ExecutionCtx::new(ctx.session().clone());
            scope.spawn(move || {
                while let Some(progress) = host.step(&mut ctx) {
                    let read = readers == 0 && host.read(most, &mut rng);
                    host.empty.fetch_add(u64::from(matches!(progress, Progress::Idle)), SeqCst);
                    match progress {
                        Progress::Batch(batch) => host.out.lock().batches.push(batch),
                        Progress::Idle if !read && !stepping.wait() => host.fault("hang: a worker is idle and nothing wakes it".into()),
                        _ => {}
                    }
                }
                // A merged terminal wake must reach every worker.
                if stepping.merge { stepping.ring() }
                if left.fetch_sub(1, SeqCst) == 1 {
                    (0..readers).for_each(|_| reading.ring());
                }
            });
        }
    });
    let mut out = host.out.into_inner();
    out.steps = host.steps.into_inner();
    out.empty = host.empty.into_inner();
    out.woken = stepping.woken.load(SeqCst);
    out.cancelled = host.cancelled.into_inner();
    out.batches.sort_by_key(|batch| batch.sequence);
    out.engine = engine.stats();
    out.wasted = out.engine.bytes_wasted;
    out.reparsed = host.setup.into_inner().probe.reparsed();
    out
}
