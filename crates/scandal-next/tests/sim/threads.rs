//! A host of real threads, as difficult as the contract allows: threads that step again only once they
//! are notified, reads that are done late, elsewhere and out of order, and workers that leave, or that
//! are never used again.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc;
use std::time::Duration;

use parking_lot::Mutex;
use scandal_next::plan::Span;
use vortex_error::vortex_err;

use crate::driver::{Act, Issued, Outcome, ScanSource, Setup, Stepper};
use crate::table::Rng;

struct Host<'a> {
    engine: &'a dyn ScanSource,
    setup: Mutex<Setup<'a>>,
    out: Mutex<Outcome>,
    cancelled: AtomicBool,
    steps: AtomicU64,
    /// Workers that saw the end, and those that got an error.
    ended: [AtomicU64; 2],
}

impl Host<'_> {
    fn issue(&self, span: Span, after_cancel: bool) {
        assert!(span.len > 0, "an empty read");
        let mut out = self.out.lock();
        out.reads += 1;
        out.bytes += u64::from(span.len);
        out.reads_after_cancel += u64::from(after_cancel);
    }

    fn answer(&self, read: Issued, rng: &mut Rng) {
        if rng.one_in(2) {
            std::thread::sleep(Duration::from_micros(rng.below(50) as u64));
        }
        let Span {
            object,
            offset,
            len,
        } = read.span;
        let (toy, fail, now) = {
            let setup = self.setup.lock();
            (setup.toy, setup.fail, setup.clock.now())
        };
        if fail
            .is_some_and(|(o, at)| o == object && (offset..offset + u64::from(len)).contains(&at))
        {
            {
                let mut out = self.out.lock();
                out.reads_failed += 1;
                out.bytes_failed += u64::from(len);
            }
            (read.settle)(now, Err(vortex_err!("injected failure")));
        } else {
            (read.settle)(now, Ok(toy.device(read.span)));
        }
    }

    /// Nobody waits for them any more.
    fn lose(&self, reads: Vec<Issued>) {
        let mut out = self.out.lock();
        out.reads_failed += reads.len() as u64;
        out.bytes_failed += reads
            .iter()
            .map(|read| u64::from(read.span.len))
            .sum::<u64>();
    }

    fn fault(&self, what: String) {
        self.out.lock().fault.get_or_insert(what);
        self.engine.cancel();
    }

    /// Up to `most` reads at a time are done here, or by whoever listens at `elsewhere`. Leaves after
    /// `leaves` steps, once it holds no read.
    fn work(
        &self,
        worker: &mut dyn Stepper,
        most: usize,
        elsewhere: Option<&mpsc::Sender<Issued>>,
        leaves: Option<u64>,
        rng: &mut Rng,
    ) {
        let (bell, clock) = {
            let setup = self.setup.lock();
            (setup.bell.clone(), setup.clock.clone())
        };
        let mut held: Vec<Issued> = vec![];
        for own in 0.. {
            if held.is_empty() && leaves.is_some_and(|steps| own >= steps) {
                return;
            }
            let step = self.steps.fetch_add(1, SeqCst);
            let cancel = {
                let mut setup = self.setup.lock();
                (setup.before_step)(step);
                let (max, workers) = (setup.max_steps, setup.workers as u64);
                let cancel = setup.cancel_at_step == Some(step + 1);
                drop(setup);
                let (empty, reads) = {
                    let out = self.out.lock();
                    (out.empty, out.reads)
                };
                let busy = self.steps.load(SeqCst) - empty;
                // A step may have news when it takes work and again when it is done.
                if busy >= max || empty > 2 * workers * (1 + busy + reads) {
                    return self.fault(format!("no end after {step} steps, {empty} of them empty"));
                }
                cancel
            };
            let (seen, after) = (bell.rings(), self.cancelled.load(SeqCst));
            let progress = if most > held.len()
                && let Some(read) = self.engine.pull(clock.now())
            {
                Ok(Act::Reads(vec![read]))
            } else {
                worker.step(&|| clock.now())
            };
            if cancel {
                self.engine.cancel();
                self.cancelled.store(true, SeqCst);
            }
            let is_idle = matches!(progress, Ok(Act::Idle));
            match progress {
                Err(error) => {
                    self.ended[1].fetch_add(1, SeqCst);
                    if !error.to_string().contains("the host cancelled") {
                        self.out.lock().error.get_or_insert(error.to_string());
                    }
                    return self.lose(held);
                }
                Ok(Act::Done) => {
                    self.ended[0].fetch_add(1, SeqCst);
                    return self.lose(held);
                }
                Ok(Act::Output(batch)) => self.out.lock().batches.push(batch),
                Ok(Act::Reads(reads)) => {
                    for read in reads {
                        self.issue(read.span, after);
                        match elsewhere {
                            Some(send) => drop(send.send(read)),
                            None => held.push(read),
                        }
                    }
                }
                Ok(Act::Idle) if held.is_empty() => {
                    self.out.lock().empty += 1;
                    if !bell.wait(seen) {
                        return self.fault("hang: a worker is idle and nothing notifies it".into());
                    }
                    self.out.lock().woken += 1;
                }
                Ok(Act::Idle | Act::Continue) => {}
            }
            if !held.is_empty() && (is_idle || rng.one_in(3)) {
                self.answer(held.swap_remove(rng.below(held.len())), rng);
            }
        }
    }
}

/// Reads are done by the workers or by threads that do nothing else, as the seed has it.
pub fn run(engine: &dyn ScanSource, setup: Setup) -> Outcome {
    let mut rng = Rng::new(setup.seed ^ 0x7EAD);
    let (workers, readers) = (
        setup.workers,
        if rng.one_in(2) { 1 + rng.below(4) } else { 0 },
    );
    let most = 1 + rng.below(4);
    let host = Host {
        engine,
        setup: Mutex::new(setup),
        out: Mutex::default(),
        cancelled: AtomicBool::new(false),
        steps: AtomicU64::new(0),
        ended: Default::default(),
    };
    // Handles that nobody uses, or uses any more, must not hold up the others.
    // Reserve the advertised seats before making surplus, unused handles.
    let active: Vec<_> = (0..workers).map(|_| engine.worker()).collect();
    let kept = Mutex::new(
        (0..rng.below(2))
            .map(|_| engine.worker())
            .collect::<Vec<_>>(),
    );
    let (send, queue) = mpsc::channel::<Issued>();
    let queue = Mutex::new(queue);
    std::thread::scope(|scope| {
        for _ in 0..readers {
            let (mut rng, host, queue) = (Rng::new(rng.next()), &host, &queue);
            scope.spawn(move || {
                while let Ok(read) = { queue.lock().recv() } {
                    host.answer(read, &mut rng)
                }
            });
        }
        for (id, mut worker) in active.into_iter().enumerate() {
            let mut rng = Rng::new(rng.next());
            let leaves = (id > 0 && rng.one_in(4)).then(|| rng.next() % 40);
            let (host, kept, send) = (&host, &kept, send.clone());
            scope.spawn(move || {
                host.work(
                    &mut *worker,
                    most,
                    (readers > 0).then_some(&send),
                    leaves,
                    &mut rng,
                );
                if leaves.is_some() && rng.one_in(2) {
                    kept.lock().push(worker);
                }
            });
        }
        drop(send);
    });
    let mut out = host.out.into_inner();
    out.steps = host.steps.into_inner();
    out.cancelled = host.cancelled.into_inner();
    let [done, failed] = host.ended.map(AtomicU64::into_inner);
    if done > 0 && failed > 0 && !out.cancelled {
        out.fault.get_or_insert(format!(
            "{done} workers saw the end of a scan that failed for {failed}"
        ));
    }
    out.batches.sort_by_key(|batch| batch.sequence);
    out.engine = engine.stats();
    out.wasted = out.engine.bytes_abandoned;
    out.reparsed = host.setup.into_inner().probe.reparsed();
    out
}
