//! Loom models of a slot and the registry: batches that want it, a read that completes, and batches
//! that go away. `World.ran` counts how often each batch would be readied, which must be once.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::*};

use loom::model::Builder;
use loom::sync::{Condvar, Mutex};
use loom::thread;
use scandal::plan::FieldOrdinal;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::plan::{Cell, Codec, Need, Opening, Plan, Run, Span, Step};
use crate::reads::{Class, Flight, Reads, Urgency, Waiter};
use crate::resolve::{Request, Slot, Sweep, Until, Wave};
use crate::scan::{Config, LinkEstimate, Progress, Query, Read, Scan, Wanted, Worker};

const LEN: u32 = 16;

struct Counting(AtomicUsize);

impl Codec for Counting {
    type Inputs = Span;
    type Opened = usize;
    fn dtype(&self) -> DType {
        DType::Primitive(PType::I32, Nullability::NonNullable)
    }
    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        self.0.fetch_add(1, SeqCst);
        Ok(Step::Ready(bytes.len(), 64))
    }
    fn decode(&self, _: Run<'_, usize>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        vortex_bail!("not decoded")
    }
}

struct World {
    reads: Arc<Reads>,
    codec: Arc<Counting>,
    ran: [AtomicUsize; 2],
}

impl World {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            reads: Reads::new(LinkEstimate::LOCAL_DISK, None),
            codec: Arc::new(Counting(AtomicUsize::new(0))),
            ran: Default::default(),
        })
    }

    fn slot(&self, part: u32) -> Request {
        let span = Span {
            object: 0,
            offset: u64::from(part * LEN),
            len: LEN,
        };
        let plan = Plan::leaf(4, self.codec.leaf(part, span));
        Slot::leaf(&self.reads, &Arc::new(plan), None, usize::MAX).0
    }

    /// Asks for a slot without waiting for it.
    fn ask(&self, slot: &Arc<Slot>, class: Class, at: u64) {
        let sweep = &mut Sweep::new(&self.reads, 0, None);
        sweep.visit(slot, Urgency { class, at }, Until::Asked, None);
        sweep.finish();
    }

    /// What a task does until it is ready or parked. The host fires its waiter when it has been parked.
    fn batch(&self, at: u64, slot: &Arc<Slot>, until: Until) {
        loop {
            let waiter = Waiter::new(at, &self.reads);
            let mut sweep = Sweep::new(&self.reads, 0, Some(Arc::clone(&waiter)));
            let ready = sweep.visit(
                slot,
                Urgency {
                    class: Class::Required,
                    at,
                },
                until,
                None,
            );
            sweep.finish();
            if ready {
                self.ran[at as usize].fetch_add(1, SeqCst);
                return;
            }
            if !sweep.open(None, |_| {}) {
                if waiter.park() {
                    assert!(
                        if until == Until::Done {
                            slot.is_done()
                        } else {
                            slot.is_here()
                        },
                        "readied for nothing"
                    );
                    self.ran[at as usize].fetch_add(1, SeqCst);
                }
                return;
            }
            sweep.finish();
            self.ready_woken();
        }
    }

    fn ready_woken(&self) {
        self.reads.take_woken().iter().for_each(|waiter| {
            self.ran[waiter.at as usize].fetch_add(1, SeqCst);
        });
    }

    fn pump(&self) {
        while let Some(flight) = self.reads.take(1, 0, 0, true).pop() {
            let bytes = ByteBuffer::zeroed(flight.span.len as usize);
            self.complete(flight, Ok(bytes));
        }
    }

    fn complete(&self, flight: Flight, bytes: VortexResult<ByteBuffer>) {
        self.reads.complete(flight, bytes, 1);
        self.ready_woken();
        self.reads.settled();
    }

    fn ran(&self) -> [usize; 2] {
        [self.ran[0].load(SeqCst), self.ran[1].load(SeqCst)]
    }

    /// Nothing is left behind by slots that are gone.
    fn assert_empty(&self) {
        self.pump();
        // Of batches that have gone away.
        self.ready_woken();
        assert!(!self.reads.any_outstanding());
        assert_eq!(
            (
                self.reads.pending(),
                self.reads.required(),
                self.reads.reserved()
            ),
            (0, 0, 0)
        );
    }
}

/// Loom only branches where it sees two threads use one lock or atomic, and only remembers the last
/// use of each. So a model may explore nothing at all, which looks like success.
fn model(run: impl Fn() + Send + Sync + 'static) {
    let mut builder = Builder::new();
    builder.preemption_bound = Some(3);
    let runs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&runs);
    builder.check(move || {
        count.fetch_add(1, SeqCst);
        run()
    });
    println!("{} interleavings", runs.load(SeqCst));
    assert!(runs.load(SeqCst) > 1);
}

/// Both ask first, and the read may complete before either, in between, or after.
#[test]
fn loom_two_batches_and_a_completion() {
    model(|| {
        let world = World::new();
        let slot = world.slot(0);
        let (other, shared) = (Arc::clone(&world), slot.clone());
        let second = thread::spawn(move || other.batch(1, &shared, Until::Here));
        let pump = Arc::clone(&world);
        let pump = thread::spawn(move || pump.pump());
        world.batch(0, &slot, Until::Here);
        second.join().unwrap();
        pump.join().unwrap();
        world.pump();
        assert_eq!(world.ran(), [1, 1]);
        assert_eq!(world.reads.stats().reads, 1);
        drop(slot);
        world.assert_empty();
    });
}

/// One batch goes away while the bytes that both wait for arrive.
#[test]
fn loom_a_cancelled_batch_leaves_the_other_its_bytes() {
    model(|| {
        let world = World::new();
        let slot = world.slot(0);
        world.batch(0, &slot, Until::Here);
        let (other, shared) = (Arc::clone(&world), slot.clone());
        let cancelled = thread::spawn(move || {
            let sweep = &mut Sweep::new(&other.reads, 0, Some(Waiter::new(1, &other.reads)));
            sweep.visit(
                &shared,
                Urgency {
                    class: Class::Required,
                    at: 1,
                },
                Until::Here,
                None,
            );
            sweep.finish();
            drop(shared);
        });
        world.pump();
        cancelled.join().unwrap();
        assert_eq!(world.ran()[0], 1);
        world.batch(1, &slot, Until::Done);
        assert_eq!(
            (
                world.ran()[1],
                world.codec.0.load(SeqCst),
                world.reads.stats().reads
            ),
            (1, 1, 1)
        );
        drop(slot);
        world.assert_empty();
    });
}

/// A value whose bytes cannot be read lets go of another that only it needs. A batch waits for both,
/// however far it has got with asking, and is woken once.
#[test]
fn loom_a_failure_wakes_whoever_waits_for_the_rest_too() {
    model(|| {
        let world = World::new();
        let bytes = |offset| {
            Need::Bytes(Span {
                object: 0,
                offset,
                len: LEN,
            })
        };
        let private = Cell::new(vec![bytes(1000)], |_| Ok(Step::Ready((), 8)));
        let cell = Cell::new(vec![bytes(0), Need::Value(private.erase())], |_| {
            Ok(Step::Ready((), 8))
        });
        let slot = world.reads.cell(&cell.erase());
        world.ask(&slot, Class::Evidence, 0);
        let first = world.reads.take(1, 0, 0, true).pop().expect("a read");
        let device = Arc::clone(&world);
        let device = thread::spawn(move || device.complete(first, Err(vortex_err!("injected"))));
        world.batch(0, &slot, Until::Done);
        // Nobody can wait for what is outstanding, so nothing is when it has been withdrawn.
        device.join().unwrap();
        world.ready_woken();
        assert_eq!(world.ran()[0], 1);
        assert!(slot.value().is_err());
        drop(slot);
        world.assert_empty();
        assert_eq!(world.reads.stats().reads, 0);
    });
}

/// The last user goes while the read is queued, issued or completed.
#[test]
fn loom_nothing_is_left_of_a_slot_that_everybody_dropped() {
    model(|| {
        let world = World::new();
        let slot = world.slot(0);
        world.batch(0, &slot, Until::Here);
        let pump = Arc::clone(&world);
        let pump = thread::spawn(move || pump.pump());
        drop(slot);
        pump.join().unwrap();
        world.assert_empty();
    });
}

/// Whoever loses the claim is woken by the winner.
#[test]
fn loom_a_leaf_is_opened_once() {
    model(|| {
        let world = World::new();
        let slot = world.slot(0);
        world.batch(0, &slot, Until::Here);
        world.pump();
        world.ran[0].store(0, SeqCst);
        let (other, shared) = (Arc::clone(&world), slot.clone());
        let second = thread::spawn(move || other.batch(1, &shared, Until::Done));
        world.batch(0, &slot, Until::Done);
        second.join().unwrap();
        assert_eq!((world.ran(), world.codec.0.load(SeqCst)), ([1, 1], 1));
        drop(slot);
        world.assert_empty();
    });
}

/// A required use may come between a speculative use and the registration of its bytes.
#[test]
fn loom_the_most_urgent_use_wins() {
    model(|| {
        let world = World::new();
        let (shared, later) = (world.slot(0), world.slot(2));
        world.ask(&later, Class::Required, 9);
        let (other, slot) = (Arc::clone(&world), Arc::clone(&shared));
        let explorer = thread::spawn(move || other.ask(&slot, Class::Speculative, 5));
        world.ask(&shared, Class::Required, 1);
        explorer.join().unwrap();
        assert_eq!(world.reads.take(1, 0, 0, true)[0].span.offset, 0);
    });
}

/// An idle check, which takes no lock, must not miss a read whose run is being trimmed or issued.
#[test]
fn loom_an_idle_check_sees_a_read_that_is_on_its_way() {
    model(|| {
        let world = World::new();
        let slots = [world.slot(0), world.slot(1)];
        let mut sweep = Sweep::new(&world.reads, 0, Some(Waiter::new(0, &world.reads)));
        for slot in &slots {
            sweep.visit(
                slot,
                Urgency {
                    class: Class::Required,
                    at: 0,
                },
                Until::Here,
                None,
            );
        }
        sweep.finish();
        let [gone, _kept] = slots;
        drop(gone);
        let idle = Arc::clone(&world);
        let idle = thread::spawn(move || assert!(idle.reads.any_outstanding()));
        let flight = world.reads.take(1, 0, 0, true);
        assert_eq!(flight.len(), 1);
        idle.join().unwrap();
        assert_eq!(world.reads.pending(), LEN as usize);
    });
}

/// A batch may go away while its read is being issued. The bytes that the host then reads still count.
#[test]
fn loom_a_flight_keeps_its_charge() {
    model(|| {
        let world = World::new();
        let slot = world.slot(0);
        world.ask(&slot, Class::Required, 0);
        let other = Arc::clone(&world);
        let batch = thread::spawn(move || {
            // Loom does not see the use of an `Arc`, so this comes before or after the read is chosen.
            other.reads.stats();
            drop(slot);
        });
        let flights = world.reads.take(1, 0, 0, true);
        batch.join().unwrap();
        assert_eq!(world.reads.reserved(), flights.len() * LEN as usize);
        flights
            .into_iter()
            .for_each(|flight| world.complete(flight, Ok(ByteBuffer::zeroed(LEN as usize))));
        world.assert_empty();
    });
}

/// A host that keeps one mark for each worker, however often it is notified, and wakes all of them.
#[derive(Default)]
struct Marks {
    heard: Mutex<[bool; 2]>,
    changed: Condvar,
}

impl Marks {
    /// Until the worker is done or fails. It gets ready, steps, and waits only if nothing came since.
    fn drive(&self, id: usize, worker: &mut Worker) -> VortexResult<usize> {
        let mut rows = 0;
        loop {
            self.heard.lock().unwrap()[id] = false;
            match worker.step(|| 0, 0)? {
                Progress::Output(batch) => rows += batch.array.len(),
                Progress::Done => return Ok(rows),
                Progress::Idle => {
                    let mut heard = self.heard.lock().unwrap();
                    while !heard[id] {
                        heard = self.changed.wait(heard).unwrap();
                    }
                }
                _ => {}
            }
        }
    }
}

/// Two batches that one read serves, with two workers that wait for it.
fn waiting() -> (Scan, Arc<Marks>, [Worker; 2], Read) {
    let plan = super::concat(
        (0..2)
            .map(|i| super::structure(vec![super::leaf(&super::plain(), 0, i * 8, 8)]))
            .collect(),
    );
    let (scan, marks, workers, mut reads) = waiting_for(plan, 1);
    (scan, marks, workers, reads.pop().unwrap())
}

/// All workers have found nothing more to do, and these are all reads.
fn waiting_for(plan: Plan, columns: usize) -> (Scan, Arc<Marks>, [Worker; 2], Vec<Read>) {
    let marks = Arc::new(Marks::default());
    let mark = Arc::clone(&marks);
    let notify = Arc::new(move || {
        *mark.heard.lock().unwrap() = [true; 2];
        mark.changed.notify_all();
    });
    let query = Query {
        rows: None,
        filter: None,
        emit: crate::fields::Path::project(
            plan.dtype(),
            (0..columns)
                .map(|field| FieldOrdinal(field).into())
                .collect(),
        )
        .unwrap(),
        ordered: false,
        wanted: Wanted::All,
    };
    let scan = Scan::open(
        Arc::new(plan),
        query,
        Config {
            workers: 2,
            notify,
            ..Config::new(super::session())
        },
    )
    .unwrap();
    let mut workers = [scan.worker(), scan.worker()];
    while !matches!(workers[1].step(|| 0, 0).unwrap(), Progress::Idle) {}
    let mut reads = vec![];
    while let Progress::Reads(more) = workers[1].step(|| 0, 1).unwrap() {
        reads.extend(more);
    }
    (scan, marks, workers, reads)
}

/// Opening and stepping a scan takes more stack than Loom gives a thread.
fn large<T: Send + 'static>(run: impl FnOnce() -> T + Send + 'static) -> thread::JoinHandle<T> {
    thread::Builder::new()
        .stack_size(1 << 17)
        .spawn(run)
        .unwrap()
}

/// One read readies both batches, which may be one notification for a host. The second worker waits as
/// well, and never comes back.
#[test]
fn loom_no_notification_is_lost_with_a_worker_that_never_returns() {
    model(|| {
        large(|| {
            let (scan, marks, [mut worker, _never], read) = waiting();
            let io = large(move || super::serve(read, 1));
            assert_eq!(marks.drive(0, &mut worker).unwrap(), 16);
            io.join().unwrap();
            drop(scan);
        })
        .join()
        .unwrap()
    });
}

/// One batch needs both. A read that finds the scan locked may leave its news to the other one.
#[test]
fn loom_reads_that_complete_together_wake_the_worker() {
    model(|| {
        large(|| {
            let (scan, marks, [mut worker, _never], mut reads) = {
                let columns = [0, 1].map(|field| super::leaf(&super::plain(), field, 0, 8));
                waiting_for(super::structure(columns.into()), 2)
            };
            assert_eq!(reads.len(), 2);
            let (one, other) = (reads.pop().unwrap(), reads.pop().unwrap());
            let io = [one, other].map(|read| large(move || super::serve(read, 1)));
            assert_eq!(marks.drive(0, &mut worker).unwrap(), 8);
            for worker in io {
                worker.join().unwrap()
            }
            drop(scan);
        })
        .join()
        .unwrap()
    });
}

/// Both workers wait, and both must hear of the end.
#[test]
fn loom_all_workers_end() {
    model(|| {
        large(|| {
            let (scan, marks, [mut one, mut other], read) = waiting();
            let theirs = Arc::clone(&marks);
            let second = large(move || theirs.drive(1, &mut other).unwrap());
            super::serve(read, 1);
            assert_eq!(
                marks.drive(0, &mut one).unwrap() + second.join().unwrap(),
                16
            );
            drop(scan);
        })
        .join()
        .unwrap()
    });
}

/// A reader gives the read back while one worker waits and another leaves.
#[test]
fn loom_a_dropped_read_can_be_taken_again() {
    model(|| {
        large(|| {
            let (scan, marks, [mut worker, other], read) = waiting();
            let io = large(move || {
                drop(other);
                let span = read.span();
                drop(read);
                let retry = scan.next_read(1).unwrap();
                assert_eq!(retry.span(), span);
                super::serve(retry, 2);
                scan
            });
            assert_eq!(marks.drive(0, &mut worker).unwrap(), 16);
            drop(io.join().unwrap());
        })
        .join()
        .unwrap()
    });
}

/// One batch needs both, and only one of them ever comes back. The worker may be about to park it.
#[test]
fn loom_a_failure_is_told_before_the_other_read_completes() {
    model(|| {
        large(|| {
            let (scan, marks, [mut worker, _never], mut reads) = {
                let columns = [0, 1].map(|field| super::leaf(&super::plain(), field, 0, 8));
                waiting_for(super::structure(columns.into()), 2)
            };
            let (lost, late) = (reads.pop().unwrap(), reads.pop().unwrap());
            let io = large(move || lost.complete(1, Err(vortex_err!("failed read"))));
            assert!(marks.drive(0, &mut worker).is_err());
            io.join().unwrap();
            drop((late, scan));
        })
        .join()
        .unwrap()
    });
}

/// A task that is being parked while something fails is readied by one of the two.
#[test]
fn loom_a_failure_readies_a_task_once() {
    model(|| {
        let world = World::new();
        let waiter = Waiter::new(0, &world.reads);
        let events = [waiter.subscribe(), waiter.subscribe()];
        let io = events.map(|event| thread::spawn(move || event.fail()));
        let ran = usize::from(waiter.park());
        for worker in io {
            worker.join().unwrap()
        }
        assert_eq!(ran + world.reads.take_woken().len(), 1);
    });
}

/// Two deliveries can straddle parking. Exactly one path makes the explorer ready.
#[test]
fn loom_first_evidence_wakes_once() {
    model(|| {
        let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
        let waiter = Waiter::first(0, &reads);
        let event = waiter.subscribe();
        let delivery = thread::spawn(move || drop(event));
        let other = waiter.subscribe();
        let ready = waiter.park();
        delivery.join().unwrap();
        assert_eq!(usize::from(ready) + reads.take_woken().len(), 1);
        drop(other);
        assert!(reads.take_woken().is_empty());
    });
}

/// A new user can race withdrawal while the first input is already on the way.
/// Either the sibling stays queued or the new user registers it again.
#[test]
fn loom_renewed_demand_keeps_one_sibling() {
    model(|| {
        let world = World::new();
        let bytes = |offset| {
            Need::Bytes(Span {
                object: 0,
                offset,
                len: LEN,
            })
        };
        let cell = Cell::new(vec![bytes(0), bytes(1000)], |_| Ok(Step::Ready((), 8)));
        let first = world.reads.cell(&cell.erase());
        world.ask(&first, Class::Evidence, 0);
        let issued = world.reads.take(1, 0, 0, true).remove(0);
        drop(first);
        let device = Arc::clone(&world);
        let pump = thread::spawn(move || device.pump());
        let next = world.reads.cell(&cell.erase());
        world.ask(&next, Class::Required, 0);
        pump.join().unwrap();
        world.complete(issued, Ok(ByteBuffer::zeroed(LEN as usize)));
        world.pump();
        world.batch(0, &next, Until::Done);
        assert!(next.value().is_ok());
        assert_eq!(world.reads.stats().reads, 2);
        drop(next);
        world.reads.close();
        world.assert_empty();
    });
}

/// Delivery may race a wave in which two waiters reach the same byte cell twice.
#[test]
fn loom_shared_cell_wakes_both_waiters() {
    model(|| {
        let world = World::new();
        let bytes = Need::Bytes(Span {
            object: 0,
            offset: 0,
            len: LEN,
        });
        let input = Cell::new(vec![bytes], |_| Ok(Step::Ready((), 0)));
        let shared = Need::Value(input.erase());
        let parent = Cell::new(vec![shared.clone(), shared], |_| Ok(Step::Ready((), 0)));
        let slot = world.reads.cell(&parent.erase());
        world.ask(&slot, Class::Speculative, 0);
        let pump = Arc::clone(&world);
        let pump = thread::spawn(move || pump.pump());
        let mut wave = Wave::default();
        let waiters = [0, 1].map(|at| Waiter::new(at, &world.reads));
        for waiter in &waiters {
            wave.push(
                &[&slot],
                Urgency {
                    class: Class::Required,
                    at: 0,
                },
                Some(waiter),
            );
        }
        world.reads.ask(wave, 0);
        for waiter in waiters {
            if waiter.park() {
                world.ran[waiter.at as usize].fetch_add(1, SeqCst);
            }
        }
        pump.join().unwrap();
        world.ready_woken();
        assert_eq!(world.ran(), [1, 1]);
        assert_eq!(world.reads.stats().reads, 1);
    });
}
