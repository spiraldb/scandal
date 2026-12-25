//! Loom models of a slot and the registry: batches that want it, a read that completes, and batches
//! that go away. `World.ran` counts how often each batch would be readied, which must be once.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::*};

use loom::model::Builder;
use loom::thread;
use smallvec::smallvec;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::plan::{Cell, Codec, Inputs, Leaf, Need, Opened, Piece, Plan, Shape, Span, Step};
use crate::reads::{Class, Reads, Urgency, Waiter};
use crate::resolve::{Slot, Sweep, Until, Wave};
use crate::scan::{LinkEstimate, ReadId};

const LEN: u32 = 16;

struct Counting(AtomicUsize);

impl Codec for Counting {
    fn open(&self, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.0.fetch_add(1, SeqCst);
        Ok(Step::Ready(Arc::new(inputs.bytes(0).len()), 64))
    }
    fn decode(&self, _: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> { vortex_bail!("not decoded") }
}

struct World { reads: Arc<Reads>, codec: Arc<Counting>, ran: [AtomicUsize; 2] }

impl World {
    fn new() -> Arc<Self> { Arc::new(Self { reads: Reads::new(LinkEstimate::LOCAL_DISK), codec: Arc::new(Counting(AtomicUsize::new(0))), ran: Default::default() }) }

    fn slot(&self, part: u32) -> Arc<Slot> {
        let inputs = smallvec![Need::Bytes(Span { object: 0, offset: u64::from(part * LEN), len: LEN })];
        let codec: Arc<dyn Codec> = Arc::clone(&self.codec) as _;
        let shape = Some(Shape::Leaf(Leaf { part, inputs, likely: smallvec![], codec }));
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        Slot::leaf(&self.reads, &Arc::new(Plan { rows: 4, dtype, shape, evidence: vec![], refine: None, held: vec![] }), None).0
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
            let ready = sweep.visit(slot, Urgency { class: Class::Required, at }, until, None);
            sweep.finish();
            if ready {
                self.ran[at as usize].fetch_add(1, SeqCst);
                return;
            }
            if !sweep.open(|_| {}) {
                if waiter.park() {
                    assert!(if until == Until::Done { slot.is_done() } else { slot.is_here() }, "readied for nothing");
                    self.ran[at as usize].fetch_add(1, SeqCst);
                }
                return;
            }
            sweep.finish();
            self.ready_woken();
        }
    }

    fn ready_woken(&self) {
        self.reads.take_woken().iter().for_each(|waiter| { self.ran[waiter.at as usize].fetch_add(1, SeqCst); });
    }

    fn pump(&self) {
        for read in self.reads.take(8, 0, 0) {
            self.complete(read.id, Ok(ByteBuffer::zeroed(read.span.len as usize)));
        }
    }

    fn complete(&self, id: ReadId, bytes: VortexResult<ByteBuffer>) {
        assert!(self.reads.complete(id, bytes, 1));
        self.ready_woken();
        self.reads.settled();
    }

    fn ran(&self) -> [usize; 2] { [self.ran[0].load(SeqCst), self.ran[1].load(SeqCst)] }

    /// Nothing is left behind by slots that are gone.
    fn assert_empty(&self) {
        self.pump();
        // Of batches that have gone away.
        self.ready_woken();
        assert!(!self.reads.any_outstanding());
        assert_eq!((self.reads.pending(), self.reads.required(), self.reads.reserved()), (0, 0, 0));
    }
}

/// Loom only branches where it sees two threads use one lock or atomic, and only remembers the last
/// use of each. So a model may explore nothing at all, which looks like success.
fn model(run: impl Fn() + Send + Sync + 'static) {
    let mut builder = Builder::new();
    builder.preemption_bound = Some(3);
    let runs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&runs);
    builder.check(move || { count.fetch_add(1, SeqCst); run() });
    println!("{} interleavings", runs.load(SeqCst));
    assert!(runs.load(SeqCst) > 1);
}

/// Both ask first, and the read may complete before either, in between, or after.
#[test]
fn loom_two_batches_and_a_completion() {
    model(|| {
        let world = World::new();
        let slot = world.slot(0);
        let (other, shared) = (Arc::clone(&world), Arc::clone(&slot));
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
        let (other, shared) = (Arc::clone(&world), Arc::clone(&slot));
        let cancelled = thread::spawn(move || {
            let sweep = &mut Sweep::new(&other.reads, 0, Some(Waiter::new(1, &other.reads)));
            sweep.visit(&shared, Urgency { class: Class::Required, at: 1 }, Until::Here, None);
            sweep.finish();
            drop(shared);
        });
        world.pump();
        cancelled.join().unwrap();
        assert_eq!(world.ran()[0], 1);
        world.batch(1, &slot, Until::Done);
        assert_eq!((world.ran()[1], world.codec.0.load(SeqCst), world.reads.stats().reads), (1, 1, 1));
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
        let bytes = |offset| Need::Bytes(Span { object: 0, offset, len: LEN });
        let private = Cell::new(vec![bytes(1000)], |_| Ok(Step::Ready((), 8)));
        let cell = Cell::new(vec![bytes(0), Need::Value(private.erase())], |_| Ok(Step::Ready((), 8)));
        let slot = world.reads.cell(&cell.erase());
        world.ask(&slot, Class::Evidence, 0);
        let [first] = world.reads.take(1, 0, 0)[..] else { panic!("nothing to read") };
        let device = Arc::clone(&world);
        let device = thread::spawn(move || device.complete(first.id, Err(vortex_err!("injected"))));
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
        let (other, shared) = (Arc::clone(&world), Arc::clone(&slot));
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
        assert_eq!(world.reads.take(1, 0, 0)[0].span.offset, 0);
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
            sweep.visit(slot, Urgency { class: Class::Required, at: 0 }, Until::Here, None);
        }
        sweep.finish();
        let [gone, _kept] = slots;
        drop(gone);
        let idle = Arc::clone(&world);
        let idle = thread::spawn(move || assert!(idle.reads.any_outstanding()));
        assert_eq!(world.reads.take(8, 0, 0).len(), 1);
        idle.join().unwrap();
        assert_eq!(world.reads.pending(), LEN as usize);
    });
}

/// The worker may consume the first notification before or after the second ring.
/// It stops after one batch until another notification is pending.
#[test]
fn loom_delivery_renews_merged_wakes() {
    // A step of a whole scan needs more stack than Loom's main thread has.
    model(|| thread::Builder::new().stack_size(1 << 20).spawn(|| {
        let (scan, pending, read) = super::host::merging_host();
        let io = Arc::clone(&scan);
        let complete = thread::spawn(move || io.complete(read.id, Ok(super::answer(read))));
        let mut ctx = ExecutionCtx::new(super::session());
        let mut deliver = || assert!(matches!(scan.step(&mut ctx), Ok(super::Progress::Batch(_))));
        let early = std::mem::take(&mut *pending.lock());
        if early {
            deliver();
            complete.join().unwrap();
        } else {
            complete.join().unwrap();
            assert!(std::mem::take(&mut *pending.lock()));
            deliver();
        }
        assert!(*pending.lock());
    }).unwrap().join().unwrap());
}

/// Delivery may race a wave in which two waiters reach the same byte cell twice.
#[test]
fn loom_shared_cell_wakes_both_waiters() {
    model(|| {
        let world = World::new();
        let bytes = Need::Bytes(Span { object: 0, offset: 0, len: LEN });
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
            wave.push(&[&slot], Urgency { class: Class::Required, at: 0 }, Some(waiter));
        }
        world.reads.ask(wave, 0);
        for waiter in waiters {
            if waiter.park() { world.ran[waiter.at as usize].fetch_add(1, SeqCst); }
        }
        pump.join().unwrap();
        world.ready_woken();
        assert_eq!(world.ran(), [1, 1]);
        assert_eq!(world.reads.stats().reads, 1);
    });
}
