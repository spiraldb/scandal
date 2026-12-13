//! Independent accounting at the host boundary. The ledger knows only
//! granted bytes and actual allocation destruction, never scheduler state.
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};
use std::thread;

use crate::budget::segment_budget::InputWait;
use bytes::Bytes;
use parking_lot::Mutex;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_err};

use crate::budget::{HostMemoryAccountant, SegmentBudget};
use crate::io::read_batch::InputPull;
use crate::io::{
    ByteRead, DeviceId, IoIntent, IoLimits, IoScheduler, MemoryPlacement, ObjectIdentity,
    ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadResult, ReadTarget,
};
use crate::sync::WaitQueue;

#[derive(Debug)]
struct Ledger {
    limit: usize,
    used: AtomicUsize,
    allocations: AtomicUsize,
}

impl Ledger {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
            allocations: AtomicUsize::new(0),
        })
    }
    fn charged(&self) -> usize {
        self.used.load(Ordering::SeqCst)
    }
    fn read(self: &Arc<Self>, n: usize) -> ReadResult {
        let live = self.allocations.fetch_add(n, Ordering::SeqCst) + n;
        assert!(self.charged() >= live);
        let buffer = ByteBuffer::from(Bytes::from_owner(Allocation {
            bytes: vec![5; n],
            ledger: self.clone(),
        }));
        ReadResult::new(BufferHandle::new_host(buffer), None)
    }
}

impl HostMemoryAccountant for Ledger {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        self.used
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                n.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .map(|_| ())
            .map_err(|_| vortex_err!("test host ceiling"))
    }
    fn shrink(&self, bytes: usize) {
        let before = self.used.fetch_sub(bytes, Ordering::SeqCst);
        assert!(before >= bytes + self.allocations.load(Ordering::SeqCst));
    }
}

struct Allocation {
    bytes: Vec<u8>,
    ledger: Arc<Ledger>,
}

impl AsRef<[u8]> for Allocation {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Allocation {
    fn drop(&mut self) {
        self.ledger
            .allocations
            .fetch_sub(self.bytes.len(), Ordering::SeqCst);
    }
}

#[test]
fn a_batch_cannot_wait_for_the_bytes_in_its_own_filled_slot() {
    for hard in [64, 128] {
        let ledger = Ledger::new(hard);
        let budget = SegmentBudget::new(64).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(
            IoLimits::new(64, 1),
            Some(budget.clone().with_host_io_reservation(true)),
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named("two"),
            1,
            None,
            Some(128),
        ));
        let mut b = ReadBatchBuilder::default();
        for offset in [0, 64] {
            b.add_fetch(ReadTarget::new(obj, ByteRead::range(offset, 64)));
        }
        let batch = scope.submit_batch(&mut session, b, Priority::Demand);
        let (_, first) = io.issue_reads(None, 2).next().unwrap();
        assert_eq!(budget.total_bytes(), 64);
        first.complete(Ok(ledger.read(64)));
        assert_eq!(ledger.charged(), 64);
        assert_eq!(budget.resident_bytes(), 64);
        assert_eq!(io.in_flight_reads(), 0);
        let mut second = io.issue_reads(None, 2);
        if hard == 64 {
            assert_eq!(second.len(), 0);
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        } else {
            let (_, ack) = second.next().unwrap();
            assert_eq!(ledger.charged(), 128);
            ack.complete(Ok(ledger.read(64)));
            let ReadBatchStep::Ready(Ok(out)) = batch.poll() else {
                panic!("must finish")
            };
            assert_eq!(out.len(), 2);
            assert_eq!(ledger.charged(), 128);
        }
        assert!(!io.has_live_io());
        assert_eq!(ledger.charged(), 0);
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 64)),
            IoIntent::Fetch(Priority::Demand),
        );
        scope.flush(&mut session);
        assert_eq!(io.issue_reads(None, 1).len(), 1);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn exported_typed_slice_keeps_one_grant_after_all_execution_owners_retire() {
    let ledger = Ledger::new(64);
    let bytes = {
        let budget = SegmentBudget::new(128).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let obj = io.register(ObjectSpec::nvme("export", Some(64)));
        let scope = io.scope();
        let mut b = ReadBatchBuilder::default();
        let alignment = Alignment::of::<i32>();
        b.add_fetch_retained(
            ReadTarget::new(obj, ByteRead::range_aligned(0, 64, alignment)),
            true,
        );
        let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let original = ByteBuffer::copy_from_aligned([7; 64], alignment);
        let address = original.as_ptr();
        ack.complete(Ok(ReadResult::new(BufferHandle::new_host(original), None)));
        assert_eq!(io.admission().retained_bytes, 64);
        assert_eq!(ledger.charged(), 64);
        let ReadBatchStep::Ready(Ok(out)) = batch.poll() else {
            panic!("missing delivery")
        };
        let typed = Buffer::<i32>::from_byte_buffer(out[0].as_host().clone());
        let slice = typed.slice(1..2).into_bytes();
        assert_eq!(slice.as_ptr(), address.wrapping_add(4));
        assert!(io.unregister(obj));
        assert_eq!(io.admission().retained_bytes, 0);
        slice
    };
    assert_eq!(ledger.charged(), 64);
    thread::spawn(move || {
        assert_eq!(&bytes[..], &[7; 4]);
        drop(bytes);
    })
    .join()
    .unwrap();
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn retired_and_rejected_backings_die_before_the_grant_is_refunded() {
    for retire in [true, false] {
        let ledger = Ledger::new(64);
        let budget = SegmentBudget::new(64).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let obj = io.register(ObjectSpec::nvme("invalid", Some(64)));
        let scope = io.scope();
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
        let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        if retire {
            assert!(io.unregister(obj));
        }
        let mut read = ledger.read(64);
        read.object_len = Some(128);
        ack.complete(Ok(read));
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(ledger.charged(), 0);
        assert_eq!(io.in_flight_reads(), 0);
    }
}

#[test]
fn hard_pressure_distinguishes_a_live_producer_from_a_pinned_result() {
    let ledger = Ledger::new(64);
    let budget = SegmentBudget::new(256).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = io.scope();
    let request = |name| {
        let obj = io.register(ObjectSpec::nvme(name, Some(64)));
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
        scope.submit_batch(&mut scope.session(), b, Priority::Demand)
    };
    let active = request("active");
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    let blocked = request("blocked");
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert!(!blocked.is_ready());
    drop(active);
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert!(!blocked.is_ready());
    ack.complete(Ok(ledger.read(64)));
    assert_eq!(ledger.charged(), 0);
    let (_, next) = io.issue_reads(None, 1).next().unwrap();
    next.complete(Ok(ledger.read(64)));
    assert_eq!(ledger.charged(), 64);
    assert!(matches!(blocked.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn reclaim_continues_past_an_exported_alias_in_the_same_stripe() {
    let ledger = Ledger::new(128);
    let budget = SegmentBudget::new(128).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let obj = io.register(ObjectSpec::object_storage("aliases", Some(192)));
    let scope = io.scope();
    let mut session = scope.session();
    let fetch = |offset, retain| {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch_retained(ReadTarget::new(obj, ByteRead::range(offset, 64)), retain);
        scope.submit_batch(&mut scope.session(), b, Priority::Demand)
    };
    let a = fetch(0, true);
    io.issue_reads(None, 1)
        .next()
        .unwrap()
        .1
        .complete(Ok(ledger.read(64)));
    let b = fetch(64, true);
    io.issue_reads(None, 1)
        .next()
        .unwrap()
        .1
        .complete(Ok(ledger.read(64)));
    assert!(matches!(b.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(io.admission().retained_bytes, 128);
    let _ = session.submit(
        ReadTarget::new(obj, ByteRead::range(128, 64)),
        IoIntent::Fetch(Priority::Demand),
    );
    scope.flush(&mut session);
    let (_, ack) = io
        .issue_reads(None, 1)
        .next()
        .expect("second slab was evictable");
    assert_eq!(ledger.charged(), 128);
    assert_eq!(io.admission().retained_bytes, 0);
    drop(a);
    assert_eq!(ledger.charged(), 64);
    drop(ack);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn failed_fanout_discards_dead_aliases_before_waking_another_driver() {
    struct Driver(Arc<IoScheduler>, AtomicUsize);
    impl Wake for Driver {
        fn wake(self: Arc<Self>) {
            let batch = self.0.issue_reads(None, 1);
            self.1.store(batch.len(), Ordering::Release);
        }
    }
    let ledger = Ledger::new(64);
    let budget = SegmentBudget::new(64).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::new(64, 1), Some(budget.clone())));
    let obj = io.register(ObjectSpec::object_storage("short", Some(64)));
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    for offset in [0, 32] {
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(offset, 32)));
    }
    let failed = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 64);
    let other = io.register(ObjectSpec::nvme("next", Some(64)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(other, ByteRead::range(0, 64)));
    let next = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let driver = Arc::new(Driver(io.clone(), AtomicUsize::new(0)));
    let _registration = budget
        .waiter()
        .register_scoped(Waker::from(driver.clone()))
        .unwrap();
    ack.complete(Ok(ledger.read(32)));
    assert!(matches!(failed.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(driver.1.load(Ordering::Acquire), 1);
    assert!(matches!(next.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn late_subscribers_share_one_upgrade_and_cannot_reject_the_original() {
    for limit in [64, 128] {
        let ledger = Ledger::new(limit);
        let budget = SegmentBudget::new(256).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let scope = io.scope();
        let request = |name, read, retain| {
            let object = io.register(ObjectSpec::nvme(name, Some(64)));
            let mut b = ReadBatchBuilder::default();
            b.add_fetch_retained(ReadTarget::new(object, read), retain);
            scope.submit_batch(&mut scope.session(), b, Priority::Demand)
        };
        if limit == 128 {
            let cached = request("old", ByteRead::range(0, 64), true);
            io.issue_reads(None, 1)
                .next()
                .unwrap()
                .1
                .complete(Ok(ledger.read(64)));
            assert!(matches!(cached.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(io.admission().retained_bytes, 64);
        }
        let initial = request("late", ByteRead::range(0, 64), false);
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let late = [8, 16].map(|n| {
            request(
                "late",
                ByteRead::range_aligned(0, 64, Alignment::new(n)),
                false,
            )
        });
        let raw = ByteBuffer::from(
            ByteBuffer::copy_from_aligned([3; 65], Alignment::new(16))
                .into_bytes()
                .slice(1..65),
        );
        let original = raw.as_ptr();
        ack.complete(Ok(ReadResult::new(BufferHandle::new_host(raw), None)));
        let ReadBatchStep::Ready(Ok(plain)) = initial.poll() else {
            panic!("original delivery lost")
        };
        assert_eq!(plain[0].as_host().as_ptr(), original);
        assert_eq!(io.admission().retained_bytes, 0);
        assert_eq!(ledger.charged(), limit);
        let [a, b] = late.map(|batch| batch.poll());
        if limit == 128 {
            let (ReadBatchStep::Ready(Ok(x)), ReadBatchStep::Ready(Ok(y))) = (a, b) else {
                panic!("missing alignment upgrade")
            };
            assert_eq!(x[0].as_host().as_ptr(), y[0].as_host().as_ptr());
            assert!(y[0].is_aligned_to(Alignment::new(16)));
        } else {
            assert!(matches!(a, ReadBatchStep::Ready(Err(_))));
            assert!(matches!(b, ReadBatchStep::Ready(Err(_))));
        }
        drop(plain);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn unwinding_a_refund_cannot_strand_a_physical_slot() {
    struct Panic;
    impl Wake for Panic {
        fn wake(self: Arc<Self>) {
            panic!("injected budget wake")
        }
    }
    let ledger = Ledger::new(128);
    let budget = SegmentBudget::new(128).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(128, 2),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    for name in ["first", "second"] {
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named(name),
            1,
            None,
            Some(64),
        ));
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
    }
    let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let mut issued = io.issue_reads(None, 2);
    let (_, first) = issued.next().unwrap();
    let (other, second) = issued.next().unwrap();
    first.complete(Ok(ledger.read(64)));
    let _reg = budget
        .waiter()
        .register_scoped(Waker::from(Arc::new(Panic)))
        .unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(
            || second.complete(Err(Arc::new(vortex_err!("transport"))))
        ))
        .is_err()
    );
    assert_eq!(
        (io.in_flight_reads(), io.in_flight_bytes(), ledger.charged()),
        (0, 0, 0)
    );
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(other.object, ByteRead::range(0, 64)));
    let _retry = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    assert_eq!(io.issue_reads(None, 1).len(), 1);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn a_device_transfer_cannot_deliver_unfunded_host_memory() {
    let ledger = Ledger::new(64);
    let budget = SegmentBudget::new(64).with_accountant(ledger.clone());
    let dev = DeviceId(1);
    budget.set_device_limit(dev, 64);
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let obj = io.register(ObjectSpec::nvme("device", Some(64)));
    let mut b = ReadBatchBuilder::default();
    b.add_fetch_placed(
        ReadTarget::new(obj, ByteRead::range(0, 64)),
        MemoryPlacement::Device(dev),
    );
    let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(budget.device_in_use_bytes(dev), 64);
    ack.complete(Ok(ReadResult::new(
        BufferHandle::new_host(ByteBuffer::full(3, 64)),
        None,
    )));
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(budget.device_in_use_bytes(dev), 0);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn reclaiming_partial_input_keeps_the_original_failure_and_wait_epoch() {
    let ledger = Ledger::new(128);
    let budget = SegmentBudget::new(128).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(128, 2),
        Some(budget.clone()),
    ));
    let pull = Arc::new(InputPull::default());
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    for name in ["partial", "unfinished"] {
        let obj = io.register(ObjectSpec::nvme(name, Some(64)));
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
    }
    let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    batch.bind_pull(&pull, Some(budget.unclaimed()));
    let mut reads = io.issue_reads(None, 2);
    let (_, a) = reads.next().unwrap();
    let (_, b) = reads.next().unwrap();
    let waiting = batch.waiter().unwrap();
    a.complete(Ok(ledger.read(64)));
    // Reclamation disposes only of the first result. Its sibling
    // retains its credit and its failure must reach this exact waiter.
    assert!(budget.unclaimed().reclaim());
    assert_eq!(ledger.charged(), 64);
    assert!(!waiting.has_advanced());
    assert_eq!(batch.remaining(), 1);
    b.complete(Err(Arc::new(vortex_err!("injected transport fault"))));
    assert!(waiting.has_advanced());
    let Err(err) = batch.claim() else {
        panic!("failed wave was replayed")
    };
    assert!(err.to_string().contains("injected transport fault"));
    assert_eq!((ledger.charged(), io.in_flight_reads()), (0, 0));
    assert!(!io.has_pending_io());
}

#[test]
fn denial_from_an_earlier_pull_cannot_reject_a_new_wait() {
    struct Reject(Mutex<Option<(Arc<InputPull>, Arc<InputWait>)>>);
    impl fmt::Debug for Reject {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Reject")
        }
    }
    impl HostMemoryAccountant for Reject {
        fn try_grow(&self, _bytes: usize) -> VortexResult<()> {
            if let Some((pull, next)) = self.0.lock().take() {
                pull.pause();
                pull.park(next);
            }
            Err(vortex_err!("injected refusal"))
        }
        fn shrink(&self, _bytes: usize) {
            panic!("no grants")
        }
    }
    let host = Arc::new(Reject(Mutex::default()));
    let budget = SegmentBudget::new(128).with_accountant(host.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(128, 2),
        Some(budget.clone()),
    ));
    let pull = Arc::new(InputPull::default());
    let wake = Arc::new(WaitQueue::new());
    pull.park(budget.input_wait(&wake).unwrap());
    *host.0.lock() = Some((pull.clone(), budget.input_wait(&wake).unwrap()));
    let obj = io.register(ObjectSpec::nvme("reentrant", Some(64)));
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
    let batch = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    batch.bind_pull(&pull, Some(budget.unclaimed()));
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert!(!batch.is_ready());
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert!(batch.claim().is_err());
    assert!(!io.has_pending_io());
    pull.pause();
}
