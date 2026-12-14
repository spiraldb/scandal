//! Faults cross the host boundary only after all grants and notifications settle.
use super::*;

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
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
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
    let _retry = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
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
    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(budget.device_active_bytes(dev), 64);
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::full(3, 64)),
        None,
    )));
    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    assert_eq!(budget.device_active_bytes(dev), 0);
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
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    for name in ["partial", "unfinished"] {
        let obj = io.register(ObjectSpec::nvme(name, Some(64)));
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
    }
    let mut session = scope.session();
    let batch = b.submit_into(&mut session, FetchPriority::Normal);
    batch.track();
    scope.flush(&mut session);
    let mut reads = io.issue_reads(None, 2);
    let (_, a) = reads.next().unwrap();
    let (_, b) = reads.next().unwrap();
    let waiting = batch.waiter().unwrap();
    a.complete(Ok(ledger.read(64)));
    // Reclamation disposes only of the first result. Its sibling
    // retains its credit and its failure must reach this exact waiter.
    assert!(budget.reclaim_unclaimed(None, || false).0);
    assert_eq!(ledger.charged(), 64);
    assert!(!waiting.has_advanced());
    assert_eq!(batch.remaining(), 1);
    b.complete(Err(Arc::new(vortex_err!("injected transport fault"))));
    assert!(waiting.has_advanced());
    let Err(err) = batch.claim(&mut scope.session()) else {
        panic!("failed wave was replayed")
    };
    assert!(err.to_string().contains("injected transport fault"));
    assert_eq!((ledger.charged(), io.in_flight_reads()), (0, 0));
    assert!(!io.has_pending_io());
}

#[test]
fn denial_from_an_earlier_pull_cannot_reject_a_new_wait() {
    struct Reject(Mutex<Option<Arc<InputWait>>>);
    impl fmt::Debug for Reject {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Reject")
        }
    }
    impl HostMemoryAccountant for Reject {
        fn try_grow(&self, _bytes: usize) -> VortexResult<()> {
            if let Some(wait) = self.0.lock().take() {
                wait.invalidate();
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
    let obj = io.register(ObjectSpec::nvme("reentrant", Some(64)));
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
    let mut direct = scope.session();
    let _ = direct.submit(
        ReadTarget::new(obj, ByteRead::range(0, 64)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut direct);
    let mut session = scope.session();
    let batch = b.submit_into(&mut session, FetchPriority::Normal);
    batch.track();
    scope.flush(&mut session);
    let earlier = budget.input_wait(&Arc::new(WaitQueue::new()));
    let next = budget.input_wait(&Arc::new(WaitQueue::new()));
    batch.sponsor(&earlier);
    batch.sponsor(&next);
    *host.0.lock() = Some(earlier);
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    let mut done = Vec::new();
    assert_eq!(direct.poll_completions(&mut done), 1);
    assert!(done[0].result.is_err());
    assert!(!batch.is_ready());
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert!(batch.claim(&mut scope.session()).is_err());
    assert!(!io.has_pending_io());
}

pub(super) struct Fault;
impl Wake for Fault {
    fn wake(self: Arc<Self>) {
        panic!("injected wake panic")
    }
}

#[test]
fn failed_transport_commits_inbox_and_reopens_the_object_before_unwind() {
    let ledger = Ledger::new(128);
    let budget = SegmentBudget::new(128).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(128, 2),
        Some(budget.clone()),
    ));
    let obj = io.register(ObjectSpec::new(
        ObjectIdentity::named("one"),
        1,
        None,
        Some(128),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    for start in [0, 64] {
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(start, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
    }
    scope.flush(&mut session);
    let (_, a) = io.issue_reads(None, 2).next().unwrap();
    let _reg = budget
        .waiter()
        .register_scoped(Waker::from(Arc::new(Fault)))
        .unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(
            || a.complete(Err(Arc::new(vortex_err!("io failure"))))
        ))
        .is_err()
    );
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert!(done[0].result.is_err());
    assert_eq!(ledger.charged(), 0);
    let (_, b) = io
        .issue_reads(None, 1)
        .next()
        .expect("a sibling is already queued");
    b.complete(Ok(ledger.read(64)));
    assert_eq!(session.poll_completions(&mut done), 1);
    assert!(done[1].result.is_ok());
    drop(done);
    assert_eq!(ledger.charged(), 0);
}

#[derive(Debug)]
struct Reentrant {
    nested: Mutex<Option<SegmentBudget>>,
    used: AtomicUsize,
}
impl HostMemoryAccountant for Reentrant {
    fn try_grow(&self, n: usize) -> VortexResult<()> {
        let nested = self.nested.lock().take();
        let Some(budget) = nested else {
            return Err(vortex_err!("nested grow rejected"));
        };
        assert!(budget.try_force_acquire(1).is_err());
        self.used.fetch_add(n, Ordering::SeqCst);
        Ok(())
    }
    fn shrink(&self, n: usize) {
        assert_eq!(self.used.fetch_sub(n, Ordering::SeqCst), n);
    }
}

#[test]
fn reentrant_wake_during_growth_cannot_leave_a_grant_unowned() {
    for raw in [false, true] {
        let host = Arc::new(Reentrant {
            nested: Mutex::default(),
            used: AtomicUsize::new(0),
        });
        let budget = SegmentBudget::new(128).with_accountant(host.clone());
        *host.nested.lock() = Some(budget.clone());
        let _reg = budget
            .waiter()
            .register_scoped(Waker::from(Arc::new(Fault)))
            .unwrap();
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let obj = io.register(ObjectSpec::nvme("panic", Some(64)));
        let scope = io.scope();
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
        let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
        let mut out = Vec::new();
        let panic = catch_unwind(AssertUnwindSafe(|| {
            if raw {
                io.take_reads(1, &mut out);
            } else {
                drop(io.issue_reads(None, 1));
            }
        }));
        assert!(panic.is_err());
        assert!(out.is_empty());
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
        assert_eq!(
            (
                budget.total_bytes(),
                io.in_flight_reads(),
                host.used.load(Ordering::SeqCst)
            ),
            (0, 0, 0)
        );
        assert!(!io.has_pending_io());
    }
}

#[test]
fn coalescing_preserves_paid_alignment_and_empty_members_pin_nothing() {
    for empty in [false, true] {
        let ledger = Ledger::new(64);
        let budget = SegmentBudget::new(100).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let obj = io.register(ObjectSpec::object_storage("aligned", Some(64)));
        let scope = io.scope();
        let mut b = ReadBatchBuilder::default();
        if empty {
            b.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 64)));
            b.add_fetch_retained(ReadTarget::new(obj, ByteRead::range(32, 0)), true);
        } else {
            b.add_fetch(ReadTarget::new(
                obj,
                ByteRead::range_aligned(8, 56, Alignment::new(16)),
            ));
            b.add_announce(ReadTarget::new(obj, ByteRead::range(0, 8)));
        }
        let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
        for (read, ack) in io.issue_reads(None, 2) {
            if !empty {
                assert_eq!(read.read, ByteRead::range(8, 56));
            }
            let bytes = ByteBuffer::copy_from_aligned(vec![3; read.read.len()], Alignment::new(16));
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(bytes),
                None,
            )));
        }
        let ReadBatchStep::Ready(Ok(mut out)) = batch.poll() else {
            panic!("delivery did not finish")
        };
        drop(out.remove(0));
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn eviction_unwind_cannot_lose_the_seed_or_its_subscriber() {
    let ledger = Ledger::new(4);
    let budget = SegmentBudget::new(16).with_accountant(ledger.clone());
    let cache = Arc::new(|| panic!("failed eviction"));
    budget.register_cache(&cache);
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = io.scope();
    let object = io.register(ObjectSpec::nvme("evict", Some(8)));
    let submit = |len| {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(ReadTarget::new(object, ByteRead::range(0, len)));
        scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal)
    };
    let refused = submit(8);
    assert!(catch_unwind(AssertUnwindSafe(|| io.issue_reads(None, 1))).is_err());
    assert!(matches!(refused.poll(), ReadBatchStep::Ready(Err(_))));
    assert!(!io.has_live_io());
    let accepted = submit(4);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(4)));
    assert!(matches!(accepted.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn refund_unwind_advances_the_epoch_even_after_export() {
    #[derive(Debug)]
    struct FailingShrink(Arc<Ledger>);
    impl HostMemoryAccountant for FailingShrink {
        fn try_grow(&self, n: usize) -> VortexResult<()> {
            self.0.try_grow(n)
        }
        fn shrink(&self, n: usize) {
            self.0.shrink(n);
            panic!("injected after refund")
        }
    }
    for export in [true, false] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(Arc::new(FailingShrink(ledger.clone())));
        let permit = budget
            .acquire_transfer(
                8,
                MemoryPlacement::Host,
                crate::budget::segment_budget::TransferPolicy::Required,
            )
            .unwrap()
            .unwrap();
        let owner: Box<dyn std::any::Any> = if export {
            let (buf, pin) = permit.publish(ByteBuffer::copy_from([2; 8]));
            drop(pin);
            Box::new(buf)
        } else {
            Box::new(permit)
        };
        let waiter = budget.waiter();
        assert!(catch_unwind(AssertUnwindSafe(|| drop(owner))).is_err());
        assert_eq!(ledger.charged(), 0);
        assert_eq!(budget.total_bytes(), 0);
        assert!(waiter.has_advanced());
    }
}
