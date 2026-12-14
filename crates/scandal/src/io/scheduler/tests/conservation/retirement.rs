//! The reference ledger is independent of wake ordering and demand indexes.
use super::*;
use crate::io::ReadBatch;

pub(super) fn key(io: &IoScheduler, name: &str, bytes: u32) -> ReadTarget {
    ReadTarget::new(
        io.register(ObjectSpec::nvme(name, Some(u64::from(bytes)))),
        ByteRead::range(0, bytes),
    )
}

#[test]
fn equal_priority_direct_join_reactivates_a_dormant_ticket() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(16).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let target = key(&io, "park", 8);
    let wave = ReadBatch::stage(
        &mut session,
        FetchPriority::Normal,
        std::iter::once((target, MemoryPlacement::Host, false)),
    );
    wave.track();
    scope.flush(&mut session);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    assert!(budget.reclaim_unclaimed(None, || false).0);
    let crate::io::read_batch::unclaimed::BatchClaimResult::Restaged { batch, .. } =
        wave.claim(&mut session).unwrap()
    else {
        panic!("not restaged")
    };
    scope.flush(&mut session);
    let driver = io.driver_waiter();
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert!(!driver.has_advanced());
    let mut direct = scope.session();
    let _ = direct.submit(target, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut direct);
    assert!(driver.has_advanced());
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    let mut done = Vec::new();
    assert_eq!(direct.poll_completions(&mut done), 1);
    assert!(done[0].result.is_ok());
    assert!(batch.is_ready());
    drop((done, batch));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn a_panicking_release_wake_cannot_interrupt_session_publication() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(16).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let old = key(&io, "cached", 8);
    let waiting = key(&io, "withdrawing", 8);
    let new = key(&io, "publishing", 8);
    let mut b = ReadBatchBuilder::default();
    b.add_fetch_retained(old, true);
    let first = scope.submit_batch(&mut session, b, FetchPriority::Normal);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    drop(first);
    assert_eq!(ledger.charged(), 8);
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(waiting);
    let withdrawing = scope.submit_batch(&mut session, b, FetchPriority::Normal);
    let wake = withdrawing.waiter().unwrap();
    let _registration = budget
        .waiter()
        .register_scoped(Waker::from(Arc::new(super::faults::Fault)))
        .unwrap();
    session.release(waiting);
    session.release(old);
    let id = session.submit(new, IoIntent::Fetch(FetchPriority::Normal));
    assert!(catch_unwind(AssertUnwindSafe(|| scope.flush(&mut session))).is_err());
    assert!(wake.has_advanced());
    assert!(matches!(withdrawing.poll(), ReadBatchStep::Ready(Err(_))));
    let (read, ack) = io.issue_reads(None, 1).next().expect("new seed published");
    assert_eq!(read.object, new.object);
    ack.complete(Ok(ledger.read(8)));
    let mut done = Vec::new();
    assert_eq!(session.poll_completions(&mut done), 1);
    assert_eq!(done[0].request_id, id);
    drop(done);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn retiring_a_whole_inbox_cannot_reject_a_waiting_read_between_refunds() {
    struct Retry(Arc<IoScheduler>);
    impl Wake for Retry {
        fn wake(self: Arc<Self>) {
            assert_eq!(self.0.issue_reads(None, 1).len(), 0);
        }
    }
    let ledger = Ledger::new(128);
    let budget = SegmentBudget::new(256).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    for name in ["first", "second"] {
        let _ = session.submit(key(&io, name, 64), IoIntent::Fetch(FetchPriority::Normal));
    }
    scope.flush(&mut session);
    for (_, ack) in io.issue_reads(None, 2) {
        ack.complete(Ok(ledger.read(64)));
    }
    assert_eq!(ledger.charged(), 128);
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(key(&io, "independent", 128));
    let next = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
    let first_refund = budget.waiter();
    let _reg = first_refund
        .register_scoped(Waker::from(Arc::new(Retry(io.clone()))))
        .unwrap();
    drop(session);
    assert!(first_refund.has_advanced());
    assert_eq!(ledger.charged(), 0);
    assert!(!next.is_ready());
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(128)));
    assert!(matches!(next.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn weak_cache_alignment_never_increases_the_host_working_set() {
    for (slab, late, hard) in [
        (true, false, true),
        (false, false, true),
        (false, true, true),
        (false, false, false),
        (true, false, false),
    ] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(16);
        let budget = if hard {
            budget.with_accountant(ledger.clone())
        } else {
            budget
        };
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let weak = key(&io, "weak", 8);
        let retained = if slab {
            let mut b = ReadBatchBuilder::default();
            b.add_fetch_retained(weak, true);
            Some(scope.submit_batch(&mut session, b, FetchPriority::Normal))
        } else {
            let _ = session.submit(weak, IoIntent::Hint(ReadHint::Prefetch));
            scope.flush(&mut session);
            None
        };
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let align = Alignment::new(8);
        let strong = ReadTarget::new(weak.object, ByteRead::range_aligned(0, 8, align));
        let client = io.scope();
        let mut demand = client.session();
        let submit = |demand: &mut crate::io::IoSession| {
            let _ = demand.submit(strong, IoIntent::Fetch(FetchPriority::Normal));
            client.flush(demand);
        };
        if late {
            submit(&mut demand);
        }
        let original =
            ByteBuffer::copy_from_preferred_aligned([1; 9], align, None).slice_unaligned(1..);
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(original),
            None,
        )));
        drop(retained);
        if !hard {
            let _ = session.submit(key(&io, "peer", 4), IoIntent::Hint(ReadHint::Prefetch));
            scope.flush(&mut session);
            io.issue_reads(None, 1)
                .next()
                .unwrap()
                .1
                .complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(2, 4)),
                    None,
                )));
            assert_eq!(budget.total_bytes(), 12);
        }
        if !late {
            submit(&mut demand);
        }
        let (read, ack) = io
            .issue_reads(None, 1)
            .next()
            .expect("fresh aligned read fits");
        assert_eq!(read.read.alignment(), align);
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::copy_from_aligned([1; 8], align)),
            None,
        )));
        let mut done = Vec::new();
        assert_eq!(demand.poll_completions(&mut done), 1);
        assert!(done[0].result.as_ref().unwrap().is_aligned_to(align));
        drop((done, session, scope, demand, client));
        assert_eq!(budget.total_bytes(), 0);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn a_worker_claim_during_eviction_invalidates_the_previous_refusal() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(16).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let input = ReadBatch::stage(
        &mut session,
        FetchPriority::Normal,
        std::iter::once((key(&io, "producer", 8), MemoryPlacement::Host, false)),
    );
    input.track();
    scope.flush(&mut session);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    let work = Arc::new(Mutex::new(None));
    let inflight = Arc::clone(&work);
    let queued = Mutex::new(Some((input, session)));
    let driver = Arc::downgrade(&io);
    let cache = Arc::new(move || {
        if let Some((batch, mut session)) = queued.lock().take() {
            let io = driver.upgrade().unwrap();
            let turn = io.budget().unwrap().input_progress_guard();
            let result = batch.claim(&mut session).unwrap();
            *inflight.lock() = Some((result, turn));
        }
        0
    });
    budget.register_cache(&cache);
    let mut builder = ReadBatchBuilder::default();
    builder.add_fetch(key(&io, "waiting", 8));
    let other = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal);
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    let held = work.lock().take().unwrap();
    assert!(
        !other.is_ready(),
        "refusal outlived its snapshot of runnable consumers"
    );
    let wait = budget.waiter();
    drop(held);
    assert!(wait.has_advanced());
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn alternating_completions_allow_claim_without_pinning_an_abandoned_pull() {
    for abandon in [false, true] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let mut session = scope.session();
        let mut stage = |name| {
            let wave = ReadBatch::stage(
                &mut session,
                FetchPriority::Normal,
                std::iter::once((key(&io, name, 8), MemoryPlacement::Host, false)),
            );
            wave.track();
            scope.flush(&mut session);
            wave
        };
        let first = stage("a");
        let second = stage("b");
        let arm = |batch: &ReadBatch| {
            let wait = budget.input_wait(&Arc::new(WaitQueue::new()));
            let waiter = wait.waiter();
            let bridge = batch
                .waiter()
                .unwrap()
                .register_scoped(Waker::from(wait.clone()))
                .unwrap();
            batch.sponsor(&wait);
            (waiter, bridge)
        };
        let complete = || {
            let (_, ack) = io.issue_reads(None, 1).next().expect("ready input");
            ack.complete(Ok(ledger.read(8)));
        };
        let _a = arm(&first);
        let _b = arm(&second);
        complete();
        complete();
        let retry = |batch: ReadBatch, session: &mut crate::io::IoSession| {
            let crate::io::read_batch::unclaimed::BatchClaimResult::Restaged { batch, .. } =
                batch.claim(session).unwrap()
            else {
                panic!("expected replay")
            };
            scope.flush(session);
            batch
        };
        let first = retry(first, &mut session);
        let _a = arm(&first);
        complete();
        let second = retry(second, &mut session);
        let (signal, _b) = arm(&second);
        let (peer, _peer) = arm(&second);
        // A fair driver alternates A, drain, B, drain. B's first
        // drain must not take A's just-completed retry away again.
        assert_eq!(io.issue_reads(None, 1).len(), 0);
        assert!(signal.has_advanced());
        // A peer parked on the same batch before this denial cannot
        // take the completed result on a second drain either.
        assert_eq!(io.issue_reads(None, 1).len(), 0);
        assert!(peer.has_advanced());
        let mut first = Some(first);
        if !abandon {
            assert!(matches!(
                first.take().unwrap().claim(&mut session).unwrap(),
                crate::io::read_batch::unclaimed::BatchClaimResult::Ready(..)
            ));
        }
        let _b = arm(&second);
        complete();
        assert!(matches!(
            second.claim(&mut session).unwrap(),
            crate::io::read_batch::unclaimed::BatchClaimResult::Ready(..)
        ));
        assert_eq!(ledger.charged(), 0);
        drop(first);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn reentrant_single_allocation_drop_finishes_before_a_hard_refusal() {
    struct Reenter(Arc<IoScheduler>);
    impl AsRef<[u8]> for Reenter {
        fn as_ref(&self) -> &[u8] {
            &[0; 8]
        }
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            assert_eq!(self.0.issue_reads(None, 1).len(), 0);
        }
    }
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget)));
    let scope = io.scope();
    let submit = |name| {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(key(&io, name, 8));
        scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal)
    };
    let wave = submit("owner");
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(PhysicalReadResult::new(
        BufferHandle::new_host(ByteBuffer::from(Bytes::from_owner(Reenter(io.clone())))),
        None,
    )));
    let pending = submit("contender");
    drop(wave);
    assert_eq!(ledger.charged(), 0);
    assert!(!pending.is_ready());
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(8)));
    assert!(matches!(pending.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}
