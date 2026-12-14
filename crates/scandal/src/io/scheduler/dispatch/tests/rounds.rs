//! A drain is a bounded visit, even when host callbacks change demand.
use crate::budget::{HostMemoryAccountant, SegmentBudget};
use crate::io::scheduler::tests::Host;
use crate::io::{
    ByteRead, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits, IoScheduler, IoScope,
    MemoryPlacement, ObjectIdentity, ObjectSpec, ReadBatch, ReadBatchBuilder, ReadHint, ReadTarget,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;
use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_err};

#[test]
fn replenishing_the_first_stripe_cannot_monopolize_a_shared_object_slot() {
    for scoped in [false, true] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let _active = budget.try_force_acquire(50).unwrap();
        let io = Arc::new(IoScheduler::new(IoLimits::new(256, 2), Some(budget)));
        let y = io.register(ObjectSpec::nvme("intervening", None));
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named("rotation"),
            1,
            None,
            None,
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let target = |i: u64| ReadTarget::new(obj, ByteRead::range(i << 22, 32));
        let intent = IoIntent::Fetch(FetchPriority::Normal);
        for i in 0..2 {
            let _ = session.submit(target(i), intent);
        }
        scope.flush(&mut session);
        let mut other = scope.session();
        // A session-local drain must skip this pioneer. A global drain
        // attempts it, but it cannot fit beside the outstanding 50 bytes.
        let _ = other.submit(
            ReadTarget::new(obj, ByteRead::range(1024, 60)),
            IoIntent::Fetch(FetchPriority::Pioneer),
        );
        scope.flush(&mut other);
        for i in 0..6 {
            let mut out = Vec::new();
            let issued = if scoped {
                io.take_reads_for_session(session.id(), 2, &mut out)
            } else {
                io.take_reads(2, &mut out)
            };
            assert_eq!(issued, 1);
            let read = out.pop().unwrap();
            let current = ReadTarget::new(obj, ByteRead::range(((i % 2) << 22) + 32 * (i / 2), 32));
            assert_eq!(read.read, current.read);
            // Another target in the same stripe is queued while its only
            // physical slot is occupied, then both stripes become eligible.
            let _ = session.submit(
                ReadTarget::new(obj, ByteRead::range(((i % 2) << 22) + 32 * (i / 2 + 1), 32)),
                intent,
            );
            scope.flush(&mut session);
            let _ = other.submit(ReadTarget::new(y, ByteRead::range(i * 8, 8)), intent);
            scope.flush(&mut other);
            assert_eq!(io.take_reads(1, &mut out), 1);
            assert_eq!(out[0].object, y);
            io.complete(out[0].id, Err(Arc::new(vortex_err!("other"))));
            io.complete(read.id, Err(Arc::new(vortex_err!("retired"))));
        }
    }
}

#[test]
fn a_waiting_pioneer_does_not_hide_a_smaller_request_in_its_stripe() {
    for scoped in [false, true] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let active = budget.try_force_acquire(50).unwrap();
        let io = Arc::new(IoScheduler::new(
            IoLimits::unlimited(),
            Some(budget.clone()),
        ));
        let object = io.register(ObjectSpec::new(
            ObjectIdentity::named("blocked"),
            2,
            None,
            Some(256),
        ));
        let scope = io.scope();
        let mut session = scope.session();
        let first = ReadTarget::new(object, ByteRead::range(0, 60));
        let second = ReadTarget::new(object, ByteRead::range(128, 10));
        let _ = session.submit(first, IoIntent::Fetch(FetchPriority::Pioneer));
        let _ = session.submit(second, IoIntent::Fetch(FetchPriority::Normal));
        scope.flush(&mut session);
        let mut out = Vec::new();
        let n = if scoped {
            io.take_reads_for_session(session.id(), 1, &mut out)
        } else {
            io.take_reads(1, &mut out)
        };
        assert_eq!(n, 1);
        assert_eq!(out[0].read, second.read);
        assert_eq!(io.resource_snapshot().queued_logical_bytes, 60);
        drop(active);
        assert_eq!(io.take_reads(1, &mut out), 1);
        assert_eq!(out[1].read, first.read);
        for read in out {
            io.complete(read.id, Err(Arc::new(vortex_err!("retired"))));
        }
        assert_eq!(budget.total_bytes(), 0);
    }
}

#[derive(Debug, Default)]
struct Limited(AtomicUsize);
impl HostMemoryAccountant for Limited {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        if bytes > 8 {
            self.0.fetch_add(1, Ordering::Relaxed);
            return Err(vortex_err!("oversize"));
        }
        Ok(())
    }
    fn shrink(&self, _: usize) {}
}

struct Retry {
    scope: IoScope,
    target: ReadTarget,
    submitted: Mutex<Option<ReadBatch>>,
}
impl Retry {
    fn submit(&self) -> ReadBatch {
        let mut b = ReadBatchBuilder::default();
        b.add_fetch(self.target);
        self.scope
            .submit_batch(&mut self.scope.session(), b, FetchPriority::Normal)
    }
}
impl Wake for Retry {
    fn wake(self: Arc<Self>) {
        let batch = self.submit();
        *self.submitted.lock() = Some(batch);
    }
}

#[test]
fn pricing_a_lone_hint_keeps_drivers_available_until_commit_or_replacement() {
    let host = Arc::new(Host::default());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(SegmentBudget::new(1024).with_accountant(host.clone())),
    ));
    let object = io.register(ObjectSpec::nvme("hint", Some(64)));
    let scope = io.scope();
    let mut session = scope.session();
    let key = ReadTarget::new(object, ByteRead::range(0, 8));
    let _ = session.submit(key, IoIntent::Hint(ReadHint::Prefetch));
    scope.flush(&mut session);
    let other = io.scope();
    let driver = Arc::clone(&io);
    let (tx, rx) = std::sync::mpsc::channel();
    *host.on_grant.lock() = Some(Box::new(move || {
        assert!(!driver.has_formable_io());
        let needed = driver.needs_driver();
        let parked = driver.driver_waiter();
        let mut sibling = other.session();
        let _ = sibling.submit(
            key.with_alignment(Alignment::new(8)),
            IoIntent::Hint(ReadHint::Announce),
        );
        other.flush(&mut sibling);
        tx.send((needed, parked, other)).unwrap();
    }));
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    let (needed, parked, _sibling) = rx.try_recv().unwrap();
    assert!(needed);
    assert!(parked.has_advanced());
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.alignment(), Alignment::new(8));
    drop(ack);
    assert!(!io.needs_driver());
    assert_eq!(host.charged.load(Ordering::Relaxed), 0);
}

#[test]
fn another_driver_can_retire_after_the_last_hint_leaves_the_queue() {
    for decline in [false, true] {
        let limits = IoLimits::new(if decline { 1 } else { 64 }, 1);
        let io = Arc::new(IoScheduler::new(limits, None));
        let object = io.register(ObjectSpec::nvme("hint", Some(64)));
        let scope = io.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(0, 8)),
            IoIntent::Hint(ReadHint::Prefetch),
        );
        scope.flush(&mut session);
        let parked = io.driver_waiter();
        assert!(io.needs_driver());
        let reads = io.issue_reads(None, 1);
        assert_eq!(reads.len(), usize::from(!decline));
        // No subscriber exists to wake the parked host. A successful
        // transfer belongs entirely to this driver until acknowledgement.
        assert!(!io.needs_driver());
        assert!(parked.has_advanced());
        drop(reads);
        assert_eq!(io.in_flight_reads(), 0);
    }
}

#[test]
fn a_join_survives_until_the_last_sponsor_is_denied() {
    let budget = SegmentBudget::new(1024).with_accountant(Arc::new(Limited::default()));
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let key = ReadTarget::new(
        io.register(ObjectSpec::nvme("shared", None)),
        ByteRead::range(0, 64),
    );
    let scope = io.scope();
    let joining = scope.subscribing_child();
    let mut first = scope.session();
    let mut second = scope.session();
    let mut join = joining.session();
    let fetch = IoIntent::Fetch(FetchPriority::Normal);
    let _ = first.submit(key, fetch);
    scope.flush(&mut first);
    let _ = join.submit(key, fetch);
    joining.flush(&mut join);
    let _ = second.submit(key, fetch);
    scope.flush(&mut second);

    let mut done = Vec::new();
    assert_eq!(io.issue_reads(Some(first.id()), 1).len(), 0);
    assert_eq!(second.poll_completions(&mut done), 0);
    assert_eq!(join.poll_completions(&mut done), 0);
    assert_eq!(first.poll_completions(&mut done), 1);
    assert!(matches!(&done[0].result, Err(e) if e.to_string().contains("oversize")));
    done.clear();

    assert_eq!(io.issue_reads(None, 1).len(), 0);
    assert_eq!(second.poll_completions(&mut done), 1);
    assert!(matches!(&done[0].result, Err(e) if e.to_string().contains("oversize")));
    done.clear();
    assert_eq!(join.poll_completions(&mut done), 1);
    assert!(matches!(&done[0].result, Err(e) if e.to_string().contains("I/O fetch cancelled")));
    assert!(!io.has_pending_io());
}

#[test]
fn session_pricing_cannot_hide_another_sessions_required_refusal() {
    let host = Arc::new(Limited::default());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(SegmentBudget::new(1024).with_accountant(host.clone())),
    ));
    let key = ReadTarget::new(
        io.register(ObjectSpec::nvme("shared", None)),
        ByteRead::range(0, 64),
    );
    let hint = io.scope().speculative_child();
    let mut a = hint.session();
    let _ = a.submit(key, IoIntent::Fetch(FetchPriority::Normal));
    hint.flush(&mut a);
    let required = io.scope();
    let mut b = required.session();
    let _ = b.submit(key, IoIntent::Fetch(FetchPriority::Normal));
    required.flush(&mut b);
    let driver = io.driver_waiter();
    assert_eq!(io.issue_reads(Some(a.id()), 1).len(), 0);
    // Pricing may remove the seed while the global driver registers.
    // A filtered drain must leave it visible or signal the handoff.
    assert!(host.0.load(Ordering::Relaxed) == 0 || driver.has_advanced());
    assert_eq!(io.issue_reads(None, 1).len(), 0);
    let mut done = Vec::new();
    assert_eq!(b.poll_completions(&mut done), 1);
    assert!(done[0].result.is_err());
}

#[test]
fn callback_created_work_cannot_extend_an_admission_turn() {
    let host = Arc::new(Limited::default());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(SegmentBudget::new(1024).with_accountant(host.clone())),
    ));
    let target = |name, n| {
        ReadTarget::new(
            io.register(ObjectSpec::nvme(name, None)),
            ByteRead::range(0, n),
        )
    };
    let retry = Arc::new(Retry {
        scope: io.scope(),
        target: target("denied", 64),
        submitted: Mutex::default(),
    });
    let first = retry.submit();
    let _registration = first
        .waiter()
        .unwrap()
        .register_scoped(retry.clone().into())
        .unwrap();
    let small = target("small", 8);
    let mut session = retry.scope.session();
    let _ = session.submit(small, IoIntent::Fetch(FetchPriority::Normal));
    retry.scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].object, small.object);
    assert_eq!(host.0.load(Ordering::Relaxed), 1);
    assert!(
        retry
            .submitted
            .lock()
            .as_ref()
            .is_some_and(|b| !b.is_ready())
    );
    assert_eq!(io.resource_snapshot().queued_logical_bytes, 64);
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("finished"))));
    drop(retry.submitted.lock().take());
    assert!(!io.has_pending_io());
}

#[test]
fn a_frozen_turn_still_sees_a_sibling_after_priority_changes() {
    let host = Arc::new(Host::default());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(SegmentBudget::new(100).with_accountant(host.clone())),
    ));
    let scope = io.scope();
    let first = ReadTarget::new(
        io.register(ObjectSpec::nvme("first", None)),
        ByteRead::range(0, 8),
    );
    let second = ReadTarget::new(
        io.register(ObjectSpec::nvme("second", None)),
        ByteRead::range(0, 8),
    );
    let mut b = scope.session();
    let _ = b.submit(first, IoIntent::Fetch(FetchPriority::Pioneer));
    let _ = b.submit(second, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut b);
    let mut builder = ReadBatchBuilder::default();
    builder.add_fetch(second);
    let a = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Pioneer);
    *host.on_grant.lock() = Some(Box::new(move || drop(a)));
    let mut reads = Vec::new();
    assert_eq!(io.take_reads_for_session(b.id(), 2, &mut reads), 2);
    assert_eq!(reads[0].priority, DispatchPriority::Pioneer);
    assert_eq!(reads[1].priority, DispatchPriority::Demand);
    for read in reads {
        io.complete(read.id, Err(Arc::new(vortex_err!("finished"))));
    }
    assert!(!io.has_pending_io());
    assert_eq!(host.charged.load(Ordering::Relaxed), 0);
}

#[test]
fn a_memory_wait_does_not_reset_the_byte_window_bypass_limit() {
    for sizes in [&[1, 100, 50][..], &[1, 50, 100, 50], &[1, 50, 100, 50, 100]] {
        let budget = SegmentBudget::new(100).with_host_io_reservation(true);
        let _active = budget.try_force_acquire(60).unwrap();
        let io = Arc::new(IoScheduler::new(IoLimits::new(100, 32), Some(budget)));
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named("limit"),
            32,
            None,
            None,
        ));
        let scope = io.scope();
        let mut session = scope.session();
        for (i, len) in sizes.iter().copied().chain([1; 20]).enumerate() {
            let _ = session.submit_placed(
                ReadTarget::new(obj, ByteRead::range(i as u64 * 128, len)),
                IoIntent::Fetch(FetchPriority::Normal),
                if len == 100 {
                    MemoryPlacement::Device(DeviceId(2))
                } else {
                    MemoryPlacement::Host
                },
            );
        }
        scope.flush(&mut session);
        let mut reads = Vec::new();
        let max = if sizes.len() == 5 { 1 } else { 32 };
        while io.take_reads(max, &mut reads) != 0 {
            assert!(reads.len() <= 9);
        }
        let n = reads.len();
        assert!((2..=9).contains(&n));
        assert_eq!(io.take_reads(32, &mut reads), 0);
        for read in reads {
            io.complete(read.id, Err(Arc::new(vortex_err!("finished"))));
        }
        // Draining the window lets the first device operation advance
        // despite the earlier host-memory wait.
        let mut next = Vec::new();
        assert_eq!(io.take_reads(1, &mut next), 1);
        assert_eq!(next[0].placement, MemoryPlacement::Device(DeviceId(2)));
        assert_eq!(
            next[0].read,
            ByteRead::range(if sizes[1] == 100 { 128 } else { 256 }, 100)
        );
        io.complete(next[0].id, Err(Arc::new(vortex_err!("finished"))));
    }
}

#[test]
fn pure_memory_pressure_does_not_hide_work_beyond_the_byte_lookahead() {
    let budget = SegmentBudget::new(100).with_host_io_reservation(true);
    let _active = budget.try_force_acquire(60).unwrap();
    let io = Arc::new(IoScheduler::new(IoLimits::new(100, 32), Some(budget)));
    let obj = io.register(ObjectSpec::new(
        ObjectIdentity::named("memory"),
        32,
        None,
        None,
    ));
    let scope = io.scope();
    let mut session = scope.session();
    for (i, len) in [50; 20].into_iter().chain([1]).enumerate() {
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(i as u64 * 128, len)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
    }
    scope.flush(&mut session);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(20 * 128, 1));
    io.complete(reads[0].id, Err(Arc::new(vortex_err!("finished"))));
}
