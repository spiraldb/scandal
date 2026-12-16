//! Run the actual format boundary against a hard host ceiling.
use super::*;
use crate::plan::IoContext;
use std::sync::Barrier;

fn key(io: &IoScheduler, name: &str, bytes: u32) -> ReadTarget {
    ReadTarget::new(
        io.register(ObjectSpec::nvme(name, Some(bytes as u64))),
        ByteRead::range(0, bytes),
    )
}

#[test]
fn reclaimed_metadata_preserves_session_slot_order_and_scope_generation() {
    for clear in [false, true] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 2), Some(budget)));
        let scope = io.scope();
        let mut session = scope.session();
        let id = session.id();
        let count = session.flushed_fetches_counter();
        let a = key(&io, "a", 3);
        let b = key(&io, "b", 5);
        let mut metadata =
            IoContext::new(&scope, &mut session).submit_fetch([b, a, b], FetchPriority::Pioneer);
        let ReadBatchStep::Blocked(initial) = metadata.poll() else {
            panic!("initial input")
        };
        for (read, ack) in io
            .issue_reads(Some(id), 2)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            ack.complete(Ok(ledger.read(read.read.len())));
        }
        assert!(initial.has_advanced());
        assert_eq!(ledger.charged(), 8);
        assert_eq!(count.load(Ordering::Acquire), 3);
        let mut driver = scope.session();
        let driver_id = driver.id();
        let mut direct = ReadBatchBuilder::default();
        direct.add_fetch(key(&io, "direct", 8));
        let need = scope.submit_batch(&mut driver, direct, FetchPriority::Normal);
        let (_, ack) = io.issue_reads(Some(driver_id), 1).next().unwrap();
        ack.complete(Ok(ledger.read(8)));
        assert!(matches!(need.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(ledger.charged(), 0);
        if clear {
            scope.clear();
        }
        let mut peer = IoContext::new(&scope, &mut driver).submit_fetch([a], FetchPriority::Normal);
        let ReadBatchStep::Blocked(retry) = metadata.poll() else {
            panic!("replacement must publish before returning")
        };
        if clear {
            assert!(retry.has_advanced());
            assert!(matches!(metadata.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(io.issue_reads(Some(id), 2).len(), 0);
            let (_, ack) = io.issue_reads(Some(driver_id), 1).next().unwrap();
            ack.complete(Ok(ledger.read(3)));
        } else {
            assert_eq!(count.load(Ordering::Acquire), 6);
            let reads = io.issue_reads(Some(id), 2);
            assert_eq!(reads.len(), 2);
            for (read, ack) in reads {
                ack.complete(Ok(ledger.read(read.read.len())));
            }
            assert!(retry.has_advanced());
            let ReadBatchStep::Ready(Ok(out)) = metadata.poll() else {
                panic!("retry did not settle")
            };
            assert_eq!(
                out.iter().map(BufferHandle::len).collect::<Vec<_>>(),
                [5, 3, 5]
            );
        }
        assert!(matches!(peer.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn abandoned_format_replay_withdraws_unissued_and_preserves_inflight_credit() {
    for issue in [false, true] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget)));
        let scope = io.scope();
        let mut session = scope.session();
        let mut cx = IoContext::new(&scope, &mut session);
        let mut one = cx.submit_fetch([key(&io, "footer", 8)], FetchPriority::Pioneer);
        let mut two = cx.submit_fetch([key(&io, "evidence", 8)], FetchPriority::Normal);
        for _ in 0..2 {
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(8)));
        }
        assert!(matches!(two.poll(), ReadBatchStep::Ready(Ok(_))));
        let ReadBatchStep::Blocked(wait) = one.poll() else {
            panic!("expected replay")
        };
        let ack = issue.then(|| io.issue_reads(None, 1).next().unwrap().1);
        assert!(!wait.has_advanced());
        drop(one);
        assert!(wait.has_advanced());
        assert_eq!(ledger.charged(), if issue { 8 } else { 0 });
        assert_eq!(io.issue_reads(None, 1).len(), 0);
        if let Some(ack) = ack {
            ack.complete(Ok(ledger.read(8)));
        }
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn all_contenders_parked_before_a_denial_yield_to_the_same_complete_retry() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget)));
    let scope = io.scope();
    let mut session = scope.session();
    let mut cx = IoContext::new(&scope, &mut session);
    let mut a = cx.submit_fetch([key(&io, "a", 8)], FetchPriority::Normal);
    let mut b = cx.submit_fetch([key(&io, "b", 8)], FetchPriority::Normal);
    let complete = || {
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(ledger.read(8)));
    };
    complete();
    complete();
    assert!(matches!(a.poll(), ReadBatchStep::Blocked(_)));
    complete();
    let mut c = cx.submit_fetch([key(&io, "c", 8)], FetchPriority::Normal);
    let ReadBatchStep::Blocked(wb) = b.poll() else {
        panic!("expected B retry")
    };
    let ReadBatchStep::Blocked(wc) = c.poll() else {
        panic!("expected C wait")
    };
    // B and C can be in different stripes or priced in separate drains.
    for _ in 0..3 {
        assert_eq!(io.issue_reads(None, 3).len(), 0);
    }
    assert!(wb.has_advanced() && wc.has_advanced());
    assert!(matches!(a.poll(), ReadBatchStep::Ready(Ok(_))));
    drop(c);
    assert!(matches!(b.poll(), ReadBatchStep::Blocked(_)));
    complete();
    assert!(matches!(b.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
    assert!(!io.has_pending_io());
}

#[test]
fn a_reentrant_driver_observes_refunds_before_the_first_withdrawal() {
    struct Check(Arc<IoScheduler>, AtomicUsize);
    impl Wake for Check {
        fn wake(self: Arc<Self>) {
            assert!(self.0.budget().unwrap().host_can_release());
            self.1.fetch_add(1, Ordering::SeqCst);
        }
    }
    let ledger = Ledger::new(16);
    let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut session = scope.session();
    let mut cx = IoContext::new(&scope, &mut session);
    let complete = |bytes| {
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(ledger.read(bytes)));
    };
    let mut a = cx.submit_fetch([key(&io, "retry", 8)], FetchPriority::Normal);
    complete(8);
    let displaced = cx.submit_fetch([key(&io, "displace", 16)], FetchPriority::Normal);
    complete(16);
    drop(displaced);
    assert!(matches!(a.poll(), ReadBatchStep::Blocked(_)));
    complete(8);
    let ordinary = cx.submit_fetch([key(&io, "ordinary", 8)], FetchPriority::Normal);
    complete(8);
    let mut contender = cx.submit_fetch([key(&io, "contender", 8)], FetchPriority::Normal);
    let ReadBatchStep::Blocked(wait) = contender.poll() else {
        panic!("expected wait")
    };
    let check = Arc::new(Check(io.clone(), AtomicUsize::new(0)));
    let _registration = wait.register_scoped(Waker::from(check.clone())).unwrap();
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(check.1.load(Ordering::SeqCst), 1);
    ack.complete(Ok(ledger.read(8)));
    assert_eq!(ledger.charged(), 16);
    assert!(!budget.host_can_release());
    drop((ordinary, contender, a));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn retiring_a_format_wait_between_delivery_and_notification_never_loses_the_wake() {
    struct Stop(Barrier);
    impl Wake for Stop {
        fn wake(self: Arc<Self>) {
            self.0.wait();
            self.0.wait();
        }
    }
    for claim in [true, false] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let mut session = scope.session();
        let mut batch = IoContext::new(&scope, &mut session)
            .submit_fetch([key(&io, "footer", 8)], FetchPriority::Normal);
        let ReadBatchStep::Blocked(old) = batch.poll() else {
            panic!("missing wait")
        };
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let stop = Arc::new(Stop(Barrier::new(2)));
        // The publishing pin is released after slot delivery, before notification.
        let _reg = budget
            .waiter()
            .register_scoped(Waker::from(stop.clone()))
            .unwrap();
        let bytes = ledger.read(8);
        thread::scope(|threads| {
            threads.spawn(move || ack.complete(Ok(bytes)));
            stop.0.wait();
            let before = old.has_advanced();
            let result = claim.then(|| batch.poll());
            drop(batch);
            let after = old.has_advanced();
            stop.0.wait();
            assert!(!before && after);
            assert!(!claim || matches!(result, Some(ReadBatchStep::Ready(Ok(_)))));
        });
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn round_robin_pulls_claim_every_retry_before_other_consumers_can_displace_it() {
    for consumers in [3, 4, 8, 16] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget)));
        let scope = io.scope();
        let mut session = scope.session();
        let mut cx = IoContext::new(&scope, &mut session);
        let drain = || {
            if let Some((_, ack)) = io.issue_reads(None, 1).next() {
                ack.complete(Ok(ledger.read(8)));
                true
            } else {
                false
            }
        };
        let mut waves = (0..consumers)
            .map(|i| {
                let batch =
                    cx.submit_fetch([key(&io, &format!("wave-{i}"), 8)], FetchPriority::Normal);
                assert!(drain());
                batch
            })
            .collect::<Vec<_>>();
        let mut reissues = 0;
        for _ in 0..=consumers * 2 {
            waves.retain_mut(|batch| {
                let pending = match batch.poll() {
                    ReadBatchStep::Blocked(_) => true,
                    ReadBatchStep::Ready(result) => {
                        assert_eq!(result.unwrap()[0].len(), 8);
                        false
                    }
                };
                reissues += usize::from(drain());
                pending
            });
            if waves.is_empty() {
                break;
            }
        }
        assert!(
            waves.is_empty(),
            "{} stalled after {reissues} reissues",
            waves.len()
        );
        assert!(reissues <= consumers);
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn skewed_polls_cannot_reissue_the_same_logical_reads_forever() {
    for burst in [2, 3, 32] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget)));
        let scope = io.scope();
        let mut session = scope.session();
        let mut cx = IoContext::new(&scope, &mut session);
        let drain = || {
            if let Some((_, ack)) = io.issue_reads(None, 1).next() {
                ack.complete(Ok(ledger.read(8)));
                true
            } else {
                false
            }
        };
        let mut waves = ["a", "b"].map(|name| {
            let wave = cx.submit_fetch([key(&io, name, 8)], FetchPriority::Normal);
            assert!(drain());
            Some(wave)
        });
        assert!(matches!(
            waves[0].as_mut().unwrap().poll(),
            ReadBatchStep::Blocked(_)
        ));
        assert!(drain());
        let mut successes = 0;
        let mut attempts = 0;
        for wave in [1, 0].into_iter().cycle().take(24) {
            for _ in 0..burst {
                let Some(batch) = &mut waves[wave] else { break };
                let result = batch.poll();
                match result {
                    ReadBatchStep::Ready(result) => {
                        match result {
                            Ok(handles) => {
                                successes += 1;
                                assert_eq!(handles[0].len(), 8);
                            }
                            Err(e) => assert!(e.to_string().contains("memory pressure"), "{e}"),
                        }
                        waves[wave] = None;
                    }
                    ReadBatchStep::Blocked(_) => {}
                }
                if drain() {
                    attempts += 1;
                    break;
                }
            }
        }
        assert!(
            waves.iter().all(Option::is_none),
            "burst {burst}, {attempts} reads without termination"
        );
        assert!(successes >= if burst <= 3 { 2 } else { 1 });
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn reclaim_stops_when_the_actual_transfer_is_funded() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let peer = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
    let scope = io.scope();
    let mut session = scope.session();
    let mut cx = IoContext::new(&scope, &mut session);
    let mut inputs = (0..8)
        .map(|i| cx.submit_fetch([key(&io, &format!("input{i}"), 1)], FetchPriority::Normal))
        .collect::<Vec<_>>();
    let full = io.issue_reads(None, 8);
    assert_eq!(full.len(), 8);
    for (_, ack) in full {
        ack.complete(Ok(ledger.read(1)));
    }
    let direct = peer.scope();
    // More displacements than the per-wave retry ceiling. Each
    // replacement is the newest candidate and yields to its peers.
    for i in 0..16 {
        let mut pulse = ReadBatchBuilder::default();
        pulse.add_fetch(key(&peer, "pressure", 1));
        let need = direct.submit_batch(&mut direct.session(), pulse, FetchPriority::Normal);
        let (_, ack) = peer.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(ledger.read(1)));
        assert!(matches!(need.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(ledger.charged(), 7);
        assert!(matches!(inputs[i % 8].poll(), ReadBatchStep::Blocked(_)));
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(ledger.read(1)));
    }
    for mut input in inputs {
        assert!(matches!(input.poll(), ReadBatchStep::Ready(Ok(_))));
    }
    assert_eq!(ledger.charged(), 0);
}
