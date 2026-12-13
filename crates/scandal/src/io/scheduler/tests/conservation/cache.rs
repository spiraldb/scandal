//! Independent schedulers may have identical local object IDs. Optional
//! retention and exported aliases have different effects on the same pool.
use super::retirement::key;
use super::*;
use crate::budget::{BudgetAcquire, BudgetIntent, CacheTier, S3FifoCache};

fn retained(
    io: &Arc<IoScheduler>,
    ledger: &Arc<Ledger>,
) -> (crate::io::IoScope, Vec<BufferHandle>) {
    let object = io.register(ObjectSpec::nvme("same-key", Some(64)));
    let scope = io.scope();
    let mut requests = ReadBatchBuilder::default();
    requests.add_fetch_retained(ReadTarget::new(object, ByteRead::range(0, 64)), true);
    let batch = scope.submit_batch(&mut scope.session(), requests, Priority::Demand);
    io.issue_reads(None, 1)
        .next()
        .unwrap()
        .1
        .complete(Ok(ledger.read(64)));
    let ReadBatchStep::Ready(Ok(handles)) = batch.poll() else {
        panic!("missing delivery")
    };
    assert_eq!(io.admission().retained_bytes, 64);
    (scope, handles)
}

#[test]
fn shared_pool_reclaims_across_schedulers_and_skips_an_exported_alias() {
    for direct in [false, true] {
        let ledger = Ledger::new(128);
        let pool = SegmentBudget::new(256).with_accountant(ledger.clone());
        let [first, second, driver] = std::array::from_fn(|_| {
            Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())))
        });
        let (_scope_a, exported) = retained(&first, &ledger);
        let (_scope_b, other) = retained(&second, &ledger);
        drop(other);
        assert_eq!(ledger.charged(), 128);
        if direct {
            let BudgetAcquire::Granted(grant) = pool
                .try_acquire_for_checked(64, MemoryPlacement::Host, BudgetIntent::BackgroundDemand)
                .unwrap()
            else {
                panic!("reclaimable peer")
            };
            assert_eq!(ledger.charged(), 128);
            drop(grant);
        } else {
            let target = ReadTarget::new(
                driver.register(ObjectSpec::nvme("same-key", Some(64))),
                ByteRead::range(0, 64),
            );
            let scope = driver.scope();
            let mut session = scope.session();
            let _ = session.submit(target, IoIntent::Fetch(Priority::Demand));
            scope.flush(&mut session);
            let (_, ack) = driver
                .issue_reads(None, 1)
                .next()
                .expect("second cache is evictable");
            assert_eq!(ledger.charged(), 128);
            drop(ack);
        }
        assert_eq!(first.admission().retained_bytes, 0);
        assert_eq!(second.admission().retained_bytes, 0);
        assert_eq!(ledger.charged(), 64);
        assert_eq!(exported[0].as_host().as_slice(), &[5; 64]);
        drop(exported);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn replacing_the_accountant_never_reclaims_the_original_pools_cache() {
    let ledger = Ledger::new(128);
    let original = SegmentBudget::new(128).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(original.clone()),
    ));
    let (scope, handles) = retained(&io, &ledger);
    drop(handles);
    let other = original.clone().with_accountant(Ledger::new(32));
    assert!(other.try_force_acquire(64).is_err());
    assert_eq!(io.admission().retained_bytes, 64);
    assert_eq!(ledger.charged(), 64);
    let grant = original.try_force_acquire(128).unwrap();
    assert_eq!(io.admission().retained_bytes, 0);
    drop((grant, scope));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn clearing_a_paid_index_cannot_deny_a_waiter_between_two_refunds() {
    struct Retry(Arc<IoScheduler>);
    impl Wake for Retry {
        fn wake(self: Arc<Self>) {
            assert_eq!(self.0.issue_reads(None, 1).len(), 0);
        }
    }
    let ledger = Ledger::new(128);
    let budget = SegmentBudget::new(256).with_accountant(ledger.clone());
    let cache = S3FifoCache::for_pool(256, 0, 64, &budget);
    for item in [1u8, 2] {
        let grant = cache.reserve_item(64).unwrap();
        let bytes = grant.attach_host(ByteBuffer::full(item, 64)).unwrap();
        assert!(cache.insert(item, bytes, 64, CacheTier::Data));
    }
    assert_eq!(ledger.charged(), 128);
    let io = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let scope = io.scope();
    let mut b = ReadBatchBuilder::default();
    b.add_fetch(key(&io, "independent", 128));
    let next = scope.submit_batch(&mut scope.session(), b, Priority::Demand);
    let first = budget.waiter();
    let _reg = first
        .register_scoped(Waker::from(Arc::new(Retry(io.clone()))))
        .unwrap();
    cache.clear();
    assert!(first.has_advanced());
    assert!(!next.is_ready());
    assert_eq!(ledger.charged(), 0);
    let (_, ack) = io.issue_reads(None, 1).next().unwrap();
    ack.complete(Ok(ledger.read(128)));
    assert!(matches!(next.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn optional_alignment_cannot_displace_another_schedulers_cache() {
    for passive in [false, true] {
        for late in [false, true] {
            let ledger = Ledger::new(16);
            let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
            let [peer, io] = std::array::from_fn(|_| {
                Arc::new(IoScheduler::new(
                    IoLimits::unlimited(),
                    Some(budget.clone()),
                ))
            });
            let peer_scope = peer.scope();
            let mut peer_session = peer_scope.session();
            let _ = peer_session.submit(key(&peer, "peer", 8), IoIntent::Prefetch);
            peer_scope.flush(&mut peer_session);
            peer.issue_reads(None, 1)
                .next()
                .unwrap()
                .1
                .complete(Ok(ledger.read(8)));
            let scope = io.scope();
            let mut session = scope.session();
            let weak = key(&io, "weak", 8);
            let _ = session.submit(weak, IoIntent::Prefetch);
            scope.flush(&mut session);
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            let align = Alignment::new(8);
            let subscriber = if passive {
                scope.subscribing_child()
            } else {
                scope.speculative_child()
            };
            let join = || {
                let mut b = ReadBatchBuilder::default();
                b.add_fetch(weak.with_alignment(align));
                subscriber.submit_batch(&mut subscriber.session(), b, Priority::Demand)
            };
            let earlier = late.then(join);
            let original = ByteBuffer::copy_from_aligned([1; 9], align).slice_unaligned(1..);
            ack.complete(Ok(ReadResult::new(BufferHandle::new_host(original), None)));
            let listener = earlier.unwrap_or_else(join);
            assert!(matches!(listener.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(peer.admission().retained_bytes, 8);
            assert_eq!(io.admission().retained_bytes, 8);
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            drop((scope, subscriber, peer_scope));
            assert_eq!(ledger.charged(), 0);
        }
    }
}
