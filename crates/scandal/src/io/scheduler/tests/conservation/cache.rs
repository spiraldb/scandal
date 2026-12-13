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
    let batch = scope.submit_batch(&mut scope.session(), requests, FetchPriority::Normal);
    io.issue_reads(None, 1)
        .next()
        .unwrap()
        .1
        .complete(Ok(ledger.read(64)));
    let ReadBatchStep::Ready(Ok(handles)) = batch.poll() else {
        panic!("missing delivery")
    };
    assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 64);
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
                .try_acquire_for_checked(64, MemoryPlacement::Host, BudgetIntent::UnrankedDemand)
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
            let _ = session.submit(target, IoIntent::Fetch(FetchPriority::Normal));
            scope.flush(&mut session);
            let (_, ack) = driver
                .issue_reads(None, 1)
                .next()
                .expect("second cache is evictable");
            assert_eq!(ledger.charged(), 128);
            drop(ack);
        }
        assert_eq!(first.resource_snapshot().reclaimable_host_bytes, 0);
        assert_eq!(second.resource_snapshot().reclaimable_host_bytes, 0);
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
    assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 64);
    assert_eq!(ledger.charged(), 64);
    let grant = original.try_force_acquire(128).unwrap();
    assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
    drop((grant, scope));
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn clearing_a_paid_index_cannot_deny_a_waiter_between_two_refunds() {
    struct Retry(
        Arc<IoScheduler>,
        Arc<Ledger>,
        Mutex<Option<crate::sync::WaitRegistration>>,
    );
    impl Wake for Retry {
        fn wake(self: Arc<Self>) {
            // Re-arm once to catch the interval between the end of the
            // first backing's own turn and retirement of the second.
            if self.1.charged() != 0 {
                assert_eq!(self.0.issue_reads(None, 1).len(), 0);
                let mut second = self.2.lock();
                if second.is_none() {
                    *second = self
                        .0
                        .budget()
                        .unwrap()
                        .waiter()
                        .register_scoped(Waker::from(self.clone()));
                }
            }
        }
    }
    for implicit in [false, true] {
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
        let next = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
        let first = budget.waiter();
        let _reg = first
            .register_scoped(Waker::from(Arc::new(Retry(
                io.clone(),
                ledger.clone(),
                Mutex::default(),
            ))))
            .unwrap();
        if implicit {
            drop(cache)
        } else {
            cache.clear()
        }
        assert!(first.has_advanced());
        assert!(!next.is_ready());
        assert_eq!(ledger.charged(), 0);
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        ack.complete(Ok(ledger.read(128)));
        assert!(matches!(next.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn optional_alignment_cannot_displace_another_schedulers_cache() {
    for retain in [false, true] {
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
                let _ =
                    peer_session.submit(key(&peer, "peer", 8), IoIntent::Hint(ReadHint::Prefetch));
                peer_scope.flush(&mut peer_session);
                peer.issue_reads(None, 1)
                    .next()
                    .unwrap()
                    .1
                    .complete(Ok(ledger.read(8)));
                let scope = io.scope();
                let mut session = scope.session();
                let weak = key(&io, "weak", 8);
                let _ = session.submit(weak, IoIntent::Hint(ReadHint::Prefetch));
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
                    b.add_fetch_retained(weak.with_alignment(align), retain);
                    subscriber.submit_batch(&mut subscriber.session(), b, FetchPriority::Normal)
                };
                let earlier = late.then(join);
                let original = ByteBuffer::copy_from_preferred_aligned([1; 9], align, None)
                    .slice_unaligned(1..);
                ack.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(original),
                    None,
                )));
                let listener = earlier.unwrap_or_else(join);
                assert!(matches!(listener.poll(), ReadBatchStep::Ready(Err(_))));
                assert_eq!(peer.resource_snapshot().reclaimable_host_bytes, 8);
                assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 8);
                assert_eq!(io.issue_reads(None, 1).len(), 0);
                drop((scope, subscriber, peer_scope));
                assert_eq!(ledger.charged(), 0);
            }
        }
    }
}

#[test]
fn a_declined_late_subscriber_cannot_retain_the_required_transfer() {
    for hard in [true, false] {
        for passive in [false, true] {
            let ledger = Ledger::new(8);
            let budget = if hard {
                SegmentBudget::new(32).with_accountant(ledger.clone())
            } else {
                SegmentBudget::new(16)
            };
            let _occupied = (!hard).then(|| budget.try_force_acquire(8).unwrap());
            let io = Arc::new(IoScheduler::new(
                IoLimits::unlimited(),
                Some(budget.clone()),
            ));
            let owner = io.scope();
            let weak = key(&io, "required", 8);
            let mut reads = ReadBatchBuilder::default();
            reads.add_fetch(weak);
            let required = owner.submit_batch(&mut owner.session(), reads, FetchPriority::Normal);
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();

            let subscriber = if passive {
                owner.subscribing_child()
            } else {
                owner.speculative_child()
            };
            let align = Alignment::new(8);
            let mut reads = ReadBatchBuilder::default();
            reads.add_fetch_retained(weak.with_alignment(align), true);
            let optional =
                subscriber.submit_batch(&mut subscriber.session(), reads, FetchPriority::Normal);
            let original =
                ByteBuffer::copy_from_preferred_aligned([1; 9], align, None).slice_unaligned(1..);
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(original),
                None,
            )));
            assert!(matches!(optional.poll(), ReadBatchStep::Ready(Err(_))));
            assert!(matches!(required.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
            assert_eq!(ledger.charged(), 0);
            assert_eq!(budget.total_bytes(), if hard { 0 } else { 8 });
            drop(subscriber);
        }
    }
}

#[test]
fn rejected_retention_does_not_enlarge_an_independent_gap_hint() {
    for retain in [false, true] {
        let pool = SegmentBudget::new(32);
        let _busy = pool.try_force_acquire(16).unwrap();
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
        let object = io.register(ObjectSpec::nvme("gap", Some(16)));
        let first = ReadTarget::new(object, ByteRead::range(0, 8));
        let last = ReadTarget::new(object, ByteRead::range(15, 1));
        let hints = io.scope();
        let mut h = hints.session();
        let _ = h.submit(last, IoIntent::Hint(ReadHint::Announce));
        hints.flush(&mut h);
        let owner = io.scope();
        let mut reads = ReadBatchBuilder::default();
        reads.add_fetch(first);
        reads.add_fetch(last);
        let batch = owner.submit_batch(&mut owner.session(), reads, FetchPriority::Normal);
        let (pr, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(pr.read.len(), 16);
        let child = owner.speculative_child();
        let mut reads = ReadBatchBuilder::default();
        let align = Alignment::new(8);
        reads.add_fetch_retained(first.with_alignment(align), retain);
        let join = child.submit_batch(&mut child.session(), reads, FetchPriority::Normal);
        let weak =
            ByteBuffer::copy_from_preferred_aligned([1; 17], align, None).slice_unaligned(1..);
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(weak),
            None,
        )));
        assert!(matches!(join.poll(), ReadBatchStep::Ready(Err(_))));
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
        assert_eq!(pool.total_bytes(), 16);
    }
}

#[test]
fn late_alignment_reopens_all_siblings_before_a_direct_batch_can_pin_the_slab() {
    for (same_member, reverse) in [(false, false), (false, true), (true, false)] {
        let len = if same_member { 8 } else { 16 };
        let ledger = Ledger::new(len);
        let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let owner = io.scope();
        let obj = io.register(ObjectSpec::nvme("siblings", Some(16)));
        let first = ReadTarget::new(obj, ByteRead::range(0, 8));
        let last = ReadTarget::new(obj, ByteRead::range((len - 8) as u64, 8));
        let mut reads = ReadBatchBuilder::default();
        reads.add_fetch(first);
        if !same_member {
            reads.add_fetch(last);
        }
        let wave = owner.submit_batch(&mut owner.session(), reads, FetchPriority::Normal);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), len);
        let (first, last) = if reverse {
            (last, first)
        } else {
            (first, last)
        };
        let hint = owner.speculative_child();
        let mut optional = ReadBatchBuilder::default();
        optional.add_fetch(first.with_alignment(Alignment::new(8)));
        let listener = hint.submit_batch(&mut hint.session(), optional, FetchPriority::Normal);
        let retain = io.scope();
        if same_member {
            let mut session = retain.session();
            let _ = session.submit(
                first.with_alignment(Alignment::new(8)),
                IoIntent::Hint(ReadHint::Prefetch),
            );
            retain.flush(&mut session);
        }
        let mut required = ReadBatchBuilder::default();
        let align = Alignment::new(16);
        required.add_fetch(last.with_alignment(align));
        let required = owner.submit_batch(&mut owner.session(), required, FetchPriority::Normal);
        let host = ByteBuffer::copy_from_preferred_aligned(vec![3; len + 1], align, None)
            .slice_unaligned(1..);
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(host),
            None,
        )));
        assert_eq!(ledger.charged(), 0);
        assert!(!wave.is_ready());
        let reads = io.issue_reads(None, 2);
        assert_eq!(reads.len(), len / 8);
        for (read, ack) in reads {
            assert_eq!(read.read.len(), 8);
            let bytes = if read.read == last.read {
                assert_eq!(read.read.alignment(), align);
                ByteBuffer::copy_from_aligned([3; 8], align)
            } else {
                ByteBuffer::copy_from_preferred_aligned([3; 9], align, None).slice_unaligned(1..)
            };
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(bytes),
                None,
            )));
        }
        let ReadBatchStep::Ready(Ok(out)) = required.poll() else {
            panic!("required read lost to optional listener")
        };
        assert!(out[0].is_aligned_to(align));
        assert!(matches!(wave.poll(), ReadBatchStep::Ready(Ok(_))));
        assert_eq!(
            matches!(listener.poll(), ReadBatchStep::Ready(Ok(_))),
            same_member
        );
        drop((out, owner, hint, retain));
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn a_weaker_covering_slab_does_not_hide_or_retire_a_live_owners_view() {
    let pool = SegmentBudget::new(256);
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())));
    let obj = io.register(ObjectSpec::nvme("overlap", Some(64)));
    let producer = io.scope();
    let consumer = io.scope();
    let fetch = |scope: &crate::io::IoScope, read| {
        let mut batch = ReadBatchBuilder::default();
        batch.add_fetch_retained(ReadTarget::new(obj, read), true);
        scope.submit_batch(&mut scope.session(), batch, FetchPriority::Normal)
    };
    let align = Alignment::new(8);
    let original = ByteRead::range_aligned(8, 8, align);
    for read in [
        original,
        ByteRead::range(7, 9),
        ByteRead::range(24, 8),
        ByteRead::range(32, 8),
    ] {
        let batch = fetch(&producer, read);
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let bytes = ByteBuffer::copy_from_aligned(vec![3; read.len()], read.alignment());
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(bytes),
            None,
        )));
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
        if read == original {
            assert!(matches!(
                fetch(&consumer, read).poll(),
                ReadBatchStep::Ready(Ok(_))
            ));
        }
        let passive = consumer.subscribing_child();
        let ReadBatchStep::Ready(Ok(out)) = fetch(&passive, original).poll() else {
            panic!("lost retained view")
        };
        assert!(out[0].is_aligned_to(align));
    }
    drop(producer);
    assert_eq!(pool.total_bytes(), 8);
    drop(consumer);
    assert_eq!(pool.total_bytes(), 0);
}
