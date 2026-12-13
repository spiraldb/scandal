//! The reference ledger counts actual host allocations. Only issued
//! reads and their surviving aliases should spend host credit.
use super::*;
use crate::io::read_batch::unclaimed::{BatchClaimResult, ParkedPulls};
use crate::io::{IoSession, ReadBatch};

fn worker_wave(session: &mut IoSession, keys: &[ReadTarget]) -> ReadBatch {
    let batch = ReadBatch::stage(
        session,
        FetchPriority::Normal,
        keys.iter().map(|key| (*key, MemoryPlacement::Host, false)),
    );
    batch.track();
    batch
}

fn claim_retry(wave: ReadBatch, session: &mut IoSession) -> ReadBatch {
    let BatchClaimResult::Restaged {
        batch,
        retained,
        bytes,
    } = wave.claim(session).unwrap()
    else {
        panic!("expected a whole input retry")
    };
    assert_eq!(retained, 0);
    assert_eq!(bytes, 8);
    batch
}

#[test]
fn two_active_partial_waves_cannot_deadlock_each_other() {
    for shared_pull in [true, false] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 2), Some(budget.clone())));
        let scope = io.scope();
        let a = budget.input_wait(&Arc::new(WaitQueue::new()));
        let b = if shared_pull {
            a.clone()
        } else {
            budget.input_wait(&Arc::new(WaitQueue::new()))
        };
        let mut one = scope.session();
        let mut two = scope.session();
        let key = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(4))),
                ByteRead::range(0, 4),
            )
        };
        let ka = [key("a1"), key("a2")];
        let kb = [key("b1"), key("b2")];
        let wa = worker_wave(&mut one, &ka);
        let wb = worker_wave(&mut two, &kb);
        scope.flush(&mut one);
        scope.flush(&mut two);
        wa.sponsor(&a);
        wb.sponsor(&b);
        for id in [one.id(), two.id()] {
            let (read, ack) = io.issue_reads(Some(id), 1).next().unwrap();
            assert_eq!(read.read.len(), 4);
            ack.complete(Ok(ledger.read(4)));
        }
        assert_eq!(ledger.charged(), 8);
        assert_eq!((wa.remaining(), wb.remaining()), (1, 1));
        // A single refund can fund the next read. Complete it before
        // asking for another, then force both waves into retry together.
        for _ in 0..2 {
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(4)));
        }
        assert!(wa.is_ready() && wb.is_ready());
        assert!(budget.reclaim_unclaimed(None, || false).0);
        a.invalidate();
        b.invalidate();
        let ra = claim_retry(wa, &mut one);
        let rb = claim_retry(wb, &mut two);
        scope.flush(&mut one);
        scope.flush(&mut two);
        assert_eq!(ledger.charged(), 0);
        let a = budget.input_wait(&Arc::new(WaitQueue::new()));
        let b = if shared_pull {
            a.clone()
        } else {
            budget.input_wait(&Arc::new(WaitQueue::new()))
        };
        ra.sponsor(&a);
        rb.sponsor(&b);
        for (session, wave, keys) in [(&mut one, ra, ka), (&mut two, rb, kb)] {
            let (read, ack) = io
                .issue_reads(Some(session.id()), 1)
                .next()
                .expect("fund first physical read");
            assert!(keys.iter().any(|k| k.object == read.object));
            assert_eq!(ledger.charged(), 4);
            assert_eq!(io.in_flight_bytes(), 4);
            ack.complete(Ok(ledger.read(4)));
            let (other, ack) = io
                .issue_reads(Some(session.id()), 1)
                .next()
                .expect("remaining sibling");
            assert_ne!(other.object, read.object);
            assert!(keys.iter().any(|k| k.object == other.object));
            ack.complete(Ok(ledger.read(4)));
            let BatchClaimResult::Ready(out, _) = wave.claim(session).unwrap() else {
                panic!("unbounded replay")
            };
            assert_eq!(out.len(), 2);
            assert_eq!(out[0].0.0, keys[0]);
            assert_eq!(out[1].0.0, keys[1]);
            drop(out);
        }
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn a_direct_batch_never_spends_its_second_slots_credit_on_an_announcement() {
    for late in [false, true] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(32).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let a = io.register(ObjectSpec::object_storage("a", Some(8)));
        let b = io.register(ObjectSpec::nvme("b", Some(4)));
        let first = ReadTarget::new(a, ByteRead::range(0, 4));
        let neighbor = ReadTarget::new(a, ByteRead::range(4, 4));
        let other = ReadTarget::new(b, ByteRead::range(0, 4));
        let mut session = scope.session();
        let earlier = late.then(|| {
            let wave = worker_wave(&mut session, &[first, neighbor]);
            scope.flush(&mut session);
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.read.len(), 8);
            (wave, ack)
        });
        let mut direct = ReadBatchBuilder::default();
        direct.add_fetch(first);
        direct.add_fetch(other);
        direct.add_announce(neighbor);
        let batch = scope.submit_batch(&mut session, direct, FetchPriority::Normal);
        if let Some((wave, ack)) = earlier {
            ack.complete(Ok(ledger.read(8)));
            drop(wave);
        }
        for _ in 0..2 {
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.read.len(), 4);
            ack.complete(Ok(ledger.read(4)));
        }
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
        drop(scope);
        assert_eq!(ledger.charged(), 0);
    }
}

#[test]
fn independent_waves_do_not_inflate_the_minimum_working_set() {
    for size in [4, 8] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let mut session = scope.session();
        let owner = io.register(ObjectSpec::object_storage("slab", Some(8)));
        let neighbor = ReadTarget::new(owner, ByteRead::range(0, 4));
        let first = ReadTarget::new(owner, ByteRead::range(4, 4));
        let other = io.register(ObjectSpec::nvme("other", Some(8)));
        let last = ReadTarget::new(other, ByteRead::range(0, size));
        let batch = worker_wave(&mut session, &[first, last]);
        let paused = worker_wave(&mut session, &[neighbor]);
        scope.flush(&mut session);
        let wake = Arc::new(WaitQueue::new());
        let pull = budget.input_wait(&wake);
        batch.sponsor(&pull);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read, first.read);
        ack.complete(Ok(ledger.read(4)));
        drop(paused);
        let (next, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(next.object, other);
        ack.complete(Ok(ledger.read(size as usize)));
        pull.invalidate();
        if size == 4 {
            assert!(matches!(
                batch.claim(&mut session),
                Ok(BatchClaimResult::Ready(..))
            ));
        } else {
            let BatchClaimResult::Restaged { batch, bytes, .. } =
                batch.claim(&mut session).unwrap()
            else {
                panic!("partial claim must yield")
            };
            assert_eq!(bytes, 4 + u64::from(size));
            assert_eq!(ledger.charged(), 0);
            scope.flush(&mut session);
            let pull = budget.input_wait(&wake);
            batch.sponsor(&pull);
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(read.read.len())));
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            assert!(batch.is_ready());
            assert!(batch.claim(&mut session).is_err());
        }
        pull.invalidate();
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

// Exercise late joins after reclaim, through the same public session flush
// and physical admission path as an ordinary scan.
#[test]
fn overlapping_retries_only_pay_for_the_transfers_they_issue() {
    for (shared, contested) in [(true, false), (false, false), (true, true), (false, true)] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 2), Some(budget.clone())));
        let scope = io.scope();
        let a = budget.input_wait(&Arc::new(WaitQueue::new()));
        let b = if shared {
            a.clone()
        } else {
            budget.input_wait(&Arc::new(WaitQueue::new()))
        };
        let mut one = scope.session();
        let mut two = scope.session();
        let key = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(4))),
                ByteRead::range(0, 4),
            )
        };
        let [x, y, z] = [key("X"), key("Y"), key("Z")];
        let restage = |session: &mut IoSession, keys: &[ReadTarget]| {
            let wave = worker_wave(session, keys);
            scope.flush(session);
            for (_, ack) in io.issue_reads(Some(session.id()), 2) {
                ack.complete(Ok(ledger.read(4)));
            }
            assert!(wave.is_ready());
            assert!(budget.reclaim_unclaimed(None, || false).0);
            claim_retry(wave, session)
        };
        let wa = restage(&mut one, &[x, y]);
        let wb = restage(&mut two, &[y, z]);
        let mut first = scope.session();
        let _ = first.submit(x, IoIntent::Fetch(FetchPriority::Normal));
        if contested {
            let _ = first.submit(z, IoIntent::Fetch(FetchPriority::Normal));
        }
        scope.flush(&mut first);
        scope.flush(&mut two);
        scope.flush(&mut one);
        wa.sponsor(&a);
        wb.sponsor(&b);
        let (read, ack) = io.issue_reads(Some(one.id()), 1).next().unwrap();
        assert_eq!(read.object, x.object);
        assert_eq!(ledger.charged(), 4);
        ack.complete(Ok(ledger.read(4)));
        if contested {
            let (read, ack) = io.issue_reads(Some(first.id()), 1).next().unwrap();
            assert_eq!(read.object, z.object);
            ack.complete(Ok(ledger.read(4)));
            assert_eq!(ledger.charged(), 8);
        }
        drop(first);
        let (read, ack) = io
            .issue_reads(None, 1)
            .next()
            .expect("Y can be issued from either session");
        assert_eq!(read.object, y.object);
        ack.complete(Ok(ledger.read(4)));
        assert!(matches!(
            wa.claim(&mut one),
            Ok(BatchClaimResult::Ready(..))
        ));
        assert_eq!(ledger.charged(), 4);
        let wb = if contested {
            // X was protected despite B being the first Y subscriber.
            // B lost Z, so release the shared Y before restoring its set.
            let retry = claim_retry(wb, &mut two);
            retry.sponsor(&b);
            assert_eq!(ledger.charged(), 0);
            scope.flush(&mut two);
            let reads = io.issue_reads(None, 2);
            assert_eq!(reads.len(), 2);
            for (_, ack) in reads {
                ack.complete(Ok(ledger.read(4)));
            }
            retry
        } else {
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.object, z.object);
            ack.complete(Ok(ledger.read(4)));
            wb
        };
        assert!(matches!(
            wb.claim(&mut two),
            Ok(BatchClaimResult::Ready(..))
        ));
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn recovery_uses_the_resolved_key_and_never_pins_a_late_slab() {
    let ledger = Ledger::new(8);
    let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
    let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
    let scope = io.scope();
    let mut session = scope.session();
    let slab = io.register(ObjectSpec::object_storage("coalesced", Some(8)));
    let x = ReadTarget::new(slab, ByteRead::range(0, 4));
    let y = ReadTarget::new(
        io.register(ObjectSpec::nvme("suffix", Some(4))),
        ByteRead::suffix(64),
    );
    let wave = worker_wave(&mut session, &[x, y]);
    scope.flush(&mut session);
    for _ in 0..2 {
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), 4);
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::copy_from_aligned([1; 4], read.read.alignment())),
            None,
        )));
    }
    assert!(budget.reclaim_unclaimed(None, || false).0);
    let BatchClaimResult::Restaged { batch, .. } = wave.claim(&mut session).unwrap() else {
        panic!("must retry")
    };
    let mut other = ReadBatchBuilder::default();
    other.add_fetch(x);
    other.add_fetch(ReadTarget::new(slab, ByteRead::range(4, 4)));
    let other = scope.submit_batch(&mut scope.session(), other, FetchPriority::Normal);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 8);
    scope.flush(&mut session);
    let pull = budget.input_wait(&Arc::new(WaitQueue::new()));
    batch.sponsor(&pull);
    ack.complete(Ok(ledger.read(8)));
    assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
    for _ in 0..2 {
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), 4);
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::copy_from_aligned([1; 4], read.read.alignment())),
            None,
        )));
    }
    let BatchClaimResult::Ready(out, _) = batch.claim(&mut session).unwrap() else {
        panic!("unexpected further retry")
    };
    assert_eq!(out[1].0.0, y);
    drop(out);
    assert_eq!(ledger.charged(), 0);
}

#[test]
fn a_denial_separates_old_and_new_pulls_across_a_shared_group() {
    for two_parked in [true, false] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let pull = || budget.input_wait(&Arc::new(WaitQueue::new()));
        let mut one = scope.session();
        let mut two = scope.session();
        let key = |name| {
            ReadTarget::new(
                io.register(ObjectSpec::nvme(name, Some(8))),
                ByteRead::range(0, 8),
            )
        };
        let first = worker_wave(&mut one, &[key("incumbent")]);
        scope.flush(&mut one);
        let complete = |session: &IoSession| {
            let (_, ack) = io
                .issue_reads(Some(session.id()), 1)
                .next()
                .expect("funded");
            ack.complete(Ok(ledger.read(8)));
        };
        complete(&one);
        assert!(budget.reclaim_unclaimed(None, || false).0);
        let ready = claim_retry(first, &mut one);
        scope.flush(&mut one);
        let owner = pull();
        ready.sponsor(&owner);
        complete(&one);
        owner.invalidate();

        let contender = worker_wave(&mut two, &[key("contender")]);
        let peer = worker_wave(&mut one, &[key("peer")]);
        scope.flush(&mut two);
        scope.flush(&mut one);
        let old = pull();
        let simultaneous = pull();
        let group = ParkedPulls::new(&old);
        assert!(contender.sponsor_payload(&old, Some(&group)));
        if two_parked {
            assert!(peer.sponsor_payload(&old, Some(&group)));
            assert!(group.join(&simultaneous));
        }
        // A complete retry gets its chance even if several drivers try
        // to fund a different session first.
        assert_eq!(io.issue_reads(Some(two.id()), 1).len(), 0);
        assert!(!old.pending());
        if two_parked {
            assert_eq!(io.issue_reads(Some(two.id()), 1).len(), 0);
            assert!(!simultaneous.pending());
        }
        assert_eq!(ledger.charged(), 8);
        let later = pull();
        assert!(!group.join(&later));
        assert!(contender.sponsor(&later));
        // The peer still owns this group. One re-registration must prune
        // expired waits for the whole group, even if the peer stays idle.
        assert_eq!(Arc::weak_count(&old), 0);
        assert_eq!(Arc::weak_count(&simultaneous), 0);
        complete(&two);
        assert!(matches!(
            contender.claim(&mut two),
            Ok(BatchClaimResult::Ready(..))
        ));
        drop((peer, ready));
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}
