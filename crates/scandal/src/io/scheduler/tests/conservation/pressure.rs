//! The reference ledger counts actual host allocations. Only issued
//! reads and their surviving aliases should spend host credit.
use super::*;
use crate::io::read_batch::unclaimed::Claim;
use crate::io::{IoSession, ReadBatch};

fn worker_wave(
    session: &mut IoSession,
    budget: &SegmentBudget,
    pull: &Arc<InputPull>,
    keys: &[ReadTarget],
) -> ReadBatch {
    let batch = ReadBatch::stage(
        session,
        Priority::Demand,
        keys.iter().map(|key| (*key, MemoryPlacement::Host, false)),
    );
    batch.bind_pull(pull, budget.unclaimed());
    batch
}

fn claim_retry(wave: ReadBatch, session: &mut IoSession) -> ReadBatch {
    let Claim::Restaged {
        batch,
        devices,
        bytes,
    } = wave.claim(session).unwrap()
    else {
        panic!("expected a whole input retry")
    };
    assert!(devices.is_empty());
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
        let a = Arc::new(InputPull::default());
        let b = if shared_pull {
            a.clone()
        } else {
            Arc::new(InputPull::default())
        };
        let wake = Arc::new(WaitQueue::new());
        let park = || {
            a.park(budget.input_wait(&wake).unwrap());
            if !shared_pull {
                b.park(budget.input_wait(&wake).unwrap());
            }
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
        let wa = worker_wave(&mut one, &budget, &a, &ka);
        let wb = worker_wave(&mut two, &budget, &b, &kb);
        scope.flush(&mut one);
        scope.flush(&mut two);
        park();
        for id in [one.id(), two.id()] {
            let (read, ack) = io.issue_reads(Some(id), 1).next().unwrap();
            assert_eq!(read.read.len(), 4);
            ack.complete(Ok(ledger.read(4)));
        }
        assert_eq!(ledger.charged(), 8);
        assert_eq!((wa.remaining(), wb.remaining()), (1, 1));
        for (_, ack) in io.issue_reads(None, 2) {
            ack.complete(Ok(ledger.read(4)));
        }
        assert!(wa.is_ready() && wb.is_ready());
        a.pause();
        b.pause();
        let ra = claim_retry(wa, &mut one);
        let rb = claim_retry(wb, &mut two);
        scope.flush(&mut one);
        scope.flush(&mut two);
        assert_eq!(ledger.charged(), 0);
        park();
        for (session, wave, keys, pull) in [(&mut one, ra, ka, &a), (&mut two, rb, kb, &b)] {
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
            pull.pause();
            let Claim::Ready(out, _) = wave.claim(session).unwrap() else {
                panic!("unbounded replay")
            };
            assert_eq!(out.len(), 2);
            assert_eq!(out[0].0.0, keys[0]);
            assert_eq!(out[1].0.0, keys[1]);
            drop(out);
            if shared_pull {
                pull.park(budget.input_wait(&wake).unwrap());
            }
        }
        a.pause();
        b.pause();
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}

#[test]
fn a_shared_slab_does_not_inflate_the_minimum_working_set() {
    for size in [4, 8] {
        let ledger = Ledger::new(8);
        let budget = SegmentBudget::new(8).with_accountant(ledger.clone());
        let io = Arc::new(IoScheduler::new(IoLimits::new(8, 1), Some(budget.clone())));
        let scope = io.scope();
        let mut session = scope.session();
        let pull = Arc::new(InputPull::default());
        let idle = Arc::new(InputPull::default());
        let owner = io.register(ObjectSpec::object_storage("slab", Some(8)));
        let neighbor = ReadTarget::new(owner, ByteRead::range(0, 4));
        let first = ReadTarget::new(owner, ByteRead::range(4, 4));
        let other = io.register(ObjectSpec::nvme("other", Some(8)));
        let last = ReadTarget::new(other, ByteRead::range(0, size));
        let _paused = worker_wave(&mut session, &budget, &idle, &[neighbor]);
        let batch = worker_wave(&mut session, &budget, &pull, &[first, last]);
        scope.flush(&mut session);
        let wake = Arc::new(WaitQueue::new());
        pull.park(budget.input_wait(&wake).unwrap());
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), 8);
        ack.complete(Ok(ledger.read(8)));
        let (next, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(next.object, other);
        ack.complete(Ok(ledger.read(size as usize)));
        pull.pause();
        let Claim::Restaged { batch, bytes, .. } = batch.claim(&mut session).unwrap() else {
            panic!("larger alias must go")
        };
        assert_eq!(bytes, 4 + u64::from(size));
        assert_eq!(ledger.charged(), 0);
        scope.flush(&mut session);
        pull.park(budget.input_wait(&wake).unwrap());
        if size == 4 {
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.read.len(), 4);
            assert_eq!(ledger.charged(), 4);
            pull.pause();
            assert_eq!(ledger.charged(), 4);
            ack.complete(Ok(ledger.read(4)));
            pull.park(budget.input_wait(&wake).unwrap());
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(4)));
            assert!(matches!(batch.claim(&mut session), Ok(Claim::Ready(..))));
        } else {
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(read.read.len())));
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            assert!(batch.is_ready());
            assert!(batch.claim(&mut session).is_err());
        }
        pull.pause();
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
        let wake = Arc::new(WaitQueue::new());
        let a = Arc::new(InputPull::default());
        let b = if shared {
            a.clone()
        } else {
            Arc::new(InputPull::default())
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
        let restage = |session: &mut IoSession, pull: &Arc<InputPull>, keys: &[ReadTarget]| {
            let wave = worker_wave(session, &budget, pull, keys);
            scope.flush(session);
            for (_, ack) in io.issue_reads(Some(session.id()), 2) {
                ack.complete(Ok(ledger.read(4)));
            }
            assert!(wave.is_ready());
            assert!(budget.unclaimed().reclaim(&budget, None).0);
            claim_retry(wave, session)
        };
        let wa = restage(&mut one, &a, &[x, y]);
        let wb = restage(&mut two, &b, &[y, z]);
        let mut first = scope.session();
        let _ = first.submit(x, IoIntent::Fetch(Priority::Demand));
        if contested {
            let _ = first.submit(z, IoIntent::Fetch(Priority::Demand));
        }
        scope.flush(&mut first);
        scope.flush(&mut two);
        scope.flush(&mut one);
        a.park(budget.input_wait(&wake).unwrap());
        if !shared {
            b.park(budget.input_wait(&wake).unwrap());
        }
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
        assert!(matches!(wa.claim(&mut one), Ok(Claim::Ready(..))));
        assert_eq!(ledger.charged(), 4);
        let wb = if contested {
            // X was protected despite B being the first Y subscriber.
            // B lost Z, so release the shared Y before restoring its set.
            let retry = claim_retry(wb, &mut two);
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
        assert!(matches!(wb.claim(&mut two), Ok(Claim::Ready(..))));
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
    let pull = Arc::new(InputPull::default());
    let slab = io.register(ObjectSpec::object_storage("coalesced", Some(8)));
    let x = ReadTarget::new(slab, ByteRead::range(0, 4));
    let y = ReadTarget::new(
        io.register(ObjectSpec::nvme("suffix", Some(4))),
        ByteRead::suffix(64),
    );
    let wave = worker_wave(&mut session, &budget, &pull, &[x, y]);
    scope.flush(&mut session);
    for _ in 0..2 {
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), 4);
        ack.complete(Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::copy_from_aligned([1; 4], read.read.alignment())),
            None,
        )));
    }
    assert!(budget.unclaimed().reclaim(&budget, None).0);
    let Claim::Restaged { batch, .. } = wave.claim(&mut session).unwrap() else {
        panic!("must retry")
    };
    let mut other = ReadBatchBuilder::default();
    other.add_fetch(x);
    other.add_fetch(ReadTarget::new(slab, ByteRead::range(4, 4)));
    let other = scope.submit_batch(&mut scope.session(), other, Priority::Demand);
    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
    assert_eq!(read.read.len(), 8);
    scope.flush(&mut session);
    pull.park(budget.input_wait(&Arc::new(WaitQueue::new())).unwrap());
    ack.complete(Ok(ledger.read(8)));
    assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
    assert_eq!(ledger.charged(), 0);
    for _ in 0..2 {
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read.len(), 4);
        ack.complete(Ok(ReadResult::new(
            BufferHandle::new_host(ByteBuffer::copy_from_aligned([1; 4], read.read.alignment())),
            None,
        )));
    }
    let Claim::Ready(out, _) = batch.claim(&mut session).unwrap() else {
        panic!("unexpected further retry")
    };
    assert_eq!(out[1].0.0, y);
    drop(out);
    assert_eq!(ledger.charged(), 0);
}
