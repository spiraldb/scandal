//! The reference ledger counts actual host allocations. A restored
//! operation must be able to pay for its entire host input before issuing.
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
                .expect("fund both inputs");
            assert!(keys.iter().any(|k| k.object == read.object));
            assert_eq!(ledger.charged(), 8);
            assert_eq!(io.in_flight_bytes(), 4);
            ack.complete(Ok(ledger.read(4)));
            let (other, ack) = io.issue_reads(None, 1).next().expect("spend the balance");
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
            assert_eq!(ledger.charged(), 8);
            pull.pause();
            assert_eq!(ledger.charged(), 4);
            ack.complete(Ok(ledger.read(4)));
            pull.park(budget.input_wait(&wake).unwrap());
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(ledger.read(4)));
            assert!(matches!(batch.claim(&mut session), Ok(Claim::Ready(..))));
        } else {
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            assert!(batch.is_ready());
            assert!(batch.claim(&mut session).is_err());
        }
        pull.pause();
        assert_eq!(ledger.charged(), 0);
        assert!(!io.has_pending_io());
    }
}
