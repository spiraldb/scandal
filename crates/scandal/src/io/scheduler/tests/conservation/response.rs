//! Foreign storage can call back into the driver during cleanup.
use super::*;

struct Foreign(Vec<u8>, Arc<IoScheduler>, Arc<AtomicUsize>);
impl AsRef<[u8]> for Foreign {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}
impl Drop for Foreign {
    fn drop(&mut self) {
        let unexpected = self.1.issue_reads(None, 1);
        self.2.store(unexpected.len(), Ordering::SeqCst);
        drop(unexpected);
        panic!("foreign destructor");
    }
}

#[test]
fn foreign_cleanup_cannot_interrupt_sibling_retirement_or_wake() {
    for metered in [false, true] {
        for oversized in [false, true] {
            let ledger = Ledger::new(16);
            let budget = metered.then(|| SegmentBudget::new(16).with_accountant(ledger.clone()));
            let io = Arc::new(IoScheduler::new(IoLimits::new(16, 2), budget));
            let scope = io.scope();
            let mut builder = ReadBatchBuilder::default();
            for name in ["first", "second", "third"] {
                let object = io.register(ObjectSpec::nvme(name, None));
                builder.add_fetch(ReadTarget::new(object, ByteRead::range(0, 8)));
            }
            let wave = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal);
            let waiter = wave.waiter().unwrap();
            // Keep the second transfer active while a copied owner reenters
            // the driver. No capacity can be returned before notifications.
            let mut pair = io.issue_reads(None, 2);
            let (read, ack) = pair.next().unwrap();
            let (_, other) = pair.next().unwrap();
            let issued = Arc::new(AtomicUsize::new(usize::MAX));
            let owner = Foreign(
                vec![1; 8 + usize::from(oversized)],
                io.clone(),
                issued.clone(),
            );
            let response = PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::from(Bytes::from_owner(owner))),
                Some(42),
            );
            let initial = catch_unwind(AssertUnwindSafe(|| ack.complete(Ok(response))));
            let sibling = catch_unwind(AssertUnwindSafe(|| {
                other.complete(Err(Arc::new(vortex_err!("injected transport failure"))));
            }));
            assert_eq!(initial.is_err(), oversized || metered);
            assert_eq!(sibling.is_err(), !oversized && !metered);
            assert!(waiter.has_advanced(), "lost failure wake");
            assert_eq!(
                issued.load(Ordering::SeqCst),
                0,
                "issued a withdrawn sibling"
            );
            assert!(matches!(wave.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(io.object_len(read.object), (!oversized).then_some(42));
            assert_eq!(io.in_flight_bytes(), 0);
            assert_eq!(ledger.charged(), 0);
            assert!(!io.has_pending_io());
            let mut next = ReadBatchBuilder::default();
            next.add_fetch(ReadTarget::new(read.object, ByteRead::range(0, 8)));
            let live = scope.submit_batch(&mut scope.session(), next, FetchPriority::Normal);
            let (_, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(4, 8)),
                Some(42),
            )));
            assert!(matches!(live.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(ledger.charged(), 0);
        }
    }
}
