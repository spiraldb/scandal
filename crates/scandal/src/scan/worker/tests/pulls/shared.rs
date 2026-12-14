//! Two scans with distinct sessions and one registered object. Cancelling the
//! initiating session must not strand a subscriber or release the shared grant.
use super::*;

#[derive(Default)]
struct Notice(AtomicUsize);

impl Wake for Notice {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn cancellation_is_local_even_on_a_single_shared_transfer() -> VortexResult<()> {
    for victim in [0, 1] {
        for after_issue in [false, true] {
            let ceiling = Arc::new(Ceiling(AtomicUsize::new(0), 4));
            let pool = SegmentBudget::new(4).with_accountant(ceiling.clone());
            let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool)));
            let target = ReadTarget::new(
                io.register(ObjectSpec::nvme("both", Some(4))),
                ByteRead::range(0, 4),
            );
            let dtype = DType::Primitive(PType::U8, Nullability::NonNullable);
            let root = Arc::new(Plan::Leaf(Arc::new(Export(target, dtype.clone()))));
            let program = Arc::new(ScanProgram::project_all(&dtype, None));
            let open = || -> VortexResult<_> {
                Ok(Scan::builder_with_scheduler(
                    root.clone(),
                    ScanRequest::from_program(program.clone()),
                    io.clone(),
                    ScanOrder::RowOrdered,
                )?
                .start())
            };
            let scans = [open()?, open()?];
            let mut workers = scans.each_ref().map(|scan| scan.worker());
            let mut waits = Vec::new();
            for worker in &mut workers {
                let ScanWorkerProgress::Blocked(wait) = worker.step_inline()? else {
                    panic!("input must block")
                };
                let bell = Arc::new(Notice::default());
                let registration = wait.register_scoped(Waker::from(bell.clone()));
                waits.push((bell, registration));
            }
            let runnable =
                |id: usize| waits[id].1.is_none() || waits[id].0.0.load(Ordering::SeqCst) > 0;
            assert_eq!(io.resource_snapshot().queued_logical_reads, 1);
            let issue = || {
                let mut transfers = io.issue_owned_reads(None, 2);
                let (read, ack) = transfers.next().expect("one transfer");
                assert!(transfers.next().is_none());
                assert_eq!(read.object, target.object);
                assert_eq!(read.read, target.read);
                assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
                ack
            };
            let pending = after_issue.then(issue);
            scans[victim].cancel();
            assert!(runnable(victim));
            assert!(matches!(
                workers[victim].step_inline()?,
                ScanWorkerProgress::Done
            ));
            assert_eq!(
                ceiling.0.load(Ordering::SeqCst),
                if after_issue { 4 } else { 0 }
            );
            assert_eq!(
                io.resource_snapshot().queued_logical_reads,
                usize::from(!after_issue)
            );
            let ack = pending.unwrap_or_else(issue);
            let values = [9_u8, 0, 17, 9];
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::from(values.to_vec())),
                None,
            )));
            assert!(runnable(1 - victim));
            drop(waits);
            let peer = &mut workers[1 - victim];
            let ScanWorkerProgress::Batch(batch) = peer.step_inline()? else {
                panic!("missing survivor")
            };
            let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
            let alias = batch.execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(alias.as_slice::<u8>(), &values);
            assert!(matches!(peer.step_inline()?, ScanWorkerProgress::Done));
            drop(workers);
            assert!(scans[1 - victim].is_drained()?);
            assert!(scans[victim].is_drained().is_err());
            drop(scans);
            assert!(!io.has_pending_io());
            assert_eq!(ceiling.0.load(Ordering::SeqCst), 4);
            drop(alias);
            assert_eq!(ceiling.0.load(Ordering::SeqCst), 0);
        }
    }
    Ok(())
}
