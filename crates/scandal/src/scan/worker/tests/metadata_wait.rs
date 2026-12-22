use super::*;

#[test]
fn idle_worker_waits_for_metadata_open_or_cancellation() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://lazy.vortex"),
        4,
        None,
        Some(16),
    ));
    let root = Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
        split: false,
        object,
        dtype: st_dt.clone(),
    })));
    let program = Arc::new(ScanProgram::compile(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?);
    let scan = Scan::open_with_scheduler(
        Arc::clone(&root),
        ScanRequest::from_program(Arc::clone(&program)),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?;

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();

    // Worker 0 claims the pending subtree and blocks on I/O.
    assert!(matches!(w0.step_inline()?, ScanWorkerProgress::Blocked(_)));

    // The frontier is empty while worker 0 owns the subtree. Worker 1
    // must block on the frontier waiter until more work becomes available.
    let frontier_waiter = match w1.step()? {
        ScanWorkerProgress::Blocked(w) => w,
        other => panic!("expected idle worker to block on frontier waiter, got {other:?}"),
    };
    assert!(!frontier_waiter.has_advanced());

    // Completing the footer read and stepping Worker 0 expands the lazy node into the
    // frontier, advancing Worker 1's frontier waiter immediately.
    let mut prs = Vec::new();
    sched.take_reads(4, &mut prs);
    assert_eq!(prs.len(), 1);
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    assert!(matches!(
        w0.step_inline()?,
        ScanWorkerProgress::Yield | ScanWorkerProgress::Batch(_)
    ));
    assert!(
        frontier_waiter.has_advanced(),
        "expanding a lazy node must wake parked frontier waiters"
    );

    // A retiring worker transfers the in-flight footer and wakes its peer.
    let scan2 = Scan::open_with_scheduler(
        root,
        ScanRequest::from_program(program),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?;
    let mut a = scan2.worker();
    let mut b = scan2.worker();
    assert!(matches!(a.step()?, ScanWorkerProgress::Blocked(_)));
    let w = match b.step()? {
        ScanWorkerProgress::Blocked(w) => w,
        other => panic!("expected ScanWorkerProgress::Blocked, got {other:?}"),
    };
    assert!(!w.has_advanced());
    drop(a);
    assert!(
        w.has_advanced(),
        "dropping a worker during a metadata open must wake peers"
    );
    let ScanWorkerProgress::Blocked(wait) = b.step()? else {
        panic!("the pending footer must survive worker retirement");
    };
    scan2.cancel();
    assert!(wait.has_advanced());
    assert!(matches!(b.step()?, ScanWorkerProgress::Done));
    Ok(())
}
