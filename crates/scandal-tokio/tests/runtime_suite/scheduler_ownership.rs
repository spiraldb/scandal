use scandal_tokio::RuntimeIoRouter;

use super::*;

#[tokio::test]
async fn foreign_transports_cannot_consume_a_colliding_object_id() -> VortexResult<()> {
    let a = ScanRuntime::new(1 << 20);
    let b = ScanRuntime::new(1 << 20);
    let spec = ObjectSpec::nvme("same-key", Some(4));
    let id = a.register_memory_object(spec.clone(), Bytes::from_static(b"ours"));
    assert_eq!(
        id,
        b.register_memory_object(spec.clone(), Bytes::from_static(b"them"))
    );

    let plan = RowIdLeaf::new(0, 3).into_plan();
    let request = ScanRequest::new(None, Emit::project_all(plan.dtype()));
    let scan = Arc::new(a.open_scan(plan, request, ScanOrder::Unordered)?);
    let scheduler = a.scheduler();
    let scope = scheduler.scope();
    let mut session = scope.session();
    let _ = session.submit(
        ReadTarget::new(id, ByteRead::range(0, 4)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    scope.flush(&mut session);

    let router = a.io_router();
    assert!(router.register_driver(id, router.clone()).is_err());
    assert!(
        a.register_custom_object(spec.clone(), router.clone())
            .is_err()
    );
    let standalone = RuntimeIoRouter::new();
    assert!(
        standalone
            .register_driver(id, Arc::new(RuntimeIoRouter::new()))
            .is_err()
    );
    let foreign: [Arc<dyn HostIoDriver>; 3] = [
        b.io_router().clone(),
        b.io_router().memory_driver().clone(),
        b.io_router().local_driver().clone(),
    ];
    for driver in foreign {
        assert!(SharedIoPump::try_new(scheduler.clone(), driver.clone()).is_err());
        assert!(SyncArrayScanner::try_new(scan.clone(), 1, driver.clone()).is_err());
        assert!(driver.drive_sync(scheduler, 1).is_err());
        assert!(driver.drive_async(scheduler, 1).await.is_err());
        assert!(
            a.register_custom_object(spec.clone(), driver.clone())
                .is_err()
        );
        assert!(RuntimeIoRouter::new().register_driver(id, driver).is_err());
    }
    assert_eq!(b.io_router().memory_driver().total_gets(), 0);
    assert_eq!(a.io_router().drive_sync(scheduler, 1)?, 1);
    let mut out = Vec::new();
    assert_eq!(session.poll_completions(&mut out), 1);
    assert_eq!(
        out[0]
            .result
            .as_ref()
            .expect("live read")
            .as_host()
            .as_slice(),
        b"ours"
    );
    let _scanner = SyncArrayScanner::try_new(scan, 1, a.io_router().clone())?;

    let expired = b.io_router().clone();
    drop(b);
    assert!(expired.scheduler_owner().unwrap().upgrade().is_none());
    assert!(SharedIoPump::try_new(scheduler.clone(), expired).is_err());
    let _pump = SharedIoPump::try_new(scheduler.clone(), Arc::new(RuntimeIoRouter::new()))?;
    Ok(())
}
