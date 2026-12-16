//! Consumer and transport lifetime tests across lazy worker registration.
#![allow(clippy::expect_used)]
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::future::{BoxFuture, pending};
use tokio::sync::Notify;
use tokio::time::timeout;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::ByteBuffer;
use vortex_error::SharedVortexResult;

use object_store::memory::InMemory;
use scandal::budget::SegmentBudget;

use crate::{ObjectStoreDriver, ScanArrayStream, SharedIoPump};
use scandal::host::{HostIoDriver, SyncArrayScanner};
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectSpec, PhysicalRead,
    PhysicalReadResult, ReadHint, ReadTarget,
};
use scandal::operator::scan::{Scan, ScanOrder};
use scandal::plan::RowIdLeaf;
use vortex_array::stream::ArrayStream;

#[tokio::test]
async fn host_batch_target_cannot_join_distinct_ordered_segments() -> vortex_error::VortexResult<()>
{
    let plan = RowIdLeaf::new(0, 9).into_plan();
    let dtype = plan.dtype().clone();
    let request =
        scandal::operator::scan::ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
    let scan = Arc::new(
        Scan::builder(plan, request, ScanOrder::RowOrdered)?
            .start_segmented_output([3, 2, 4].into_iter())?,
    );
    let pump = SharedIoPump::try_new(
        Arc::clone(scan.scheduler()),
        Arc::new(StalledFirstRead::default()),
    )
    .expect("compatible scheduler");
    let mut stream = ScanArrayStream::try_new(scan, pump)?.with_target_batch_rows(1024);
    let mut sizes = Vec::new();
    while let Some(array) = stream.next().await {
        sizes.push(array?.len());
    }
    assert_eq!(sizes, [3, 2, 4]);
    Ok(())
}

#[derive(Debug, Default)]
struct StalledFirstRead(Notify);

impl HostIoDriver for StalledFirstRead {
    fn execute_read<'a>(
        &'a self,
        read: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        Box::pin(async move {
            if read.read == ByteRead::range(0, 64) {
                self.0.notify_one();
                return pending().await;
            }
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x42, 64)),
                None,
            ))
        })
    }

    fn drive_sync(
        &self,
        _scheduler: &IoScheduler,
        _max_batch: usize,
    ) -> vortex_error::VortexResult<usize> {
        unreachable!()
    }
}

#[tokio::test]
async fn clean_stream_completion_releases_announcements_while_scan_and_lease_survive() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
    let object = scheduler.register(ObjectSpec::nvme("announced", Some(128)));
    let driver = Arc::new(StalledFirstRead::default());
    let pump = SharedIoPump::try_new(
        Arc::clone(&scheduler),
        Arc::<StalledFirstRead>::clone(&driver),
    )
    .expect("compatible scheduler");
    let scan = Arc::new(
        Scan::open_with_scheduler(
            scandal::plan::ConstantLeaf::null(DType::Null, 10).into_plan(),
            scandal::operator::scan::ScanRequest::new(
                None,
                scandal::plan::Emit::project_all(&DType::Null),
            ),
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )
        .expect("valid scan"),
    );
    let _future = scan.acquire_lease();
    let mut stream =
        ScanArrayStream::try_new(Arc::clone(&scan), Arc::clone(&pump)).expect("matching pump");
    let first = ReadTarget::new(object, ByteRead::range(0, 64));
    scan.announce_reads([IoRequest::new(first, IoIntent::Hint(ReadHint::Announce))]);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let _ = session.submit(first, IoIntent::Fetch(FetchPriority::Normal));
    scope.flush(&mut session);
    pump.kick();
    timeout(Duration::from_secs(2), driver.0.notified())
        .await
        .expect("initial read stalled before dispatch");

    let mut rows = 0;
    while let Some(batch) = stream.next().await {
        rows += batch.expect("stream batch").len();
    }
    assert_eq!(rows, 10);
    assert_eq!(scheduler.in_flight_reads(), 1);

    // The second read needs the only slot. No further kick or driver
    // completion will free it if the exhausted scan still retains the first.
    let next_scope = scheduler.scope();
    let mut next = next_scope.session();
    let _ = next.submit(
        ReadTarget::new(object, ByteRead::range(64, 64)),
        IoIntent::Fetch(FetchPriority::Normal),
    );
    next_scope.flush(&mut next);
    pump.kick();
    drop(scope);
    let mut completions = Vec::new();
    timeout(Duration::from_secs(2), async {
        loop {
            let waiter = next_scope.inbox_waiter(&mut next);
            if next.poll_completions(&mut completions) != 0 {
                break;
            }
            waiter.wait().await;
        }
    })
    .await
    .expect("exhausted scan retained the only read slot");
    assert_eq!(completions.len(), 1);
    assert!(completions[0].result.is_ok());
    assert_eq!(pump.metrics().physical_gets, 2);
    assert_eq!(pump.active_transport_users(), 0);
    assert!(!scan.is_cancelled());
}

#[test]
fn last_unstarted_consumer_releases_scan_announcements_without_a_pump() {
    let budget = SegmentBudget::new(4 * 1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let obj = sched.register(ObjectSpec::nvme("lease_test.vortex", Some(64 * 1024)));
    // Outside a Tokio runtime the pump runs on the shared fallback executor.
    let driver = Arc::new(ObjectStoreDriver::new(Arc::new(InMemory::new()), None));
    let pump = SharedIoPump::try_new(Arc::clone(&sched), driver).expect("compatible scheduler");

    let plan = scandal::plan::ConstantLeaf::null(DType::Null, 100).into_plan();
    let request = scandal::operator::scan::ScanRequest::new(
        None,
        scandal::plan::Emit::project_all(&DType::Null),
    );
    let scan = Arc::new(
        Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::Unordered)
            .expect("valid scan"),
    );

    scan.announce_reads([IoRequest::new(
        ReadTarget::new(obj, ByteRead::range(0, 4096)),
        IoIntent::Hint(ReadHint::Announce),
    )]);
    let announce_scope = sched.scope();
    let mut sess = announce_scope.session();
    let _ = sess.submit(
        ReadTarget::new(obj, ByteRead::range(0, 4096)),
        IoIntent::Hint(ReadHint::Prefetch),
    );
    announce_scope.flush(&mut sess);
    let mut phys = Vec::new();
    assert_eq!(sched.take_reads(1, &mut phys), 1);
    sched.complete(
        phys[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0x33, 4096)),
            None,
        )),
    );
    assert_eq!(budget.resident_bytes(), 4096);

    drop(announce_scope);
    let future = scan.acquire_lease();
    let first =
        ScanArrayStream::try_new(Arc::clone(&scan), Arc::clone(&pump)).expect("matching pump");
    assert_eq!(pump.active_transport_users(), 1);
    pump.kick();
    assert!(pump.is_background_active());
    drop(first);
    assert_eq!(pump.active_transport_users(), 0);
    assert!(!scan.is_cancelled());
    assert_eq!(budget.resident_bytes(), 4096);
    drop(future);
    assert!(scan.is_cancelled());
    assert_eq!(budget.resident_bytes(), 0);
    assert_eq!(pump.active_transport_users(), 0);
    let deadline = Instant::now() + Duration::from_secs(2);
    while pump.is_background_active() {
        assert!(
            Instant::now() < deadline,
            "idle fallback pump did not retire"
        );
        std::thread::yield_now();
    }
}

#[tokio::test]
async fn rejected_hosts_leave_the_scan_available_to_the_right_pump()
-> vortex_error::VortexResult<()> {
    let plan = RowIdLeaf::new(0, 3).into_plan();
    let dtype = plan.dtype().clone();
    let request =
        scandal::operator::scan::ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
    let scan = Arc::new(Scan::open(plan, request, ScanOrder::Unordered)?);
    let driver = Arc::new(ObjectStoreDriver::new(Arc::new(InMemory::new()), None));
    assert!(
        SyncArrayScanner::try_new(
            Arc::clone(&scan),
            1,
            Arc::<ObjectStoreDriver>::clone(&driver)
        )
        .is_err()
    );
    let wrong = SharedIoPump::try_new(
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
        Arc::<ObjectStoreDriver>::clone(&driver),
    )
    .expect("compatible scheduler");
    assert!(ScanArrayStream::try_new(Arc::clone(&scan), Arc::clone(&wrong)).is_err());
    let closed = SharedIoPump::try_new(
        Arc::clone(scan.scheduler()),
        Arc::<ObjectStoreDriver>::clone(&driver),
    )
    .expect("compatible scheduler");
    closed.shutdown();
    assert!(ScanArrayStream::try_new(Arc::clone(&scan), Arc::clone(&closed)).is_err());
    let pump =
        SharedIoPump::try_new(Arc::clone(scan.scheduler()), driver).expect("compatible scheduler");
    // Even an unpolled invalid aggregate future must not reserve a consumer.
    drop(pump.drive_aggregate(Arc::clone(&scan)));
    assert!(pump.drive_aggregate(Arc::clone(&scan)).await.is_err());
    assert!(!scan.is_cancelled());
    let lease = scan.acquire_lease();
    assert!(ScanArrayStream::from_lease(scan.acquire_lease(), Arc::clone(&wrong)).is_err());
    assert!(ScanArrayStream::from_lease(scan.acquire_lease(), Arc::clone(&closed)).is_err());
    assert_eq!(closed.active_transport_users(), 0);
    assert_eq!(wrong.active_transport_users(), 0);
    let mut stream = ScanArrayStream::from_lease(lease, pump)?;
    assert_eq!(stream.dtype(), &dtype);
    assert_eq!(stream.next().await.expect("batch")?.len(), 3);
    Ok(())
}
