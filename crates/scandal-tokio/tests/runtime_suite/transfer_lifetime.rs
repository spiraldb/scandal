//! A consumer can observe a delivered slot from a different poll before its
//! producer finishes settling. Hold that window open without a scheduler hook.

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

use parking_lot::Mutex;
use scandal_tokio::{ScanArrayStream, SharedIoPump};
use tokio::time::timeout;

use super::*;

const BYTES: usize = 16 * 1024;
const ROWS: u64 = (BYTES / 8) as u64;
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct Pause {
    entered: Notify,
    resume: Mutex<Receiver<()>>,
}

impl Pause {
    fn new() -> (Arc<Self>, Sender<()>) {
        let (resume, rx) = mpsc::channel();
        (
            Arc::new(Self {
                entered: Notify::new(),
                resume: Mutex::new(rx),
            }),
            resume,
        )
    }

    async fn wait(&self) {
        timeout(DEADLINE, self.entered.notified())
            .await
            .expect("missed settlement boundary");
    }
}

impl Wake for Pause {
    fn wake(self: Arc<Self>) {
        self.entered.notify_one();
        // Only the producer thread pauses. Unwind in the controller also
        // releases it by disconnecting the channel.
        let _ = self.resume.lock().recv_timeout(DEADLINE);
    }
}

// The scheduler imports a foreign allocation before delivering its paid
// buffer. It retires the original after delivery, still inside complete().
#[derive(Debug)]
struct Foreign {
    payload: ByteBuffer,
    delivered: Arc<Pause>,
}

impl AsRef<[u8]> for Foreign {
    fn as_ref(&self) -> &[u8] {
        self.payload.as_slice()
    }
}

impl Drop for Foreign {
    fn drop(&mut self) {
        self.delivered.clone().wake();
    }
}

#[derive(Debug)]
struct Driver {
    allocation: Mutex<Option<Foreign>>,
    start: Notify,
}

impl Driver {
    fn read(&self, read: &PhysicalRead) -> PhysicalReadResult {
        assert_eq!(read.read.len(), BYTES);
        let owner = self.allocation.lock().take().expect("duplicate read");
        let bytes = ByteBuffer::from_bytes_aligned(Bytes::from_owner(owner), Alignment::new(8));
        PhysicalReadResult::new(BufferHandle::new_host(bytes), None)
    }
}

impl HostIoDriver for Driver {
    fn execute_read_sync(
        &self,
        read: &PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        Some(Ok(self.read(read)))
    }

    fn execute_read(
        &self,
        read: PhysicalRead,
    ) -> BoxFuture<'_, SharedVortexResult<PhysicalReadResult>> {
        Box::pin(async move {
            self.start.notified().await;
            Ok(self.read(&read))
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Host {
    Fixed,
    Tokio,
}

#[test]
fn final_acknowledgement_and_final_output_alias_have_independent_lifetimes() -> VortexResult<()> {
    block_on_rt(async {
        for host in [Host::Fixed, Host::Tokio] {
            for retain in [false, true] {
                exercise(host, retain).await?;
            }
        }
        Ok(())
    })
}

async fn exercise(host: Host, retain: bool) -> VortexResult<()> {
    let (delivered, release) = Pause::new();
    let driver = Arc::new(Driver {
        allocation: Mutex::new(Some(Foreign {
            payload: ByteBuffer::copy_from_aligned(
                encode_i64_payload(0, ROWS as usize),
                Alignment::new(8),
            ),
            delivered: delivered.clone(),
        })),
        start: Notify::new(),
    });
    let accountant = StrictHostAccountant::new(BYTES);
    let budget = SegmentBudget::new(BYTES).with_accountant(accountant.clone());
    let io = Arc::new(IoScheduler::new(
        IoLimits::new(BYTES, 1),
        Some(budget.clone()),
    ));
    let object = io.register(ObjectSpec::nvme("foreign", Some(BYTES as u64)));
    let leaf = AliasLeaf(RawI64MorselLeaf::new(object, 0, ROWS));
    let dtype = leaf.dtype().clone();
    let scan = Arc::new(Scan::open_with_scheduler(
        Arc::new(Plan::Leaf(Arc::new(leaf))),
        ScanRequest::new(None, Emit::project_all(&dtype)),
        io.clone(),
        ScanOrder::RowOrdered,
    )?);
    let pump = SharedIoPump::try_new(io.clone(), driver.clone())?;
    let mut fixed = None;
    let batch = match host {
        Host::Fixed => {
            let mut worker = scan.worker();
            assert!(matches!(
                worker.step_inline()?,
                ScanWorkerProgress::Blocked(_)
            ));
            let scheduler = io.clone();
            fixed = Some(thread::spawn(move || {
                driver
                    .drive_sync(&scheduler, 1)
                    .expect("compatible scheduler")
            }));
            delivered.wait().await;
            let ScanWorkerProgress::Batch(batch) = worker.step_inline()? else {
                panic!("fixed worker missed settled slot")
            };
            assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
            batch
        }
        Host::Tokio => {
            let mut stream =
                ScanArrayStream::try_new(scan.clone(), pump.clone())?.with_yield_next(false);
            assert!(futures::poll!(stream.next()).is_pending());
            driver.start.notify_one();
            delivered.wait().await;
            let batch = timeout(DEADLINE, stream.next()).await.unwrap().unwrap()?;
            assert!(timeout(DEADLINE, stream.next()).await.unwrap().is_none());
            batch
        }
    };
    assert_eq!(pump.active_transport_users(), 0);
    let array = batch.execute::<PrimitiveArray>(&mut scan.session().create_execution_ctx())?;
    assert_eq!(array.as_slice::<i64>().len(), ROWS as usize);
    let alias = retain.then(|| array.clone());
    drop(array);
    drop(scan);
    assert_eq!((io.in_flight_reads(), io.in_flight_bytes()), (1, BYTES));
    assert_eq!((budget.active_bytes(), budget.resident_bytes()), (BYTES, 0));
    assert_eq!(accountant.reserved_bytes(), BYTES);
    let mut idle = Box::pin(pump.wait_for_idle());
    assert!(futures::poll!(&mut idle).is_pending());

    // The physical counters retire before publication finishes. An observer
    // joining from a budget wake must still wait for the final notification.
    let (published, finish) = Pause::new();
    let _registration = budget
        .waiter()
        .register_scoped(Waker::from(published.clone()))
        .unwrap();
    release.send(()).unwrap();
    published.wait().await;
    assert_eq!((io.in_flight_reads(), io.in_flight_bytes()), (0, 0));
    let mut late = Box::pin(pump.wait_for_idle());
    let wake = Arc::new(Signalled(Notify::new()));
    let waker = Waker::from(wake.clone());
    assert!(
        late.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    finish.send(()).unwrap();
    // Require the actual wake. A timeout polling the waiter again could
    // otherwise conceal a lost final notification.
    timeout(DEADLINE, wake.0.notified())
        .await
        .expect("lost settlement wake");
    timeout(DEADLINE, futures::future::join(idle, late))
        .await
        .expect("lost final acknowledgement");
    if let Some(fixed) = fixed {
        assert_eq!(fixed.join().unwrap(), 1);
    }
    assert_eq!((io.in_flight_reads(), io.in_flight_bytes()), (0, 0));
    assert_eq!(budget.active_bytes(), 0);
    let expected = if retain { BYTES } else { 0 };
    assert_eq!(budget.resident_bytes(), expected);
    assert_eq!(accountant.reserved_bytes(), expected);
    if let Some(array) = alias {
        assert_eq!(array.as_slice::<i64>()[123], 123);
        drop(array);
    }
    assert_eq!(budget.total_bytes(), 0);
    assert_eq!(accountant.reserved_bytes(), 0);
    assert_eq!(accountant.underflows(), 0);
    Ok(())
}

#[test]
fn widened_transfer_credit_outlives_the_cancelled_read() {
    block_on_rt(async {
        let rt = ScanRuntime::builder()
            .with_io_limits(IoLimits::new(64, 1))
            .build();
        let io = rt.scheduler();
        let object = io.register(ObjectSpec::nvme("widened", Some(64)));
        let scope = io.scope();
        let mut session = scope.session();
        let _ = session.submit(
            ReadTarget::new(object, ByteRead::range(0, 16)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        let (_, ack) = io.issue_reads(None, 1).next().unwrap();
        let expansion = io.try_expand_read(48).unwrap();
        assert_eq!((io.in_flight_reads(), io.in_flight_bytes()), (1, 64));
        drop(scope);
        drop(ack);
        assert_eq!((io.in_flight_reads(), io.in_flight_bytes()), (0, 48));

        // No base read, queue entry or pump task remains to signal the driver.
        let mut idle = Box::pin(rt.pump().wait_for_idle());
        let wake = Arc::new(Signalled(Notify::new()));
        let waker = Waker::from(wake.clone());
        assert!(
            idle.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(expansion);
        timeout(DEADLINE, wake.0.notified())
            .await
            .expect("lost expansion refund wake");
        assert!(futures::poll!(&mut idle).is_ready());
        assert_eq!(io.in_flight_bytes(), 0);
    });
}
