//! Exercise the same production workers on a migrating Tokio pool and fixed OS threads.

#![allow(clippy::expect_used, clippy::panic, clippy::tests_outside_test_module)]

use std::future::{Future, poll_fn};
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use scandal::Waiter;
use scandal::format::ExpansionRequest;
use scandal::format::SubtreeDemand;
use scandal::host::{HostIoDriver, LocalFileDriver, MemoryObjectDriver};
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorker, ScanWorkerProgress};
use scandal::plan::{
    DecodeContext, IoContext, LazyNode, LeafNode, PartitionRowIndex, PartitionSource, Plan,
    ReadBuffers, RowIdLeaf, RowSet, ZoneBounds, ZoneSource, eq, lit, root,
};
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

const CHILD_ROWS: u64 = 1024;
const LIMIT: u64 = 2 * CHILD_ROWS + 7;

#[derive(Debug, Default)]
struct MillionChildren {
    opened: AtomicUsize,
    prune_first: bool,
}

impl PartitionSource for MillionChildren {
    fn partition_count(&self) -> usize {
        1_000_000
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        static DTYPE: DType = DType::Primitive(PType::U64, Nullability::NonNullable);
        &DTYPE
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        let base = self.partition_row_range(idx).start;
        assert!(base < LIMIT, "materialized poisoned tail child {idx}");
        self.opened.fetch_add(1, Ordering::Relaxed);
        if self.prune_first && idx == 0 {
            return Ok(Plan::from_partitions(
                self.dtype().clone(),
                vec![Arc::new(Plan::Empty {
                    dtype: self.dtype().clone(),
                })],
            ));
        }
        Ok(RowIdLeaf::new(base, CHILD_ROWS).into_plan())
    }
}

impl PartitionRowIndex for MillionChildren {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64 * CHILD_ROWS
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let start = idx as u64 * CHILD_ROWS;
        start..start + CHILD_ROWS
    }
}

struct ThreadWake {
    thread: Thread,
    signalled: AtomicBool,
}

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.signalled.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

// One worker future per thread. A wake between poll and park leaves a token.
fn run_fixed<T>(task: impl Future<Output = T>) -> T {
    let signal = Arc::new(ThreadWake {
        thread: thread::current(),
        signalled: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let mut task = pin!(task);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Poll::Ready(result) = task.as_mut().poll(&mut cx) {
            return result;
        }
        // Spurious unparks must not hide a missing wakeup.
        while !signal.signalled.swap(false, Ordering::Acquire) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "worker stalled");
            thread::park_timeout(remaining);
        }
    }
}

enum Rendezvous {
    Producer(oneshot::Sender<()>, oneshot::Receiver<()>),
    Peer(oneshot::Receiver<()>, oneshot::Sender<()>),
    Solo,
}

// Trigger the transition only after registration. Return the original Pending
// so the executor needs a wake to make progress, even for inline completion.
async fn wait_for_transition(waiter: Waiter, trigger: impl FnOnce()) {
    let mut wait = pin!(waiter.wait());
    let mut trigger = Some(trigger);
    poll_fn(|cx| {
        let state = wait.as_mut().poll(cx);
        if let Some(trigger) = trigger.take() {
            assert!(state.is_pending());
            trigger();
        }
        state
    })
    .await;
}

async fn collect(mut worker: ScanWorker, role: Rendezvous) -> Vec<ArrayRef> {
    let mut batches = Vec::new();
    // Hold the sole flat morsel until the other worker has actually registered a
    // waker on the order buffer. No sleep or scheduler timing decides this race.
    match role {
        Rendezvous::Producer(claimed, registered) => {
            let ScanWorkerProgress::Compute(work) = worker.step().expect("claim flat morsel")
            else {
                panic!("expected flat decode");
            };
            claimed.send(()).expect("peer alive");
            registered.await.expect("peer installed waiter");
            let result = work.execute();
            worker.complete(result).expect("publish");
        }
        Rendezvous::Peer(claimed, registered) => {
            claimed.await.expect("producer claimed morsel");
            let ScanWorkerProgress::Blocked(waiter) = worker.step().expect("poll peer") else {
                panic!("expected peer to block behind the held morsel");
            };
            wait_for_transition(waiter, || registered.send(()).expect("producer alive")).await;
        }
        Rendezvous::Solo => {}
    }
    loop {
        match worker.step().expect("poll worker") {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(batch) => batches.push(batch),
            ScanWorkerProgress::Compute(work) => {
                let result = work.execute();
                worker.complete(result).expect("complete");
            }
            ScanWorkerProgress::Blocked(waiter) => waiter.wait().await,
            ScanWorkerProgress::Done => return batches,
        }
    }
}

#[derive(Clone, Copy)]
enum Host {
    Tokio,
    Fixed,
}

impl Host {
    fn run(self, scan: &Scan, roles: Vec<Rendezvous>) -> Vec<ArrayRef> {
        self.drive(roles.into_iter().map(|role| (scan.worker(), role)))
    }

    fn drive(self, workers: impl Iterator<Item = (ScanWorker, Rendezvous)>) -> Vec<ArrayRef> {
        self.drive_tasks(workers.map(|(worker, role)| collect(worker, role)))
    }

    fn drive_tasks<F>(self, tasks: impl Iterator<Item = F>) -> Vec<ArrayRef>
    where
        F: Future<Output = Vec<ArrayRef>> + Send + 'static,
    {
        match self {
            Self::Tokio => {
                let runtime = Builder::new_multi_thread()
                    .enable_time()
                    .worker_threads(2)
                    .build()
                    .expect("Tokio runtime");
                let handles: Vec<_> = tasks.map(|task| runtime.spawn(task)).collect();
                let mut batches = Vec::new();
                for handle in handles {
                    batches.extend(
                        runtime
                            .block_on(async {
                                tokio::time::timeout(Duration::from_secs(10), handle).await
                            })
                            .expect("Tokio worker stalled")
                            .expect("Tokio worker"),
                    );
                }
                batches
            }
            Self::Fixed => {
                let handles: Vec<_> = tasks
                    .map(|task| thread::spawn(move || run_fixed(task)))
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().expect("fixed worker"))
                    .collect()
            }
        }
    }

    fn check(self, plan: Arc<Plan>, limit: Option<u64>) {
        let expected = limit.unwrap_or_else(|| plan.row_domain().estimated_rows());
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
        let builder = Scan::builder(plan, request, ScanOrder::RowOrdered).expect("valid scan");
        let (builder, roles) = if let Some(limit) = limit {
            (
                builder.with_row_limit(limit).with_expected_workers(4),
                (0..4).map(|_| Rendezvous::Solo).collect(),
            )
        } else {
            let (claimed_tx, claimed_rx) = oneshot::channel();
            let (registered_tx, registered_rx) = oneshot::channel();
            (
                builder.with_expected_workers(2),
                vec![
                    Rendezvous::Producer(claimed_tx, registered_rx),
                    Rendezvous::Peer(claimed_rx, registered_tx),
                ],
            )
        };
        let scan = builder.start();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let mut ids = Vec::new();
        for batch in self.run(&scan, roles) {
            let array = batch.execute::<PrimitiveArray>(&mut ctx).expect("row IDs");
            ids.extend_from_slice(array.as_slice::<u64>());
        }
        // Worker join order is independent of the order buffer's publication order.
        if limit.is_some() {
            ids.sort_unstable();
        }
        assert!(ids.into_iter().eq(0..expected), "wrong row ID sequence");
    }
}

#[test]
fn flat_decode_wakes_blocked_peer_on_both_hosts() {
    for host in [Host::Fixed, Host::Tokio] {
        host.check(RowIdLeaf::new(0, 4096).into_plan(), None);
    }
}

#[test]
fn million_child_limit_stops_mid_child_on_both_hosts() {
    for host in [Host::Fixed, Host::Tokio] {
        let children = Arc::new(MillionChildren::default());
        let sequence: Arc<dyn PartitionSource> = Arc::<MillionChildren>::clone(&children);
        host.check(Plan::from_partition_source(sequence), Some(LIMIT));
        assert_eq!(children.opened.load(Ordering::Relaxed), 3);
    }
}

#[test]
fn ordered_limit_skips_deleted_children_without_opening_the_tail() {
    let children = Arc::new(MillionChildren::default());
    let plan = Arc::new(Plan::deleted(
        Plan::from_partition_source(Arc::<MillionChildren>::clone(&children)),
        Arc::new(scandal::split::ResolvedDeleteSource::new(
            scandal::plan::RowSet::from_range(0..CHILD_ROWS + 5),
        )),
    ));
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let scan = Scan::builder(plan, request, ScanOrder::RowOrdered)
        .expect("valid scan")
        .with_row_limit(CHILD_ROWS)
        .start();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut ids = Vec::new();
    for batch in Host::Fixed.run(&scan, vec![Rendezvous::Solo]) {
        let array = batch.execute::<PrimitiveArray>(&mut ctx).expect("row IDs");
        ids.extend_from_slice(array.as_slice::<u64>());
    }
    assert!(ids.into_iter().eq(CHILD_ROWS + 5..2 * CHILD_ROWS + 5));
    assert_eq!(children.opened.load(Ordering::Relaxed), 2);
}

#[test]
fn empty_concat_retires_its_declared_span_and_reopens_the_limit_window() {
    for host in [Host::Tokio, Host::Fixed] {
        let children = Arc::new(MillionChildren {
            prune_first: true,
            ..Default::default()
        });
        let sequence: Arc<dyn PartitionSource> = Arc::<MillionChildren>::clone(&children);
        let plan = Plan::from_partition_source(sequence);
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
        let scan = Scan::builder(plan, request, ScanOrder::RowOrdered)
            .expect("valid scan")
            .with_expected_workers(2)
            .with_row_limit(1)
            .start();
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let batches = host.run(&scan, vec![Rendezvous::Solo, Rendezvous::Solo]);
        assert_eq!(batches.len(), 1);
        let ids = batches
            .into_iter()
            .next()
            .expect("one batch")
            .execute::<PrimitiveArray>(&mut ctx)
            .expect("row IDs");
        assert_eq!(ids.as_slice::<u64>(), &[CHILD_ROWS]);
        assert_eq!(children.opened.load(Ordering::Relaxed), 2);
    }
}

static ID: DType = DType::Primitive(PType::U64, Nullability::NonNullable);

#[derive(Debug)]
struct DataPage(ReadTarget);

impl LeafNode for DataPage {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        1
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if !rows.is_empty() {
            out.push(IoRequest::new(
                self.0,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let ids = rows
            .to_runs_vec()
            .into_iter()
            .flatten()
            .map(|_| u64::from(bufs.get(&self.0).expect("data page").as_host().as_slice()[0]));
        Ok(PrimitiveArray::from_iter(ids).into_array())
    }
}

#[derive(Debug)]
struct File {
    pages: [ReadTarget; 2],
    opens: Arc<AtomicUsize>,
}

impl LazyNode for File {
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(1)
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        // Assign pages in open order, independent of how workers split the run.
        let i = self.opens.fetch_add(1, Ordering::Relaxed);
        let child = if let Some(&target) = self.pages.get(i) {
            Arc::new(Plan::Leaf(Arc::new(DataPage(target))))
        } else {
            RowIdLeaf::new(i as u64, 1).into_plan()
        };
        Box::pin(async move { Ok(child) })
    }
}

#[test]
fn expansion_permits_follow_pending_data_on_both_hosts() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for limited in [true, false] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let objects = [0, 1].map(|id| {
                scheduler.register(ObjectSpec::nvme(format!("mem://file/{id}"), Some(1)))
            });
            let opens = Arc::new(AtomicUsize::new(0));
            let pages = objects.map(|object| ReadTarget::new(object, ByteRead::range(0, 1)));
            let children = (0..4)
                .map(|_| {
                    Arc::new(Plan::Lazy(Arc::new(File {
                        pages,
                        opens: Arc::clone(&opens),
                    })))
                })
                .collect();
            let plan = Plan::from_partitions(ID.clone(), children);
            let filter = limited
                .then(|| eq(root(), lit(1_u64)).bind(&ID))
                .transpose()?;
            let request = ScanRequest::new(filter, scandal::plan::Emit::project_all(&ID));
            let mut builder = Scan::builder_with_scheduler(
                plan,
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .with_options(
                ScanOptions::new()
                    .with_expected_workers(4)
                    .with_max_expansion_permits_per_scan(2),
            );
            if limited {
                builder = builder.with_row_limit(1);
            }
            let scan = builder.start();

            // Poll every peer before allowing either page to complete. A grant
            // released at expansion would let a peer open the in-memory tail.
            let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
            for worker in &mut workers {
                assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
            }
            let mut pending = Vec::new();
            assert_eq!(scheduler.take_reads(4, &mut pending), 2);
            assert_eq!(opens.load(Ordering::Relaxed), 2);
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 2);
            let finish = |idx: usize, value: u8| {
                let read = pending
                    .iter()
                    .find(|r| r.object == objects[idx])
                    .expect("page");
                let bytes = ByteBuffer::from(vec![value]);
                scheduler.complete(
                    read.id,
                    Ok(PhysicalReadResult::new(BufferHandle::new_host(bytes), None)),
                );
            };
            finish(1, 1);
            if !limited {
                finish(0, 0);
            }
            let batches = host.drive(workers.into_iter().map(|worker| (worker, Rendezvous::Solo)));
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
            assert_eq!(scan.resource_snapshot().peak_expansion_permits, 2);
            if limited {
                // The only match must end the scan before the stalled read returns.
                finish(0, 0);
            } else {
                assert_eq!(opens.load(Ordering::Relaxed), 4);
            }
            let io = scan.resource_snapshot().scheduler;
            assert_eq!(io.queued_logical_reads, 0);
            assert_eq!(io.in_flight_reads, 0);
            assert_eq!(io.in_flight_bytes, 0);
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let mut ids = Vec::new();
            for batch in batches {
                ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
            }
            ids.sort_unstable();
            assert_eq!(ids, if limited { vec![1] } else { vec![0, 1, 2, 3] });
        }
    }
    Ok(())
}

#[test]
fn ordered_handoff_wakes_a_parked_peer_without_a_limit() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
            ordered_handoff(host, mode, false)?;
            ordered_handoff(host, mode, true)?;
        }
    }
    Ok(())
}

fn ordered_handoff(host: Host, mode: ScanOrder, local: bool) -> VortexResult<()> {
    const DATA: &[u8] = include_bytes!("../Cargo.toml");
    const OFFSET: usize = 3;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = scheduler.register(ObjectSpec::nvme("handoff", Some(DATA.len() as u64)));
    let driver: Box<dyn HostIoDriver> = if local {
        let driver = LocalFileDriver::new();
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        driver.register_file(object, path).expect("local fixture");
        Box::new(driver)
    } else {
        let driver = MemoryObjectDriver::new();
        driver.insert(object, Bytes::from_static(DATA));
        Box::new(driver)
    };
    let page = ReadTarget::new(object, ByteRead::range(OFFSET as u64, 1));
    let opens = Arc::new(AtomicUsize::new(0));
    let file = Arc::new(Plan::Lazy(Arc::new(File {
        pages: [page; 2],
        opens: Arc::clone(&opens),
    })));
    let query = ScanRequest::new(None, scandal::plan::Emit::project_all(&ID));
    let scan = Scan::open_with_scheduler(file, query, Arc::clone(&scheduler), mode)?;
    let mut owner = scan.worker();
    let mut peer = scan.worker();
    assert!(matches!(owner.step()?, ScanWorkerProgress::Blocked(_)));
    let (read, ack) = scheduler.issue_owned_reads(None, 1).next().expect("page");
    let batches = host.drive_tasks(std::iter::once(async move {
        let ScanWorkerProgress::Blocked(wait) = peer.step().expect("park peer") else {
            panic!("idle ordered peer must park")
        };
        wait_for_transition(wait, || drop(owner)).await;
        let ScanWorkerProgress::Blocked(wait) = peer.step().expect("take over") else {
            panic!("ordered peer must wait for the outstanding page")
        };
        wait_for_transition(wait, || {
            assert_eq!(ack.scheduler().in_flight_reads(), 1);
            let result = driver.execute_read_sync(&read).expect("synchronous driver");
            assert_eq!(ack.complete(result), 1);
        })
        .await;
        collect(peer, Rendezvous::Solo).await
    }));
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    assert_eq!(opens.load(Ordering::Relaxed), 1);
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[u64::from(DATA[OFFSET])]
    );
    let io = scan.resource_snapshot().scheduler;
    assert_eq!((io.queued_logical_reads, io.queued_logical_bytes), (0, 0));
    assert_eq!((io.in_flight_reads, io.in_flight_bytes), (0, 0));
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    Ok(())
}

#[path = "worker_matrix/root_index.rs"]
mod root_index;

#[path = "worker_matrix/discovery.rs"]
mod discovery;

#[path = "worker_matrix/evidence.rs"]
mod evidence;

#[path = "worker_matrix/list_access.rs"]
mod list_access;

#[path = "worker_matrix/partials.rs"]
mod partials;

#[path = "worker_matrix/payload.rs"]
mod payload;

#[path = "worker_matrix/coordination.rs"]
mod coordination;

#[path = "worker_matrix/overlap.rs"]
mod overlap;

#[path = "worker_matrix/perf.rs"]
mod perf;

#[derive(Debug)]
struct Unopened;

impl LazyNode for Unopened {
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Estimated(0)
    }
    fn dtype(&self) -> &DType {
        &ID
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async { Ok(RowIdLeaf::new(7, 2).into_plan()) })
    }
}

impl ZoneSource for Unopened {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Ragged(Arc::from([]))
    }
}

#[test]
fn zoned_zero_estimate_still_discovers_rows_on_both_hosts() -> VortexResult<()> {
    let plan = Arc::new(Plan::zoned(
        Arc::new(Plan::Lazy(Arc::new(Unopened))),
        Arc::new(Unopened),
    ));
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&ID));
    for order in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        assert!(Scan::open(Arc::clone(&plan), request.clone(), order).is_err());
    }
    let deletes = Arc::new(scandal::split::ResolvedDeleteSource::new(
        RowSet::from_range(0..1),
    ));
    let deleted = Arc::new(Plan::deleted(Arc::clone(&plan), deletes));
    let scan = Scan::open(deleted, request.clone(), ScanOrder::Unordered)?;
    assert!(scan.worker().step().is_err());
    for host in [Host::Fixed, Host::Tokio] {
        let scan = Scan::open(Arc::clone(&plan), request.clone(), ScanOrder::Unordered)?;
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let batches = host.run(&scan, vec![Rendezvous::Solo]);
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<u64>(),
            &[7, 8]
        );
    }
    Ok(())
}
