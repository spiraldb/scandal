//! Vary the completion order at the last opportunity to overlap a page with its index.

#[path = "evidence/conjuncts.rs"]
mod conjuncts;

#[path = "evidence/frontier.rs"]
mod frontier;

#[path = "evidence/retirement.rs"]
mod retirement;

#[path = "evidence/placement.rs"]
mod placement;

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use futures::future::BoxFuture;
use scandal::format::SubtreeDemand;
use scandal::io::{
    ByteRead, IoLimits, IoRequest, IoScheduler, ObjectSpec, PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{
    EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanWorker, ScanWorkerProgress,
};
use scandal::plan::Emit;
use scandal::plan::{
    BoundExpression, DecodeContext, EvidenceCost, FieldMask, FieldOrdinal, FieldSource,
    IndexEvidence, IoContext, LeafNode, PartitionRowIndex, PartitionSource, Plan, ReadBuffers,
    RowIdLeaf, RowSet, SecondaryIndex, col, gt, lit, root,
};
use scandal::split::ResolvedDeleteSource;
use tokio::runtime::Builder;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID, run_fixed};

// Drive CPU only. The tests control exactly when each I/O completion
// arrives and still observe every blocked, yield and output boundary.
fn step_inline(worker: &mut ScanWorker) -> VortexResult<ScanWorkerProgress> {
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            event => return Ok(event),
        }
    }
}

const PAGE_BYTES: u32 = 4096;

#[derive(Debug)]
struct Page {
    data: DataPage,
    extra: Option<DataPage>,
    decodes: Arc<AtomicUsize>,
}

impl LeafNode for Page {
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
        self.data
            .reads(rows, &scandal::plan::ReadBuffers::empty(), out)
            .expect("leaf reads");
        if let Some(extra) = &self.extra {
            extra
                .reads(rows, &scandal::plan::ReadBuffers::empty(), out)
                .expect("leaf reads");
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        self.data.decode(rows, bufs, cx)
    }
}

/// One-bit membership index for the fixture's only predicate, value > 0.
#[derive(Debug, Clone)]
struct PositiveIndex(ReadTarget);

impl SecondaryIndex for PositiveIndex {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn scandal::plan::BoundIndex>> {
        Some(Box::new(self.clone()))
    }
}

impl scandal::plan::BoundIndex for PositiveIndex {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::RequiresIo { estimated_bytes: 1 })
    }

    fn eval<'a>(
        &'a self,
        rows: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async move {
            let buffers = io.fetch([self.0]).await?;
            let bits = buffers.get(&self.0).expect("membership byte");
            Ok(IndexEvidence::Exact(if bits.as_host().as_slice()[0] == 0 {
                RowSet::empty()
            } else {
                RowSet::from_range(rows)
            }))
        })
    }
}

#[derive(Debug)]
struct Manifest(Arc<Plan>);

impl PartitionSource for Manifest {
    fn partition_count(&self) -> usize {
        1_000_000
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        match idx {
            0 => Ok(Arc::clone(&self.0)),
            1 => Ok(RowIdLeaf::new(1, 1).into_plan()),
            _ => panic!("LIMIT 1 opened unnecessary child {idx}"),
        }
    }
}

impl PartitionRowIndex for Manifest {
    fn row_count(&self) -> u64 {
        self.partition_count() as u64
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        idx as u64..idx as u64 + 1
    }
}

#[derive(Default)]
struct Trace {
    batches: Vec<ArrayRef>,
    probes: usize,
    pages: usize,
    wasted_bytes: usize,
    // Count dependent I/O rounds, excluding repolls in the same round.
    stalls: usize,
}

async fn drive(
    mut worker: ScanWorker,
    io: Arc<IoScheduler>,
    index: ReadTarget,
    page: ReadTarget,
    value: u8,
    late: bool,
    repoll_first: bool,
) -> VortexResult<Trace> {
    let mut trace = Trace::default();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(batch) => trace.batches.push(batch),
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Done => return Ok(trace),
            ScanWorkerProgress::Blocked(mut waiter) => {
                let mut reads = Vec::new();
                if repoll_first {
                    let ScanWorkerProgress::Blocked(next) = worker.step()? else {
                        panic!("no work ready before first dispatch");
                    };
                    waiter = next;
                    assert_eq!(io.take_reads(2, &mut reads), 2);
                } else {
                    assert_eq!(io.take_reads(2, &mut reads), 1);
                }
                trace.stalls += 1;
                if late && !repoll_first && reads[0].object == index.object {
                    // One more scheduling opportunity while the index is in flight.
                    let ScanWorkerProgress::Blocked(next) = worker.step()? else {
                        panic!("no runnable data before either read completes");
                    };
                    waiter = next;
                    io.take_reads(1, &mut reads);
                }
                for read in reads {
                    let bytes = if read.object == index.object {
                        trace.probes += 1;
                        vec![u8::from(value > 0)]
                    } else {
                        assert_eq!(read.object, page.object);
                        assert_eq!(read.read, page.read);
                        trace.pages += 1;
                        if value == 0 {
                            trace.wasted_bytes += PAGE_BYTES as usize;
                        }
                        vec![value; PAGE_BYTES as usize]
                    };
                    let buffer = BufferHandle::new_host(ByteBuffer::from(bytes));
                    io.complete(read.id, Ok(PhysicalReadResult::new(buffer, None)));
                }
                waiter.wait().await;
            }
        }
    }
}

fn run_trace<T: Send + 'static>(
    host: Host,
    task: impl Future<Output = VortexResult<T>> + Send + 'static,
) -> VortexResult<T> {
    match host {
        Host::Fixed => thread::spawn(move || run_fixed(task))
            .join()
            .expect("fixed worker"),
        Host::Tokio => Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .expect("runtime")
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(10), tokio::spawn(task))
                    .await
                    .expect("Tokio worker stalled")
                    .expect("Tokio worker")
            }),
    }
}

fn with_fallback(first: Arc<Plan>, manifest: bool) -> Arc<Plan> {
    if manifest {
        Plan::from_partition_source(Arc::new(Manifest(first)))
    } else {
        Plan::from_partitions(ID.clone(), vec![first, RowIdLeaf::new(1, 1).into_plan()])
    }
}

#[derive(Clone, Copy, Debug)]
enum EvidenceTarget {
    PendingSubtree,
    SelectedMorsel,
}

fn trial(
    host: Host,
    target: EvidenceTarget,
    manifest: bool,
    policy: EvidencePolicy,
    value: u8,
    late: bool,
    repoll_first: bool,
) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let read_target = |path, len| {
        let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
        ReadTarget::new(object, ByteRead::range(0, len))
    };
    let index = read_target("s3://fixture/index", 1);
    let page = read_target("s3://fixture/page", PAGE_BYTES);
    let decodes = Arc::new(AtomicUsize::new(0));
    let first = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(Arc::new(Page {
            data: DataPage(page),
            extra: None,
            decodes: Arc::clone(&decodes),
        }))),
        Arc::new(PositiveIndex(index)),
    ));
    let first = match target {
        EvidenceTarget::PendingSubtree => first,
        EvidenceTarget::SelectedMorsel => Arc::new(Plan::deleted(
            first,
            Arc::new(ResolvedDeleteSource::new(RowSet::empty())),
        )),
    };
    let plan = with_fallback(first, manifest);
    let filter = gt(root(), lit(0_u64)).bind(&ID)?;
    let request = ScanRequest::new(Some(filter), Emit::project_all(&ID));
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
        .with_options(ScanOptions::new().with_evidence_policy(policy))
        .with_row_limit(1)
        .start();
    let task = drive(scan.worker(), io, index, page, value, late, repoll_first);
    let trace = run_trace(host, task)?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut ids = Vec::new();
    for batch in trace.batches {
        ids.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
    }
    let expected = [u64::from(value), 1].into_iter().find(|&id| id > 0);
    assert_eq!(ids, expected.into_iter().collect::<Vec<_>>());

    let direct = matches!(policy, EvidencePolicy::SkipOptionalEvidence);
    let overlap = late && matches!(policy, EvidencePolicy::Adaptive);
    let calls = decodes.load(Ordering::Relaxed);
    let name = match host {
        Host::Fixed => "fixed",
        Host::Tokio => "tokio",
    };
    eprintln!(
        "{name} {target:?} manifest={manifest} {policy:?} value={value} late={late} probes={} skipped={} wasted_bytes={} decodes={calls} stalls={}",
        trace.probes,
        usize::from(trace.pages == 0),
        trace.wasted_bytes,
        trace.stalls,
    );
    assert_eq!(trace.probes, usize::from(!direct));
    assert_eq!(trace.pages, usize::from(value > 0 || direct || overlap));
    assert_eq!(
        trace.wasted_bytes,
        if value == 0 && (direct || overlap) {
            PAGE_BYTES as usize
        } else {
            0
        }
    );
    assert_eq!(
        trace.stalls,
        1 + usize::from(value > 0 && !direct && !overlap)
    );
    assert_eq!(calls > 0, value > 0 || direct);
    let io = scan.resource_snapshot().scheduler;
    assert_eq!(
        io.reclaimable_host_bytes, 0,
        "no page retained beyond its subtree"
    );
    assert_eq!(
        (
            io.queued_logical_reads,
            io.in_flight_reads,
            io.in_flight_bytes
        ),
        (0, 0, 0)
    );
    Ok(())
}

#[test]
fn optional_evidence_at_the_payload_dispatch_boundary() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for manifest in [false, true] {
            for policy in [
                EvidencePolicy::WaitForEvidence,
                EvidencePolicy::SkipOptionalEvidence,
                EvidencePolicy::Adaptive,
            ] {
                for value in [0, 2] {
                    for late in [false, true] {
                        for target in [
                            EvidenceTarget::PendingSubtree,
                            EvidenceTarget::SelectedMorsel,
                        ] {
                            trial(host, target, manifest, policy, value, late, false)?;
                            if late && policy == EvidencePolicy::Adaptive {
                                trial(host, target, manifest, policy, value, late, true)?;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Keys {
    dtype: DType,
    key: Arc<Plan>,
}

impl FieldSource for Keys {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
        assert_eq!(field, FieldOrdinal(1), "never price the projected payload");
        Some(Arc::clone(&self.key))
    }

    fn field_plans(&self, _: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        panic!("the negative index must win before any field is lowered")
    }
}

#[test]
fn negative_probe_races_only_one_resident_filter_read() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for structured in [false, true] {
            for late in [false, true] {
                let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
                let read_target = |path, len| {
                    let object =
                        io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
                    ReadTarget::new(object, ByteRead::range(0, len))
                };
                let index = read_target("s3://fixture/index", 1);
                let page = read_target("s3://fixture/key", PAGE_BYTES);
                let extra = read_target("s3://fixture/extra", PAGE_BYTES);
                let decodes = Arc::new(AtomicUsize::new(0));
                let key = Arc::new(Plan::Leaf(Arc::new(Page {
                    data: DataPage(page),
                    extra: Some(DataPage(extra)),
                    decodes: Arc::clone(&decodes),
                })));
                let (data, predicate) = if structured {
                    let dtype = DType::Struct(
                        StructFields::new(
                            FieldNames::from(["payload", "key"]),
                            vec![ID.clone(), ID.clone()],
                        ),
                        Nullability::NonNullable,
                    );
                    let data = Arc::new(Plan::Struct {
                        row_count: 1,
                        fields: Arc::new(Keys { dtype, key }),
                    });
                    (data, gt(col("key"), lit(0_u64)))
                } else {
                    (key, gt(root(), lit(0_u64)))
                };
                // Bind against a table schema whose key has the opposite ordinal.
                let table = if structured {
                    DType::Struct(
                        StructFields::new(
                            FieldNames::from(["key", "payload"]),
                            vec![ID.clone(), ID.clone()],
                        ),
                        Nullability::NonNullable,
                    )
                } else {
                    ID.clone()
                };
                let filter = predicate.bind(&table)?;
                let request = ScanRequest::new(Some(filter), Emit::project_all(&table));
                let plan = Arc::new(Plan::indexed(data, Arc::new(PositiveIndex(index))));
                let scan = Scan::builder_with_scheduler(
                    plan,
                    request,
                    Arc::clone(&io),
                    ScanOrder::RowOrdered,
                )?
                .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::Adaptive))
                .start();
                let task = drive(scan.worker(), io, index, page, 0, late, false);
                let trace = run_trace(host, task)?;
                assert!(trace.batches.is_empty());
                assert_eq!((trace.probes, trace.pages), (1, usize::from(late)));
                assert_eq!(decodes.load(Ordering::Relaxed), 0);
                assert_eq!(scan.resource_snapshot().scheduler.reclaimable_host_bytes, 0);
            }
        }
    }
    Ok(())
}

#[test]
fn a_resident_key_never_waits_for_an_optional_remote_index() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = io.register(ObjectSpec::object_storage("s3://fixture/index", Some(1)));
    let index = ReadTarget::new(object, ByteRead::range(0, 1));
    let filter = gt(root(), lit(0_u64)).bind(&ID)?;
    for host in [Host::Fixed, Host::Tokio] {
        let plan = Arc::new(Plan::indexed(
            RowIdLeaf::new(8, 1).into_plan(),
            Arc::new(PositiveIndex(index)),
        ));
        let scan = Scan::open_with_scheduler(
            plan,
            ScanRequest::new(Some(filter.clone()), Emit::project_all(&ID)),
            Arc::clone(&io),
            ScanOrder::Unordered,
        )?;
        let trace = run_trace(
            host,
            drive(
                scan.worker(),
                Arc::clone(&io),
                index,
                index,
                8,
                false,
                false,
            ),
        )?;
        assert_eq!((trace.stalls, trace.probes, trace.pages), (0, 0, 0));
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        assert_eq!(trace.batches.len(), 1);
        let actual = trace.batches[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(actual.as_slice::<u64>(), &[8]);
    }
    Ok(())
}
