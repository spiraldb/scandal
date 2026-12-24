//! Dynamic residuals must not serialize independent file discovery under LIMIT.

#[path = "discovery/failures.rs"]
mod failures;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use scandal::format::{
    Directory, DirectorySnapshot, ExpansionRequest, FileCatalog, FileFormat, FileSchemaPolicy,
    OpenedFile,
};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, PhysicalReadResult, ReadTarget};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    BoundExpression, CompareOperator, IoContext, LazyNode, Plan, RowIdLeaf, dynamic, eq, lit, root,
};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::ScalarValue;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{DataPage, Host, ID, Rendezvous, collect};

type Lowering = Arc<OnceLock<BoundExpression>>;

#[derive(Debug)]
struct Catalog {
    files: [ObjectSpec; 2],
    opened: AtomicUsize,
    lowered: [Lowering; 2],
}

impl FileCatalog for Catalog {
    fn file_count(&self) -> usize {
        1_000_000
    }

    fn file(&self, idx: usize) -> VortexResult<(ObjectSpec, Arc<dyn FileFormat>)> {
        assert!(idx < 2, "opened tail file {idx} before LIMIT");
        assert!(self.opened.fetch_add(1, Ordering::Relaxed) < 2);
        let format = FooterFormat(Arc::clone(&self.lowered[idx]));
        Ok((self.files[idx].clone(), Arc::new(format)))
    }
}

#[derive(Debug)]
struct FooterFormat(Lowering);

fn footer_read(object: &ObjectSpec) -> ByteRead {
    let len =
        u32::try_from(object.object_len_bytes.expect("known footer length")).expect("small footer");
    ByteRead::range(0, len)
}

impl FileFormat for FooterFormat {
    fn name(&self) -> &'static str {
        "footer"
    }

    fn extension(&self) -> &'static str {
        "footer"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        Box::pin(async move {
            let target = ReadTarget::new(io.bind_object(object)?, footer_read(object));
            let buffers = io.fetch([target]).await?;
            let footer = buffers.get(&target).expect("footer");
            let base = u64::from(footer.as_host().as_slice()[0]);
            let file: Arc<dyn LazyNode> = Arc::new(File {
                plan: if object.identity.location.ends_with("split") {
                    Plan::from_partitions(
                        ID.clone(),
                        vec![
                            RowIdLeaf::new(base, 1).into_plan(),
                            RowIdLeaf::new(base + 1, 1).into_plan(),
                        ],
                    )
                } else {
                    RowIdLeaf::new(base, 2).into_plan()
                },
                lowered: Arc::clone(&self.0),
            });
            OpenedFile::try_new(file)
        })
    }
}

#[derive(Debug)]
struct File {
    plan: Arc<Plan>,
    lowered: Lowering,
}

impl LazyNode for File {
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Estimated(self.plan.row_domain().estimated_rows())
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let demand = request.demand_for(&ID);
        let [filter] = demand.row_predicates() else {
            panic!("expected a single residual filter");
        };
        let filter = &filter.expression;
        self.lowered.set(filter.clone()).expect("lowered twice");
        Box::pin(async move { Ok(Arc::clone(&self.plan)) })
    }
}

async fn hold_first_footer(
    scan: Arc<Scan>,
    io: Arc<IoScheduler>,
    footers: [ReadTarget; 2],
    repolls: usize,
) -> Vec<ArrayRef> {
    let mut worker = scan.worker();
    let ScanWorkerProgress::Blocked(mut waiter) = worker.step().expect("discover files") else {
        panic!("expected pending footers");
    };
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(3, &mut reads), 2, "serialized discovery");
    for _ in 0..repolls {
        let ScanWorkerProgress::Blocked(next) = worker.step().expect("repoll") else {
            panic!("no footer has completed");
        };
        waiter = next;
    }
    let snapshot = scan.resource_snapshot();
    assert_eq!(snapshot.active_expansion_permits, 2);
    assert_eq!(snapshot.scheduler.in_flight_reads, 2);
    assert_eq!(
        snapshot.scheduler.in_flight_bytes,
        footers[0].read.len() + footers[1].read.len()
    );
    assert_eq!(snapshot.scheduler.queued_logical_reads, 0);
    let finish = |idx: usize, base: u8| {
        let target = footers[idx];
        let read = reads
            .iter()
            .find(|r| r.object == target.object)
            .expect("file");
        assert_eq!(read.read, target.read);
        let buffer = BufferHandle::new_host(ByteBuffer::from(vec![base; target.read.len()]));
        io.complete(read.id, Ok(PhysicalReadResult::new(buffer, None)));
    };
    // File 1 contains [2, 3]. Dropping the predicate would incorrectly emit 2.
    finish(1, 2);
    waiter.wait().await;
    let batches = collect(worker, Rendezvous::Solo).await;
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    finish(0, 0);
    batches
}

#[test]
fn dynamic_filter_preserves_bounded_footer_overlap_on_both_hosts() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for is_dynamic in [false, true] {
            // With a full window, finishing file 1 releases just one byte.
            // Its resident rows must still progress while file 0 holds the rest.
            for (repolls, first_len) in [(0, 1), (3, 1), (3, 16 * 1024 - 1)] {
                let limits = if first_len == 1 {
                    IoLimits::default()
                } else {
                    IoLimits::new(16 * 1024, 2)
                };
                let io = Arc::new(IoScheduler::new(limits, None));
                let files = [
                    ObjectSpec::nvme("mem://0", Some(first_len)),
                    ObjectSpec::nvme("mem://1", Some(1)),
                ];
                let footers = files
                    .each_ref()
                    .map(|file| ReadTarget::new(io.register(file.clone()), footer_read(file)));
                let catalog = Arc::new(Catalog {
                    files,
                    opened: AtomicUsize::new(0),
                    lowered: Default::default(),
                });
                let snapshot = DirectorySnapshot::from_catalog(
                    ID.clone(),
                    Arc::<Catalog>::clone(&catalog),
                    FileSchemaPolicy::Exact,
                );
                let predicate = if is_dynamic {
                    dynamic(
                        CompareOperator::Eq,
                        || Some(ScalarValue::from(3_u64)),
                        ID.clone(),
                        true,
                        root(),
                    )
                } else {
                    eq(root(), lit(3_u64))
                };
                let request = ScanRequest::new(
                    Some(predicate.bind(&ID)?),
                    scandal::plan::Emit::project_all(&ID),
                );
                let scan = Scan::builder_with_scheduler(
                    Arc::clone(snapshot.root()),
                    request,
                    Arc::clone(&io),
                    ScanOrder::Unordered,
                )?
                .with_options(
                    ScanOptions::new()
                        .with_expected_workers(1)
                        .with_target_pending_expansions_per_worker(4)
                        .with_max_expansion_permits_per_scan(2),
                )
                .with_row_limit(1)
                .start();
                assert_eq!(scan.has_dynamic_filters(), is_dynamic);
                let scan = Arc::new(scan);
                let task = hold_first_footer(Arc::clone(&scan), io, footers, repolls);
                let batches = host.drive_tasks(std::iter::once(task));
                assert_eq!(catalog.opened.load(Ordering::Relaxed), 2);
                assert!(catalog.lowered[0].get().is_none());
                assert!(catalog.lowered[1].get().is_some());
                let snapshot = scan.resource_snapshot();
                assert_eq!(snapshot.peak_expansion_permits, 2);
                assert_eq!(snapshot.scheduler.queued_logical_reads, 0);
                assert_eq!(snapshot.scheduler.in_flight_reads, 0);
                let mut ctx = ExecutionCtx::new(scan.session().clone());
                assert_eq!(batches.len(), 1);
                let ids = batches[0].clone().execute::<PrimitiveArray>(&mut ctx)?;
                assert_eq!(ids.as_slice::<u64>(), &[3]);
            }
        }
    }
    Ok(())
}

fn dynamic_limit(
    plan: Arc<Plan>,
    io: Arc<IoScheduler>,
    cutoff: Arc<AtomicU64>,
) -> VortexResult<Scan> {
    filter_limit(plan, io, Some(cutoff))
}

fn filter_limit(
    plan: Arc<Plan>,
    io: Arc<IoScheduler>,
    cutoff: Option<Arc<AtomicU64>>,
) -> VortexResult<Scan> {
    let predicate = if let Some(cutoff) = cutoff {
        dynamic(
            CompareOperator::Gte,
            move || Some(ScalarValue::from(cutoff.load(Ordering::Relaxed))),
            ID.clone(),
            true,
            root(),
        )
    } else {
        eq(root(), lit(3_u64))
    };
    let request = ScanRequest::new(
        Some(predicate.bind(&ID)?),
        scandal::plan::Emit::project_all(&ID),
    );
    Ok(
        Scan::builder_with_scheduler(plan, request, io, ScanOrder::Unordered)?
            .with_options(
                ScanOptions::new()
                    .with_expected_workers(1)
                    .with_target_pending_expansions_per_worker(4)
                    .with_max_expansion_permits_per_scan(4),
            )
            .with_row_limit(1)
            .start(),
    )
}

const PAYLOAD_BYTES: u32 = 32 * 1024;

#[test]
fn metadata_overlaps_large_payload_without_lowering_ahead_of_feedback() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let object = io.register(ObjectSpec::nvme(
            "mem://data",
            Some(u64::from(PAYLOAD_BYTES)),
        ));
        let page = ReadTarget::new(object, ByteRead::range(0, PAYLOAD_BYTES));
        let file = ObjectSpec::nvme("mem://footer", Some(1));
        let footer = io.register(file.clone());
        let first = Lowering::default();
        let second = Lowering::default();
        let opaque = Lowering::default();
        let plan = Directory::new(ID.clone())
            .opened(Arc::new(File {
                plan: Arc::new(Plan::Leaf(Arc::new(DataPage(page)))),
                lowered: Arc::clone(&first),
            }))
            .unopened(file, Arc::new(FooterFormat(Arc::clone(&second))))
            .opened(Arc::new(File {
                plan: RowIdLeaf::new(0, 1).into_plan(),
                lowered: Arc::clone(&opaque),
            }))
            .into_plan()?;
        let cutoff = Arc::new(AtomicU64::new(2));
        let scan = dynamic_limit(plan, Arc::clone(&io), Arc::clone(&cutoff))?;
        let mut worker = scan.worker();
        let task = async move {
            let ScanWorkerProgress::Blocked(waiter) = worker.step().expect("start payload") else {
                panic!("expected payload and footer");
            };
            let mut pending = Vec::new();
            assert_eq!(io.take_reads(4, &mut pending), 2);
            let data = pending.iter().find(|r| r.object == object).expect("data");
            let meta = pending.iter().find(|r| r.object == footer).expect("footer");
            assert_eq!(data.read, page.read);
            assert_eq!(meta.read, ByteRead::range(0, 1));
            let finish = |id, bytes: Vec<u8>| {
                let buffer = BufferHandle::new_host(ByteBuffer::from(bytes));
                io.complete(id, Ok(PhysicalReadResult::new(buffer, None)));
            };
            finish(meta.id, vec![2]);
            waiter.wait().await;
            let ScanWorkerProgress::Blocked(waiter) = worker.step().expect("retain opened file")
            else {
                panic!("only the first file should be running");
            };
            assert!(first.get().is_some());
            assert!(second.get().is_none());
            assert!(opaque.get().is_none());
            // The held page fails both predicates. The opened file has [2, 3],
            // so lowering at the old generation could incorrectly emit 2.
            cutoff.store(3, Ordering::Relaxed);
            finish(data.id, vec![1; PAYLOAD_BYTES as usize]);
            waiter.wait().await;
            let batches = collect(worker, Rendezvous::Solo).await;
            assert_ne!(first.get().expect("first"), second.get().expect("second"));
            batches
        };
        let batches = host.drive_tasks(std::iter::once(task));
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        assert_eq!(batches.len(), 1);
        let mut ctx = ExecutionCtx::new(scan.session().clone());
        let ids = batches[0].clone().execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(ids.as_slice::<u64>(), &[3]);
    }
    Ok(())
}
