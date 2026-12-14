//! Failed speculation must not force a query to visit a file beyond LIMIT.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::future::BoxFuture;
use scandal::format::SubtreeDemand;
use scandal::format::{Directory, FileFormat};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, PhysicalReadResult, ReadTarget};
use scandal::operator::scan::ScanWorkerProgress;
use scandal::plan::{IoCx, LazyNode, PartitionSource, Plan};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{
    DataPage, File, FooterFormat, Host, ID, Lowering, Rendezvous, collect, dynamic_limit,
    filter_limit,
};

#[derive(Debug, Default)]
struct BrokenFooter(AtomicUsize);

impl FileFormat for BrokenFooter {
    fn name(&self) -> &'static str {
        "broken"
    }

    fn extension(&self) -> &'static str {
        "broken"
    }

    fn open<'a>(
        &'a self,
        _: &'a ObjectSpec,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(vortex_err!("unreadable footer"))
        })
    }
}

#[derive(Debug)]
struct QueryBound(Arc<File>);

impl PartitionSource for QueryBound {
    fn partition_count(&self) -> usize {
        2
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn partition_plan(
        &self,
        idx: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        assert_eq!(idx, 0, "materialized a demand-bound child ahead of LIMIT");
        assert_eq!(demand.expect("dynamic snapshot").row_predicates().len(), 1);
        Ok(Arc::new(Plan::Lazy(Arc::<File>::clone(&self.0))))
    }
}

#[test]
fn dynamic_limit_only_reports_discovery_errors_on_demand() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        // Either LIMIT skips an opaque child, skips a failed independent
        // footer, or needs that footer after the first page fails the filter.
        for (opaque, value) in [(true, 3_u8), (false, 3), (false, 1)] {
            let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let object = io.register(ObjectSpec::nvme("mem://first", Some(1)));
            let page = ReadTarget::new(object, ByteRead::range(0, 1));
            let first = Arc::new(File {
                plan: Arc::new(Plan::Leaf(Arc::new(DataPage(page)))),
                lowered: Lowering::default(),
            });
            let broken = Arc::new(BrokenFooter::default());
            let plan = if opaque {
                Plan::from_partition_source(Arc::new(QueryBound(first)))
            } else {
                Directory::new(ID.clone())
                    .opened(first)
                    .unopened(
                        ObjectSpec::nvme("mem://broken", Some(1)),
                        Arc::<BrokenFooter>::clone(&broken),
                    )
                    .into_plan()?
            };
            let scan = dynamic_limit(plan, Arc::clone(&io), Arc::new(AtomicU64::new(2)))?;
            let mut worker = scan.worker();
            let task = async move {
                let ScanWorkerProgress::Blocked(waiter) =
                    worker.step().expect("speculation is optional")
                else {
                    panic!("expected the first page");
                };
                assert_eq!(broken.0.load(Ordering::Relaxed), usize::from(!opaque));
                let mut reads = Vec::new();
                assert_eq!(io.take_reads(2, &mut reads), 1);
                assert_eq!(reads[0].object, object);
                let bytes = BufferHandle::new_host(ByteBuffer::from(vec![value]));
                io.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
                waiter.wait().await;
                if value == 3 {
                    let batches = collect(worker, Rendezvous::Solo).await;
                    assert_eq!(broken.0.load(Ordering::Relaxed), usize::from(!opaque));
                    return batches;
                }
                let error = loop {
                    match worker.step() {
                        Ok(ScanWorkerProgress::Compute(work)) => {
                            match worker.complete(work.execute().expect("filter")) {
                                Ok(()) => {}
                                Err(error) => break error,
                            }
                        }
                        Ok(ScanWorkerProgress::Blocked(waiter)) => waiter.wait().await,
                        Ok(_) => panic!("missing demanded footer error"),
                        Err(error) => break error,
                    }
                };
                assert!(error.to_string().contains("unreadable footer"));
                assert_eq!(broken.0.load(Ordering::Relaxed), 2);
                Vec::new()
            };
            let batches = host.drive_tasks(std::iter::once(task));
            assert_eq!(batches.len(), usize::from(value == 3));
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        }
    }
    Ok(())
}

#[test]
fn failed_speculation_waits_for_the_demanded_footer() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for (location, dynamic) in [
            ("mem://first", true),
            ("mem://split", true),
            ("mem://split", false),
        ] {
            let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let first = ObjectSpec::nvme(location, Some(1));
            let object = io.register(first.clone());
            let broken = Arc::new(BrokenFooter::default());
            let plan = Directory::new(ID.clone())
                .unopened(first, Arc::new(FooterFormat(Lowering::default())))
                .unopened(
                    ObjectSpec::nvme("mem://broken", Some(1)),
                    Arc::<BrokenFooter>::clone(&broken),
                )
                .unopened(
                    ObjectSpec::nvme("mem://tail", Some(1)),
                    Arc::<BrokenFooter>::clone(&broken),
                )
                .into_plan()?;
            let scan = filter_limit(
                plan,
                Arc::clone(&io),
                dynamic.then(|| Arc::new(AtomicU64::new(3))),
            )?;
            let mut worker = scan.worker();
            let task = async move {
                // A failed speculative open is not a ready file. Repeated polls
                // must not retry it as the first available source of rows.
                let ScanWorkerProgress::Blocked(_) = worker.step().expect("start discovery") else {
                    panic!("expected pending footer");
                };
                let mut reads = Vec::new();
                assert_eq!(io.take_reads(2, &mut reads), 1);
                assert_eq!(reads[0].object, object);
                assert_eq!(broken.0.load(Ordering::Relaxed), 1);
                let ScanWorkerProgress::Blocked(waiter) =
                    worker.step().expect("retain pending footer")
                else {
                    panic!("no footer has completed successfully");
                };
                assert_eq!(broken.0.load(Ordering::Relaxed), 1);
                let bytes = BufferHandle::new_host(ByteBuffer::from(vec![2_u8]));
                io.complete(reads[0].id, Ok(PhysicalReadResult::new(bytes, None)));
                waiter.wait().await;
                let batches = collect(worker, Rendezvous::Solo).await;
                assert_eq!(broken.0.load(Ordering::Relaxed), 1);
                batches
            };
            let batches = host.drive_tasks(std::iter::once(task));
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
            assert_eq!(batches.len(), 1);
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let ids = batches[0].clone().execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(ids.as_slice::<u64>(), &[3]);
        }
    }
    Ok(())
}
