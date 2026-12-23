//! Drive a real footer open through a scan whose host runs CPU work remotely.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, ThreadId};

use futures::future::BoxFuture;
use scandal::RowDomain;
use scandal::budget::SegmentBudget;
use scandal::format::ExpansionRequest;
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, LazyNode, Plan};
use vortex_array::IntoArray;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::DType;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{SegmentSpec, WriteOptionsSessionExt};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::{LayoutId, LayoutRef};

use super::{FooterTail, VortexPlanBuilder};
use crate::tests::{ObjectStoreIoPump, make_vortex_session};
use crate::{StructLowerer, VortexLayoutLowerer, VortexLowerCx};

#[derive(Debug)]
struct CheckedLowerer {
    driver: ThreadId,
    lowered: AtomicBool,
}

impl VortexLayoutLowerer for CheckedLowerer {
    fn id(&self) -> LayoutId {
        StructLowerer.id()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        if !self.lowered.swap(true, Ordering::Relaxed) {
            assert_ne!(thread::current().id(), self.driver);
        }
        StructLowerer.lower(layout, cx)
    }
}

#[derive(Debug)]
struct File {
    builder: VortexPlanBuilder,
    dtype: DType,
    driver: ThreadId,
}

impl LazyNode for File {
    fn row_domain(&self) -> RowDomain {
        RowDomain::Exact(2048)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            assert_eq!(thread::current().id(), self.driver);
            let (_, plan) = self.builder.open_sans_io(None, io).await?;
            assert_eq!(thread::current().id(), self.driver);
            Ok(plan)
        })
    }
}

#[test]
fn lazy_open_dispatches_lowering_and_reuses_tail() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let values = PrimitiveArray::from_iter(0..2048_i64).into_array();
        let batch = StructArray::from_fields(&[("id", values)])?.into_array();
        let dtype = batch.dtype().clone();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, batch.to_array_stream())
            .await?;
        let bytes = buf.freeze();

        let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let object = scheduler.register(ObjectSpec::object_storage("s3://bucket/lazy.vx", None));
        let driver = thread::current().id();
        let lowerer = Arc::new(CheckedLowerer {
            driver,
            lowered: AtomicBool::new(false),
        });
        let mut builder = VortexPlanBuilder::new(session, object).with_target_morsel_rows(None);
        builder.registry.register(lowerer.clone());
        let request = ScanRequest::project_columns(
            &dtype,
            None,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?;
        let plan = Arc::new(Plan::Lazy(Arc::new(File {
            builder,
            dtype,
            driver,
        })));
        let scan =
            Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        let mut reads = 0;
        let mut rows = 0;
        for _ in 0..256 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let result = thread::spawn(move || work.execute()).join().unwrap();
                    worker.complete(result)?;
                }
                ScanWorkerProgress::Batch(batch) => rows += batch.len(),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    reads += ObjectStoreIoPump::pump_in_memory(&scheduler, &bytes);
                }
                ScanWorkerProgress::Done => {
                    assert!(lowerer.lowered.load(Ordering::Relaxed));
                    assert_eq!(reads, 1);
                    assert_eq!(rows, 2048);
                    return Ok(());
                }
            }
        }
        vortex_bail!("lazy Vortex open failed to make progress")
    })
}

#[test]
fn metered_tail_reserves_data_segments_and_detaches_metadata_only_when_bounded() -> VortexResult<()>
{
    let budget = SegmentBudget::new(4096);
    let tail = FooterTail {
        budget: Some(budget.clone()),
        start: 0,
        bytes: ByteBuffer::full(7, 1024),
    };
    let data_spec = SegmentSpec {
        offset: 0,
        length: 512,
        alignment: Alignment::DEFAULT_ALIGNMENT,
    };
    let reserved = tail
        .segment(&data_spec)?
        .expect("default-aligned data segment reserves from SegmentBudget");
    assert_eq!(budget.total_bytes(), 512);
    drop(reserved);
    assert_eq!(budget.total_bytes(), 0);

    // Over-aligned data segments are declined under a metered SegmentBudget.
    let aligned_spec = SegmentSpec {
        offset: 0,
        length: 512,
        alignment: Alignment::new(512),
    };
    assert!(tail.segment(&aligned_spec)?.is_none());

    // Metadata segments (e.g. `ZonedLayout` stats) detach cleanly without holding budget.
    let detached = tail
        .detach_metadata_segment(&aligned_spec)?
        .expect("covered metadata segment should detach");
    let host = detached.as_host_opt().expect("host buffer");
    assert_eq!(host.len(), 512);
    assert!(host.is_aligned(aligned_spec.alignment));
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}

#[test]
fn footer_tail_eligibility_matches_complete_segment_coverage() -> VortexResult<()> {
    let tail = FooterTail {
        budget: None,
        start: 512,
        bytes: ByteBuffer::full(0, 1024),
    };
    let segment = |offset| SegmentSpec {
        offset,
        length: 64,
        alignment: Alignment::new(1),
    };
    for offsets in [vec![], vec![0, 511], vec![0, 512], vec![511, 513, 513]] {
        let segments: Vec<_> = offsets.into_iter().map(segment).collect();
        let mut found = false;
        for spec in &segments {
            found |= tail.segment(spec)?.is_some();
        }
        assert_eq!(tail.covers_segments(&segments), found);
    }
    Ok(())
}
