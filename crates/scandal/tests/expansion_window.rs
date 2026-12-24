//! cargo +ohm test -p scandal --test expansion_window --profile samply -- --ignored --nocapture
//! One worker, one footer and one payload per file. Each blocked turn completes
//! a wave of physical reads. Wall times exclude simulated latency. Expansion
//! times sum work inside the node, excluding suspension at the footer fetch.
//! Window 0 eagerly fetches all footers before starting the scan.
//! Wasted work is relative to the final join, including work before publication.

#![allow(clippy::expect_used, clippy::panic, clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use futures::future::BoxFuture;
use scandal::RowDomain;
use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::ExpansionRequest;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectSpec,
    PhysicalReadResult, ReadBatchStep, ReadTarget,
};
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{
    BoundExpression, CompareOperator, DecodeContext, Emit, IoContext, LazyNode, LeafNode,
    MetadataSource, Plan, ReadBuffers, RowSet, ZoneBounds, ZoneSource, dynamic, root,
};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{Scalar, ScalarValue};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

const FILES: usize = 128;
const KEEP: u64 = 16;
static ID: DType = DType::Primitive(PType::U64, Nullability::NonNullable);

#[derive(Debug)]
struct File {
    footer: ReadTarget,
    expansion_ns: Arc<AtomicU64>,
    opened: Arc<[AtomicU64; 2]>,
}

impl LazyNode for File {
    fn metadata_source(&self) -> Option<&dyn MetadataSource> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn row_domain(&self) -> RowDomain {
        RowDomain::Exact(1)
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let buffers = io.fetch([self.footer]).await?;
            Ok(self.open(buffers.get(&self.footer).expect("footer")))
        })
    }
}

// The footer is independent of the current predicate. Publish its result
// separately so the worker can overlap discovery while waiting for feedback.
impl MetadataSource for File {
    fn load<'a>(
        &'a self,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async move {
            let buffers = io.fetch([self.footer]).await?;
            let page = self.open(buffers.get(&self.footer).expect("footer"));
            let loaded: Arc<dyn LazyNode> = Arc::new(Opened(page));
            Ok(loaded)
        })
    }
}

#[derive(Debug)]
struct Opened(Arc<Plan>);

impl LazyNode for Opened {
    fn dtype(&self) -> &DType {
        &ID
    }

    fn row_domain(&self) -> RowDomain {
        RowDomain::Exact(1)
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move { Ok(Arc::clone(&self.0)) })
    }
}

impl File {
    fn open(&self, footer: &BufferHandle) -> Arc<Plan> {
        let start = Instant::now();
        let offset = u64::from(footer.as_host().as_slice()[0]) * 2 + 1;
        let page = ReadTarget::new(self.footer.object, ByteRead::range(offset, 1));
        let plan = Arc::new(Plan::Leaf(Arc::new(Page(page))));
        self.expansion_ns.fetch_add(
            u64::try_from(start.elapsed().as_nanos()).expect("duration"),
            Ordering::Relaxed,
        );
        self.opened[usize::from(offset / 2 >= KEEP)].fetch_add(1, Ordering::Relaxed);
        plan
    }
}

#[derive(Debug)]
struct Page(ReadTarget);

impl LeafNode for Page {
    fn dtype(&self) -> &DType {
        &ID
    }

    fn row_count(&self) -> u64 {
        1
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if !rows.is_empty() {
            out.push(IoRequest::new(
                self.0,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(!rows.is_empty());
        let page = buffers.get(&self.0).expect("payload");
        Ok(PrimitiveArray::from_iter([u64::from(page.as_host().as_slice()[0])]).into_array())
    }
}

#[derive(Debug)]
struct Manifest(Arc<ZoneFacts>);

impl ZoneSource for Manifest {
    fn zone_bounds(&self) -> ZoneBounds {
        self.0.bounds().clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn resident_proof_column(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<scandal::compile::evidence::ProofColumn>> {
        Ok(input
            .filter(|e| e.is_root())
            .map(|_| scandal::compile::evidence::ProofColumn::Facts(Arc::clone(&self.0))))
    }
}

fn run(window: usize, arrival: usize, sample: usize) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::new(1 << 20, FILES), None));
    let expansion_ns = Arc::new(AtomicU64::default());
    let opened = Arc::new(<[AtomicU64; 2]>::default());
    let mut files = Vec::new();
    for id in 0..FILES as u64 {
        let object = io.register(ObjectSpec::nvme(format!("mem://file/{id}"), Some(256)));
        let file = File {
            footer: ReadTarget::new(object, ByteRead::range(2 * id, 1)),
            opened: Arc::clone(&opened),
            expansion_ns: Arc::clone(&expansion_ns),
        };
        files.push(file);
    }
    let facts = ZoneFacts::column(
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: FILES as u64,
        },
        root().bind(&ID)?,
        (0..FILES as u64)
            .map(|id| {
                Some(ZoneStats {
                    min: Some(Scalar::from(id)),
                    max: Some(Scalar::from(id)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                })
            })
            .collect(),
    )?;
    let manifest = Arc::new(Manifest(Arc::new(facts)));
    let mut reads = Vec::new();
    let mut waves = 0;
    let mut counts = [0_usize; 2];
    let mut wasted = [0_usize; 2];
    let mut complete_wave = || {
        assert!(io.take_reads(FILES * 2, &mut reads) > 0, "stalled worker");
        waves += 1;
        for read in reads.drain(..) {
            let offset = read.read.response_range(Some(256)).expect("offset").start;
            let id = offset / 2;
            let kind = usize::try_from(offset % 2).expect("kind");
            counts[kind] += 1;
            wasted[kind] += usize::from(id >= KEEP);
            assert_eq!(read.read.len(), 1);
            let data = BufferHandle::new_host(ByteBuffer::from(vec![
                u8::try_from(id).expect("fixture id"),
            ]));
            io.complete(read.id, Ok(PhysicalReadResult::new(data, None)));
        }
    };
    let start = Instant::now();
    let mut children = Vec::new();
    if window == 0 {
        let scope = io.scope();
        let mut session = scope.session();
        let mut batch = IoContext::new(&scope, &mut session)
            .submit_fetch(files.iter().map(|file| file.footer), FetchPriority::Normal);
        let footers = loop {
            match batch.poll() {
                ReadBatchStep::Blocked(_) => complete_wave(),
                ReadBatchStep::Ready(result) => break result.expect("all footers"),
            }
        };
        assert_eq!(footers.len(), FILES);
        for (file, footer) in files.into_iter().zip(footers) {
            children.push(file.open(&footer));
        }
    } else {
        for file in files {
            let data = Arc::new(Plan::Lazy(Arc::new(file)));
            children.push(data);
        }
    }
    let ready = Arc::new(AtomicBool::new(arrival == 0));
    let published = Arc::clone(&ready);
    let filter = dynamic(
        CompareOperator::Lt,
        move || {
            published
                .load(Ordering::Relaxed)
                .then(|| ScalarValue::from(KEEP))
        },
        ID.clone(),
        true,
        root(),
    );
    let request = ScanRequest::new(Some(filter.bind(&ID)?), Emit::project_all(&ID));
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::zoned(
            Plan::from_partitions(ID.clone(), children),
            manifest,
        )),
        request,
        Arc::clone(&io),
        ScanOrder::Unordered,
    )?
    .with_options(
        ScanOptions::new()
            .with_target_pending_expansions_per_worker(window.max(1))
            .with_max_expansion_permits_per_scan(window.max(1)),
    )
    .start();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut output = Vec::new();
    let mut first_us = None;
    let mut worker = scan.worker();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
            }
            ScanWorkerProgress::Batch(batch) => {
                first_us.get_or_insert_with(|| start.elapsed().as_micros());
                output.extend_from_slice(
                    batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>(),
                );
                if output.len() >= arrival {
                    ready.store(true, Ordering::Relaxed);
                }
            }
            ScanWorkerProgress::Blocked(_) => {
                complete_wave();
            }
            ScanWorkerProgress::Done => break,
        }
    }
    let total_us = start.elapsed().as_micros();
    assert!(ready.load(Ordering::Relaxed));
    // A join still checks keys returned while the dynamic bound was unknown.
    output.retain(|&id| id < KEEP);
    output.sort_unstable();
    assert!(output.into_iter().eq(0..KEEP));
    let snapshot = scan.resource_snapshot();
    assert_eq!(snapshot.active_expansion_permits, 0);
    assert!(snapshot.peak_expansion_permits <= window);
    let [used, unused] = opened.each_ref().map(|n| n.load(Ordering::Relaxed));
    assert_eq!(used, KEEP);
    if window == 4 && arrival <= 1 {
        assert!(snapshot.peak_expansion_permits > 1);
        assert!(unused <= 4);
        assert_eq!(wasted[1], 0);
        if arrival == 0 {
            assert_eq!(unused, 0);
        }
    }
    if sample != 0 {
        println!(
            "{sample},{arrival},{window},{},{waves},{},{unused},{},{},{},{},{},{},{total_us}",
            snapshot.peak_expansion_permits,
            used + unused,
            counts[0],
            wasted[0],
            counts[1],
            wasted[1],
            expansion_ns.load(Ordering::Relaxed),
            first_us.expect("first batch"),
        );
    }
    Ok(())
}

#[test]
fn selected_files_overlap_metadata_without_committing_unmatched_payload() -> VortexResult<()> {
    run(4, 0, 0)?;
    run(4, 1, 0)
}

#[test]
#[ignore = "dynamic join expansion experiment"]
fn expansion_window() -> VortexResult<()> {
    println!(
        "sample,arrival_rows,window,peak,waves,opens,wasted_opens,footers,wasted_footers,pages,wasted_pages,expand_ns,first_us,total_us"
    );
    for sample in 0..=5 {
        for arrival in [0, 1, FILES / 2] {
            for window in [0, 1, 4, FILES] {
                run(window, arrival, sample)?;
            }
        }
    }
    Ok(())
}
