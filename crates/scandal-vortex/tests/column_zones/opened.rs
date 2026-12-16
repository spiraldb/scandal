//! Compare an opened file's cached evidence with a split taken before field discovery.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use scandal::SegmentBudget;
use scandal::format::ZoneRankingHint;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{Emit, FieldOrdinal, IoContext, LazyNode, Plan, root};
use scandal::split::WindowedPlan;
use scandal_vortex::{
    VortexFileNode, VortexLazyTableFile, VortexLowerCx, builtin_lowerer_registry,
};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::PrimitiveArray;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::VortexFile;
use vortex_session::VortexSession;

use super::{CLIP, Case, ROWS, ScanRun, Split, window_rows};

pub(super) async fn check_opened(
    session: &VortexSession,
    file: &VortexFile,
    bytes: &Bytes,
) -> VortexResult<()> {
    let footer = file.footer();
    check_segment_budget(session, file, bytes, 1)?;
    check_segment_budget(session, file, bytes, 2)?;
    // Disable gap coalescing so a range touching a rejected chunk signals a real read.
    let spec = ObjectSpec::new(
        ObjectIdentity::named("misaligned-opened"),
        16,
        None,
        Some(bytes.len() as u64),
    );
    let node = VortexFileNode::from_reader(
        spec.clone(),
        footer.clone(),
        file.segment_source().as_ref(),
        session.clone(),
    )
    .await?;
    assert_eq!(node.zone_segments().len(), 0);

    // The best surviving key zone [32768, 40960) crosses a physical
    // chunk cut at 36864. Its two halves must remain one ranked span.
    let run = ScanRun::new(session, footer, bytes, spec.clone())?;
    run.limit.store(40_000, Ordering::Relaxed);
    let mut request = Case::Tighten.request(footer.dtype(), &run.limit)?;
    request.requirements.dynamic_zone_cols = request.dynamic_filter_columns();
    request.hints.zone_order = Some(ZoneRankingHint {
        column: FieldOrdinal(0),
        descending: true,
        nulls_first: false,
    });
    let plan = run.open_plan(&node, &request).await?;
    // A later cutoff must have a single resident proof over the siblings.
    let Plan::Zoned { data, zones } = plan.as_ref() else {
        return Err(vortex_err!("missing ranked key evidence"));
    };
    assert!(
        zones
            .source(data)
            .is_some_and(|source| source.zone_bounds().covers_plan(data))
    );
    assert_eq!(window_rows(&plan)?, vec![8_192; 5]);
    run.check(plan, request, Split::Warm, Case::Tighten, 0..40_000, &[])?;

    for case in [
        Case::Independent,
        Case::Cross,
        Case::Aggregate,
        Case::Tighten,
    ] {
        let run = ScanRun::new(session, footer, bytes, spec.clone())?;
        // This bound cuts the file at open and tightens again after the first window.
        run.limit.store(56_321, Ordering::Relaxed);
        let mut request = case.request(footer.dtype(), &run.limit)?;
        request.requirements.dynamic_zone_cols = request.dynamic_filter_columns();
        let plan = run.open_plan(&node, &request).await?;
        let windows = window_rows(&plan)?;
        // A cached footer from the DataSource bridge must yield the same
        // physical windows, even when the predicate changes during execution.
        let bridge = VortexLazyTableFile::new(run.object, footer.dtype().clone(), session.clone())
            .with_cached_footer(footer.clone());
        let bridged = run.open_plan(&bridge, &request).await?;
        assert_eq!(window_rows(&bridged)?, windows);
        let retained = windows.iter().sum::<u64>();
        match case {
            // a starts retaining at its third zone. The last surviving b
            // zone ends inside the final full data chunk of that column.
            Case::Independent | Case::Aggregate => assert_eq!(retained, 73_728 - 16_384),
            Case::Cross => assert!(retained < ROWS as u64),
            Case::Tighten => assert_eq!(retained, 57_344),
            Case::Sparse => unreachable!(),
        }

        // A second column's unrelated statistics have different cuts. Adding
        // them must not change work units or grant additional pruning rights.
        request.requirements.dynamic_zone_cols.push(FieldOrdinal(1));
        let additional = run.open_plan(&node, &request).await?;
        assert_eq!(window_rows(&additional)?, windows);
        let reads = run.check(
            additional,
            request,
            Split::Warm,
            case,
            0..ROWS as u64,
            &windows,
        )?;
        assert_eq!(reads.counts(&reads.metadata), (0, 0));
        // The first a chunk is wholly below the static predicates. For the
        // dynamic scan the final a chunk lies above even the initial bound.
        let rejected = if case == Case::Tighten { 6 } else { 0 };
        assert_eq!(reads.counts(&reads.payload[rejected..=rejected]), (0, 0));
    }

    // Independent split planning must not turn the same physical segment
    // into a new read at every work boundary.
    for case in [Case::Cross, Case::Independent] {
        let run = ScanRun::new(session, footer, bytes, spec.clone())?;
        let request = case.request(footer.dtype(), &run.limit)?;
        let cx = VortexLowerCx::new(
            builtin_lowerer_registry(),
            file.segment_source(),
            Arc::clone(footer.segment_map()),
            session,
            run.object,
            Arc::new(AtomicU64::new(1)),
        )
        .with_partitioned_struct();
        let parent = cx.lower(footer.layout())?;
        let children = CLIP
            .step_by(super::BLOCK)
            .map(|start| {
                WindowedPlan::slice(&parent, start..CLIP.end.min(start + super::BLOCK as u64))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let splits = Plan::try_from_partitions(footer.dtype().clone(), children)?;
        let windows = window_rows(&splits)?;
        assert_eq!(windows.len(), 19);
        let reads = run.check(splits, request, Split::Windowed, case, CLIP, &windows)?;
        assert_eq!(reads.counts(&reads.payload).1, 0, "refetched payload");
        assert_eq!(reads.counts(&reads.metadata).1, 0, "refetched metadata");
    }
    for case in [Case::Independent, Case::Cross, Case::Aggregate] {
        let run = ScanRun::new(session, footer, bytes, spec.clone())?;
        let request = case.request(footer.dtype(), &run.limit)?;
        let parent = VortexLowerCx::new(
            builtin_lowerer_registry(),
            file.segment_source(),
            Arc::clone(footer.segment_map()),
            session,
            run.object,
            Arc::new(AtomicU64::new(1)),
        )
        .with_target_morsel_rows(Some(ROWS as u64))
        .lower(footer.layout())?;
        // No mapped stats, field plans or reads before slicing the struct.
        let split = WindowedPlan::slice(&parent, CLIP)?;
        let windows = window_rows(&split)?;
        assert_eq!(windows, [CLIP.end - CLIP.start]);
        run.check(split, request, Split::Windowed, case, CLIP, &windows)?;
    }
    Ok(())
}

// Keep decoded segments alive across scans. Each scan drops its output and
// scope before the next physical read must fit in the same host budget.
fn check_segment_budget(
    session: &VortexSession,
    file: &VortexFile,
    bytes: &Bytes,
    slots: usize,
) -> VortexResult<()> {
    let footer = file.footer();
    let chunks = footer.layout().children()?[0].children()?[0].children()?;
    let lengths = [0, 1].map(|i| {
        let id = *chunks[i].segment_ids()[0];
        footer.segment_map()[id as usize].length as usize
    });
    let capacity = slots * lengths[0].max(lengths[1]);
    let budget = SegmentBudget::new(capacity);
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let object = scheduler.register(ObjectSpec::nvme("one-segment", Some(bytes.len() as u64)));
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes.clone());
    let cx = VortexLowerCx::new(
        builtin_lowerer_registry(),
        file.segment_source(),
        Arc::clone(footer.segment_map()),
        session,
        object,
        Arc::new(AtomicU64::new(1)),
    );
    let mut base = 0_i64;
    for (i, chunk) in chunks.iter().take(2).enumerate() {
        let leaf = cx.lower(chunk)?;
        let plan = Plan::try_from_partitions(
            chunk.dtype().clone(),
            vec![
                WindowedPlan::slice(&leaf, 17..129)?,
                WindowedPlan::slice(&leaf, 129..257)?,
            ],
        )?;
        let request = ScanRequest::new(None, Emit::Project(root().bind(chunk.dtype())?));
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_session(session.clone())
        .start();
        let mut worker = scan.worker();
        let mut ctx = session.create_execution_ctx();
        let mut got = Vec::new();
        for step in 0..128 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute_with(&mut ctx))?
                }
                ScanWorkerProgress::Batch(arr) => got
                    .extend_from_slice(arr.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>()),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            driver.drive_sync(&scheduler, 1)?;
            assert!(budget.total_bytes() <= capacity);
            if step == 127 {
                return Err(vortex_err!("stalled reading primitive segment {i}"));
            }
        }
        assert!(got.into_iter().eq(base + 17..base + 257));
        base += chunk.row_count() as i64;
        // The scheduler declines optional entries larger than half the
        // budget. Only require reuse when the transfer qualifies.
        if slots == 2 {
            assert_eq!(
                driver.total_gets(),
                i + 1,
                "each window refetched its segment"
            );
        }
        assert_eq!(cx.shared_state().decoded_segments().transient_len(), i + 1);
        drop(worker);
        drop(scan);
        assert_eq!(budget.total_bytes(), 0, "decoded cache pinned host I/O");
    }
    Ok(())
}

impl ScanRun<'_> {
    async fn open_plan(
        &self,
        node: &dyn LazyNode,
        request: &ScanRequest,
    ) -> VortexResult<Arc<Plan>> {
        let expansion = request.for_expansion(self.session);
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let mut fut = std::pin::pin!(node.expand(&expansion, &mut io));
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                std::task::Poll::Ready(res) => return res,
                std::task::Poll::Pending => {
                    assert!(
                        self.driver.drive_sync(&self.scheduler, 16)? > 0,
                        "open_plan stalled with no pending I/O"
                    );
                }
            }
        }
    }
}
