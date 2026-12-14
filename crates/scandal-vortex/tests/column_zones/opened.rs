//! Compare an opened file's cached evidence with a split taken before field discovery.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use scandal::format::ZoneRankingHint;
use scandal::io::{ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{FieldId, IoCx, Plan};
use scandal::split::WindowedPlan;
use scandal_vortex::{VortexFileNode, VortexLowerCx, VortexScanParams, builtin_lowerer_registry};
use vortex_error::VortexResult;
use vortex_file::VortexFile;
use vortex_session::VortexSession;

use super::{CLIP, Case, ROWS, ScanRun, Split, window_rows};

pub(super) async fn check_opened(
    session: &VortexSession,
    file: &VortexFile,
    bytes: &Bytes,
) -> VortexResult<()> {
    let footer = file.footer();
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
    assert_eq!(node.zone_segments().len(), 2);

    // The best surviving key zone [32768, 40960) crosses a physical
    // chunk cut at 36864. Its two halves must remain one ranked span.
    let run = ScanRun::new(session, footer, bytes, spec.clone())?;
    run.limit.store(40_000, Ordering::Relaxed);
    let mut request = Case::Tighten.request(footer.dtype(), &run.limit)?;
    request.requirements.dynamic_zone_cols = request.dynamic_filter_columns();
    request.hints.zone_order = Some(ZoneRankingHint {
        column: FieldId(0),
        descending: true,
        nulls_first: false,
    });
    let plan = run.open_plan(&node, &request).await?;
    assert!(matches!(plan.as_ref(), Plan::Struct { .. }));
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
        request.requirements.dynamic_zone_cols.push(FieldId(1));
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

impl ScanRun<'_> {
    async fn open_plan(
        &self,
        node: &VortexFileNode,
        request: &ScanRequest,
    ) -> VortexResult<Arc<Plan>> {
        let expansion = request.for_expansion(self.session);
        let params = VortexScanParams::for_request(&expansion, node.footer().dtype());
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = IoCx::new(&scope, &mut session);
        let (plan, _) = node.plan_scan(self.object, &params, &mut io).await?;
        Ok(plan)
    }
}
