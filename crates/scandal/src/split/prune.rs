//! Sans-IO evidence pruning driver for the splitter.

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll};

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::compile::EvidenceEvaluator;
use crate::format::ExpansionRequest;
use crate::io::IoScheduler;
use crate::plan::{
    EvidenceCost, IndexEvidence, NodeTask, Plan, RowSet, SecondaryIndex, ZoneBounds, ZoneSource,
};

#[derive(Debug)]
struct ZoneProof {
    c_idx: usize,
    task: NodeTask<Mask>,
}

/// Sans-IO state machine evaluating `ExpansionRequest::open_conjuncts` against an `ZoneSource`.
#[derive(Debug)]
pub(crate) struct ZonePruner {
    evidence: Arc<dyn ZoneSource>,
    bounds: ZoneBounds,
    request: Arc<ExpansionRequest>,
    live: Vec<bool>,
    phase: Option<ZoneProof>,
}

impl ZonePruner {
    pub(crate) fn start(
        evidence: Arc<dyn ZoneSource>,
        data: &Plan,
        request: Arc<ExpansionRequest>,
        scheduler: &Arc<IoScheduler>,
    ) -> Option<Self> {
        let bounds = evidence.zone_bounds();
        if bounds.is_empty() || !bounds.covers_plan(data) {
            return None;
        }
        let nzones = bounds.len();
        let mut driver = Self {
            evidence,
            bounds,
            request,
            live: vec![true; nzones],
            phase: None,
        };
        driver.advance_conjunct(0, scheduler);
        Some(driver)
    }

    pub(crate) fn num_zones(&self) -> usize {
        self.bounds.len()
    }

    /// Polls active `ZoneSource` futures; returns `Poll::Ready(Ok(Some(surviving_runs)))` when
    /// partial zones survive, `Poll::Ready(Ok(None))` when all zones survive unpruned, or
    /// `Poll::Ready(Ok(Some(vec![])))` when 100% of zones are pruned.
    pub(crate) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        scheduler: &Arc<IoScheduler>,
    ) -> Poll<VortexResult<Option<Vec<Range<u64>>>>> {
        let nzones = self.bounds.len();

        loop {
            let Some(mut phase) = self.phase.take() else {
                return Poll::Ready(Ok(self.finalize_runs()));
            };

            match phase.task.poll(cx) {
                Poll::Ready(Ok(mask)) => {
                    if mask.len() == nzones {
                        for (z, live) in self.live.iter_mut().enumerate() {
                            if mask.value(z) {
                                *live = false;
                            }
                        }
                        if self.live.iter().all(|&b| !b) {
                            return Poll::Ready(Ok(Some(Vec::new())));
                        }
                    }
                    self.advance_conjunct(phase.c_idx + 1, scheduler);
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {
                    self.phase = Some(phase);
                    return Poll::Pending;
                }
            }
        }
    }

    fn advance_conjunct(&mut self, mut c_idx: usize, scheduler: &Arc<IoScheduler>) {
        while c_idx < self.request.open_conjuncts().len() {
            if self.evidence.zone_stat_cost().is_some()
                && let Some(proof) = &self.request.open_conjuncts()[c_idx].falsify_proof
            {
                let ev = Arc::clone(&self.evidence);
                let arg = (
                    proof.clone(),
                    self.bounds.clone(),
                    self.request.session().clone(),
                );
                let task =
                    NodeTask::new(ev, arg, scheduler, |src, (pf, bnds, session), node_io| {
                        Box::pin(async move {
                            let mut exec_ctx = ExecutionCtx::new(session.clone());
                            EvidenceEvaluator::eval_compiled_proof(
                                pf,
                                src,
                                bnds,
                                node_io,
                                &mut exec_ctx,
                            )
                            .await
                        })
                    });
                self.phase = Some(ZoneProof { c_idx, task });
                return;
            }
            c_idx += 1;
        }
        self.phase = None;
    }

    fn finalize_runs(&mut self) -> Option<Vec<Range<u64>>> {
        if self.live.iter().all(|&b| b) {
            return None;
        }
        let mut runs: Vec<Range<u64>> = Vec::new();
        for (z, &is_live) in self.live.iter().enumerate() {
            if !is_live {
                continue;
            }
            if let Some(r) = self.bounds.zone_row_range(z)
                && r.start < r.end
            {
                if let Some(last) = runs.last_mut()
                    && last.end == r.start
                {
                    last.end = r.end;
                } else {
                    runs.push(r);
                }
            }
        }
        Some(runs)
    }
}

/// Only resident lookups can reduce a split. The resulting restriction
/// survives slicing in child coordinates. Each split runs its own residual,
/// even if the lookup happened to be exact for the original request.
pub(super) fn lookup_rows(
    indexes: Vec<Arc<dyn SecondaryIndex>>,
    request: Arc<ExpansionRequest>,
    rows: u64,
    scheduler: &Arc<IoScheduler>,
) -> NodeTask<Option<RowSet>> {
    NodeTask::new(request, indexes, scheduler, move |request, indexes, io| {
        Box::pin(async move {
            let mut candidates: Option<RowSet> = None;
            for conjunct in request.open_conjuncts() {
                for source in indexes {
                    let answer = match source.prepare_index(conjunct) {
                        Some((EvidenceCost::InMemory, prepared)) => {
                            prepared.eval(0..rows, io).await?
                        }
                        Some(_) => continue,
                        None if source.index_cost(&conjunct.eval)
                            == Some(EvidenceCost::InMemory) =>
                        {
                            source.eval_index(&conjunct.eval, 0..rows, io).await?
                        }
                        None => continue,
                    };
                    if let IndexEvidence::Candidates(hits) | IndexEvidence::Exact(hits) =
                        answer.within_child(rows)
                    {
                        let hits = match candidates.take() {
                            Some(previous) => previous.intersect(&hits),
                            None => hits,
                        };
                        if hits.is_empty() {
                            return Ok(Some(hits));
                        }
                        candidates = Some(hits);
                    }
                    break;
                }
            }
            Ok(candidates)
        })
    })
}
