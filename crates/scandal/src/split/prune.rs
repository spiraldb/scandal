//! Sans-IO evidence pruning driver for the splitter.

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll};

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::compile::EvidenceEvaluator;
use crate::format::ScanRequest;
use crate::io::IoScheduler;
use crate::plan::{
    EvidenceCost, EvidenceSource, IndexEvidence, NodeTask, Plan, PreparedIndex, RowSet, ZoneBounds,
};

#[derive(Debug)]
enum PrunePhase {
    EvalFalsify {
        c_idx: usize,
        task: NodeTask<VortexResult<Mask>>,
    },
    EvalIndex {
        c_idx: usize,
        task: NodeTask<VortexResult<IndexEvidence>>,
    },
}

/// Sans-IO state machine evaluating `ScanRequest::open_conjuncts` against an `EvidenceSource`.
#[derive(Debug)]
pub(crate) struct IndexedPruneDriver {
    evidence: Arc<dyn EvidenceSource>,
    total_rows: u64,
    bounds: ZoneBounds,
    request: Arc<ScanRequest>,
    live: Vec<bool>,
    phase: Option<PrunePhase>,
}

impl IndexedPruneDriver {
    pub(crate) fn start(
        evidence: Arc<dyn EvidenceSource>,
        data: &Plan,
        request: Arc<ScanRequest>,
        scheduler: &Arc<IoScheduler>,
    ) -> Option<Self> {
        let bounds = evidence.zone_bounds();
        if bounds.is_empty() || !bounds.covers_plan(data) {
            return None;
        }
        let total_rows = data.row_count();
        let nzones = bounds.len();
        let mut driver = Self {
            evidence,
            total_rows,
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

    /// Polls active `EvidenceSource` futures; returns `Poll::Ready(Ok(Some(surviving_runs)))` when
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

            match &mut phase {
                PrunePhase::EvalFalsify { c_idx, task } => match task.poll(cx) {
                    Poll::Ready(Ok(falsified_mask)) => {
                        let n = nzones.min(falsified_mask.len());
                        for (z, live) in self.live.iter_mut().enumerate().take(n) {
                            if falsified_mask.value(z) {
                                *live = false;
                            }
                        }
                        if self.live.iter().all(|&b| !b) {
                            return Poll::Ready(Ok(Some(Vec::new())));
                        }
                        let cur_c = *c_idx;
                        if !self.maybe_start_index(cur_c, scheduler) {
                            self.advance_conjunct(cur_c + 1, scheduler);
                        }
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        self.phase = Some(phase);
                        return Poll::Pending;
                    }
                },
                PrunePhase::EvalIndex { c_idx, task } => match task.poll(cx) {
                    Poll::Ready(Ok(ev)) => {
                        if let IndexEvidence::Candidates(cand) | IndexEvidence::Exact(cand) = ev {
                            for (z, is_live) in self.live.iter_mut().enumerate() {
                                if *is_live
                                    && let Some(r) = self.bounds.range(z)
                                    && cand.intersect(&RowSet::from_range(r)).is_empty()
                                {
                                    *is_live = false;
                                }
                            }
                            if self.live.iter().all(|&b| !b) {
                                return Poll::Ready(Ok(Some(Vec::new())));
                            }
                        }
                        let next_c = *c_idx + 1;
                        self.advance_conjunct(next_c, scheduler);
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        self.phase = Some(phase);
                        return Poll::Pending;
                    }
                },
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
                let task = NodeTask::new(ev, arg, scheduler, |src, (pf, bnds, session), io_cx| {
                    Box::pin(async move {
                        let mut exec_ctx = ExecutionCtx::new(session.clone());
                        EvidenceEvaluator::eval_compiled_proof(pf, src, bnds, io_cx, &mut exec_ctx)
                            .await
                    })
                });
                self.phase = Some(PrunePhase::EvalFalsify { c_idx, task });
                return;
            }
            if self.maybe_start_index(c_idx, scheduler) {
                return;
            }
            c_idx += 1;
        }
        self.phase = None;
    }

    fn maybe_start_index(&mut self, c_idx: usize, scheduler: &Arc<IoScheduler>) -> bool {
        let Some(conj) = self.request.open_conjuncts().get(c_idx) else {
            return false;
        };
        let prepared: Option<Arc<dyn PreparedIndex>> = match self.evidence.prepare_index(conj) {
            Some((EvidenceCost::InMemory, idx)) => Some(Arc::from(idx)),
            Some(_) => return false,
            None => {
                if self.evidence.index_cost(&conj.eval) != Some(EvidenceCost::InMemory) {
                    return false;
                }
                None
            }
        };
        let ev = Arc::clone(&self.evidence);
        let arg = (prepared, conj.eval.clone(), 0..self.total_rows);
        let task = NodeTask::new(ev, arg, scheduler, |src, (prep, ce, rr), io_cx| {
            if let Some(idx) = prep {
                idx.eval(rr.clone(), io_cx)
            } else {
                src.eval_index(ce, rr.clone(), io_cx)
            }
        });
        self.phase = Some(PrunePhase::EvalIndex { c_idx, task });
        true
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
            if let Some(r) = self.bounds.range(z)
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
