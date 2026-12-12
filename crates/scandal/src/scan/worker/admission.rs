//! Apply frontier claims to the existing worker state machine.

use super::{LeaseState, Worker};
use crate::plan::{ConjunctSatisfaction, RowSet};
use crate::scan::frontier::{
    ConcatRun, FrontierWork, LazyRunClaim, LazyScoutPermit, Lease, PrefixWork, Scout,
};
use std::sync::Arc;
use vortex_error::VortexResult;

impl Worker {
    pub(super) fn admit_prefix(&mut self, lookahead: bool) -> VortexResult<bool> {
        let Some(buffer) = self.output.order_buffer() else {
            return Ok(false);
        };
        let Some(work) = self
            .frontier
            .take_prefix(|start| buffer.can_start_run_child(start))
        else {
            return Ok(false);
        };
        match work {
            PrefixWork::Run(run, index) => {
                self.start_claimed_child(&run, Some(index), lookahead, None)
            }
            PrefixWork::Ready(item) => {
                let (work, proofs, evidence) = *item;
                match work {
                    FrontierWork::Scout(scout) => {
                        self.expand_scout(scout, proofs, evidence, lookahead, None)?
                    }
                    FrontierWork::Lease(mut lease) => {
                        if lease.lease_evidence.is_empty() {
                            lease.lease_evidence = evidence;
                        }
                        self.start_lease(LeaseState::new(lease, proofs), lookahead)?;
                    }
                }
                Ok(true)
            }
        }
    }

    pub(super) fn claim_from_run(
        &mut self,
        run: &Arc<ConcatRun>,
        is_lookahead: bool,
    ) -> VortexResult<bool> {
        let (claimed, permit) = if run.is_lazy_parent && self.output.order_buffer().is_none() {
            match self.frontier.claim_lazy_run(run) {
                LazyRunClaim::Blocked => {
                    self.lazy_scout_blocked = true;
                    return Ok(false);
                }
                LazyRunClaim::Exhausted => return Ok(false),
                LazyRunClaim::Claimed(idx, permit) => (Some(idx), permit),
            }
        } else {
            self.frontier.begin_scout();
            (run.cursor.claim_next(), None)
        };
        self.start_claimed_child(run, claimed, is_lookahead, permit)
    }

    fn start_claimed_child(
        &mut self,
        run: &ConcatRun,
        claimed: Option<u32>,
        is_lookahead: bool,
        permit: Option<LazyScoutPermit>,
    ) -> VortexResult<bool> {
        let mut run_sat = run.satisfaction.clone();
        let run_ev = run.retained_evidence.clone();
        if let Some(idx) = claimed {
            let i = usize::try_from(idx).unwrap_or(usize::MAX);
            let mut restricted = false;
            let mut selected = None;
            if let Some((range, selection)) = run.child_selection(i, self.output.is_reverse_rows())
            {
                let rows = selection
                    .live_rows
                    .intersect(&RowSet::from_range(range.clone()))
                    .shifted_back(range.start);
                if rows.is_empty() {
                    if let Some(global) = run.row_range(i) {
                        self.output.mark_pruned(global);
                    }
                    self.frontier.finish_scout();
                    return Ok(true);
                }
                restricted = rows.len() < range.end - range.start;
                for proof in &mut run_sat {
                    *proof = proof.slice_to_window(range.start, range.end, &rows);
                }
                selected = Some((rows, selection.has_opaque_deletes));
            }
            self.revalidate_satisfaction(&mut run_sat);
            // Reuse the compiled query only when no ancestor narrows this child.
            let runtime_query = if let Some(seq_dtype) = run.sequence_dtype()
                && (restricted
                    || !run_sat.iter().all(ConjunctSatisfaction::is_none)
                    || self.has_any_dynamic_conjunct())
            {
                Some(self.lazy_scan_query(seq_dtype, &run_sat, restricted))
            } else {
                None
            };
            let materialized = match run.materialize_child(i, runtime_query.as_deref()) {
                Ok(m) => m,
                Err(e) => {
                    self.frontier.finish_scout();
                    return Err(e);
                }
            };
            if let Some((row_range, plan)) = materialized {
                if let Some((rows, opaque)) = selected {
                    let lease = Lease::with_evidence(row_range, rows, plan, run_ev)
                        .with_opaque_deletes(opaque);
                    let result = self.start_lease(LeaseState::new(lease, run_sat), is_lookahead);
                    self.frontier.finish_scout();
                    return result.map(|()| true);
                }
                let scout = Scout { row_range, plan };
                self.expand_scout(scout, run_sat, run_ev, is_lookahead, permit)?;
                return Ok(true);
            }
        }
        self.frontier.finish_scout();
        Ok(false)
    }
}
