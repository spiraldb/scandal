//! Apply frontier claims to the existing worker state machine.

use super::{LeaseState, Worker};
use crate::scan::frontier::{
    DiscoveryClaim, FrontierWork, LazyScoutPermit, Lease, PartitionRun, PrefixWork, Scout,
};
use std::sync::Arc;
use vortex_error::VortexResult;

impl Worker {
    pub(super) fn uses_ordered_prefix(&self) -> bool {
        self.output.order_buffer().is_some()
            && (self.output.segments().is_some()
                || self.output.has_row_limit()
                || self.frontier.lazy_scout_limit() != usize::MAX)
    }

    pub(super) fn admit_prefix(&mut self, lookahead: bool) -> VortexResult<bool> {
        let Some(buffer) = self.output.order_buffer() else {
            return Ok(false);
        };
        let Some((work, permit)) = self
            .frontier
            .take_prefix(buffer.next_expected_row(), |start| {
                buffer.can_start_run_child(start)
            })
        else {
            return Ok(false);
        };
        match work {
            PrefixWork::Run(run, index) => {
                self.start_claimed_child(&run, Some(index), lookahead, permit)
            }
            PrefixWork::Ready(item) => {
                let (work, proofs, evidence) = *item;
                match work {
                    FrontierWork::Scout(scout) => {
                        self.expand_scout(scout, proofs, evidence, lookahead)?
                    }
                    FrontierWork::Lease(mut lease) => {
                        if !evidence.is_empty() {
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
        run: &Arc<PartitionRun>,
        admitted: usize,
        is_lookahead: bool,
    ) -> VortexResult<bool> {
        self.frontier.begin_scout();
        self.start_claimed_child(run, run.cursor.claim_at(admitted), is_lookahead, None)
    }

    pub(super) fn discover_child(
        &mut self,
        lookahead: bool,
        allow_file: bool,
    ) -> VortexResult<bool> {
        match self.frontier.discover(allow_file) {
            DiscoveryClaim::Empty => Ok(false),
            DiscoveryClaim::Blocked => {
                self.lazy_scout_blocked = allow_file;
                Ok(false)
            }
            DiscoveryClaim::Child(run, index, permit) => {
                self.start_claimed_child(&run, Some(index), lookahead, permit)
            }
        }
    }

    fn start_claimed_child(
        &mut self,
        run: &PartitionRun,
        claimed: Option<usize>,
        is_lookahead: bool,
        permit: Option<LazyScoutPermit>,
    ) -> VortexResult<bool> {
        let mut run_sat = run.satisfaction.clone();

        if let Some(i) = claimed {
            let provisional = permit.is_some() && run.sequence_dtype().is_some();
            let mut run_ev = run.child_context(permit);
            let mut restricted = !run_ev.evidence.is_empty();
            let mut selected = None;
            if self.output.order_buffer().is_some()
                && let Some(gap) = run.gap_after(i)
            {
                self.output.mark_pruned(gap);
            }
            if let Some((range, rows, opaque)) = run
                .child_selection(i)
                .inspect_err(|_| self.frontier.finish_scout())?
            {
                if rows.is_empty() {
                    if let Some(global) = run.row_range(i) {
                        self.output.mark_pruned(global);
                    }
                    self.frontier.finish_scout();
                    return Ok(true);
                }
                restricted = true;
                for proof in &mut run_sat {
                    *proof = proof.slice_to_window(range.start, range.end, &rows);
                }
                selected = Some((rows, opaque));
            }
            self.revalidate_satisfaction(&mut run_sat);
            let runtime_query = run
                .sequence_dtype()
                .and_then(|dtype| self.planner.sequence_query(dtype, &run_sat, restricted));
            let materialized = match run.materialize_child(i, runtime_query.as_deref()) {
                Ok(m) => m,
                Err(e) => {
                    self.frontier.finish_scout();
                    return Err(e);
                }
            };
            if let Some((row_range, plan)) = materialized {
                // A manifest can reveal a directory. Only an actual file
                // transfers a provisional grant to its descendants.
                if provisional && !plan.is_unopened_file() {
                    run_ev.grant = None;
                }
                if let Some((rows, opaque)) = selected {
                    let lease = Lease::with_evidence(row_range, rows, plan, run_ev)
                        .with_opaque_deletes(opaque);
                    let result = self.start_lease(LeaseState::new(lease, run_sat), is_lookahead);
                    self.frontier.finish_scout();
                    return result.map(|()| true);
                }
                let scout = Scout { row_range, plan };
                self.expand_scout(scout, run_sat, run_ev, is_lookahead)?;
                return Ok(true);
            }
        }
        self.frontier.finish_scout();
        Ok(false)
    }
}
