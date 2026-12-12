//! Apply frontier claims to the existing worker state machine.

use super::{LazyStep, LeaseState, PendingNode, Worker};
use crate::scan::frontier::{
    DiscoveryClaim, FrontierWork, LazyScoutPermit, Lease, PartitionRun, PrefixWork, Scout,
};
use crate::scan::frontier::{RegionContext, SatisfactionVec};
use crate::scan::scheduling::turn::{AdmissionStop, Purpose};
use std::sync::Arc;
use vortex_error::VortexResult;

impl Worker {
    pub(super) fn uses_ordered_prefix(&self) -> bool {
        self.shared.output.order_buffer().is_some()
            && (self.shared.output.segments().is_some()
                || self.shared.output.has_row_limit()
                || self.shared.frontier.lazy_scout_limit() != usize::MAX)
    }

    pub(super) fn start_ready(
        &mut self,
        work: FrontierWork,
        proofs: SatisfactionVec,
        context: RegionContext,
        ahead: bool,
    ) -> VortexResult<()> {
        match work {
            FrontierWork::Scout(scout) => self.expand_scout(scout, proofs, context, ahead),
            FrontierWork::Lease(mut lease) => {
                if lease.lease_evidence.is_empty() && !context.is_empty() {
                    lease.lease_evidence = context;
                }
                self.start_lease(LeaseState::new(lease, proofs))
            }
        }
    }

    pub(super) fn admit_prefix(&mut self, purpose: Purpose) -> VortexResult<bool> {
        let Some(buffer) = self.shared.output.order_buffer() else {
            return Ok(false);
        };
        let Some((work, permit)) = self
            .shared
            .frontier
            .take_prefix(buffer.next_expected_row(), |start| {
                buffer.can_start_run_child(start)
            })
        else {
            return Ok(false);
        };
        match work {
            PrefixWork::Run(run, index) => {
                self.start_claimed_child(&run, Some(index), purpose, permit)
            }
            PrefixWork::Ready(item) => {
                let (work, proofs, evidence) = *item;
                self.start_ready(work, proofs, evidence, purpose.lookahead())?;
                Ok(true)
            }
        }
    }

    pub(super) fn claim_from_run(
        &mut self,
        run: &Arc<PartitionRun>,
        admitted: usize,
        purpose: Purpose,
    ) -> VortexResult<bool> {
        let permit = if self.planner.ordered_reduction {
            let Some(permit) = self.shared.frontier.begin_fold_child(run, admitted) else {
                return Ok(false);
            };
            permit
        } else {
            self.shared.frontier.begin_scout();
            None
        };
        self.start_claimed_child(run, run.cursor.claim_at(admitted), purpose, permit)
    }

    pub(super) fn discover_child(
        &mut self,
        purpose: Purpose,
        allow_file: bool,
        stop: &mut AdmissionStop,
    ) -> VortexResult<bool> {
        if purpose == Purpose::Metadata {
            if !allow_file {
                *stop = AdmissionStop::FileGrant;
                return Ok(false);
            }
            let Some(claim) = self.shared.frontier.discover_metadata() else {
                *stop = AdmissionStop::AwaitFeedback;
                return Ok(false);
            };
            self.advance_window(&claim.run);
            let task = self.open_metadata(Arc::clone(&claim.node), true);
            self.poll_pending_node_slot(
                PendingNode::ScoutLazy {
                    task,
                    row_range: claim.rows,
                    satisfaction: claim.run.satisfaction.clone(),
                    retained_evidence: claim.run.child_context(claim.index, claim.grant),
                    step: LazyStep::Prefetch(claim.node),
                },
                0,
            )?;
            return Ok(true);
        }
        match self.shared.frontier.discover(allow_file) {
            DiscoveryClaim::Empty => Ok(false),
            DiscoveryClaim::Blocked => {
                *stop = AdmissionStop::FileGrant;
                Ok(false)
            }
            DiscoveryClaim::Child(run, index, permit) => {
                self.start_claimed_child(&run, Some(index), purpose, permit)
            }
        }
    }

    fn advance_window(&mut self, run: &PartitionRun) {
        if let Some(next) = run.successor(self.priority_order.as_ref()) {
            while self
                .local_runs
                .last()
                .is_some_and(|r| r.cursor.remaining() == 0)
            {
                self.local_runs.pop();
            }
            self.adopt_partition_run(Arc::new(next));
        }
    }

    fn start_claimed_child(
        &mut self,
        run: &PartitionRun,
        claimed: Option<usize>,
        purpose: Purpose,
        permit: Option<LazyScoutPermit>,
    ) -> VortexResult<bool> {
        let mut run_sat = run.satisfaction.clone();

        if let Some(i) = claimed {
            self.advance_window(run);
            let provisional = permit.is_some() && run.sequence_dtype().is_some();
            let mut run_ev = run.child_context(i, permit);
            let mut restricted = !run_ev.evidence.is_empty();
            let mut selected = None;
            if self.shared.output.order_buffer().is_some()
                && let Some(gap) = run.gap_after(i)
            {
                self.shared.output.mark_pruned(gap);
            }
            let mut selection = run
                .child_selection(i)
                .inspect_err(|_| self.shared.frontier.finish_scout())?;
            // Stored children already exist. For an on-demand child, only pay
            // for a positional lookup when an ancestor proof can have changed.
            if restricted && run.sequence_dtype().is_some() {
                let generations = self.current_dyn_gens();
                if run_ev
                    .evidence
                    .iter()
                    .any(|e| e.evaluated_dyn_gens != generations)
                    && let Some(global) = run
                        .evidence_range(i)
                        .inspect_err(|_| self.shared.frontier.finish_scout())?
                {
                    let pruned = match &mut selection {
                        Some((_, rows, _)) => self
                            .prune_live_rows_with_retained_evidence(&global, rows, &mut run_ev)
                            .map(|live| !live),
                        None => self.is_scout_pruned_by_retained_evidence(&global, &run_ev),
                    }
                    .inspect_err(|_| self.shared.frontier.finish_scout())?;
                    if pruned {
                        self.shared.output.mark_pruned(global);
                        self.shared.frontier.finish_scout();
                        return Ok(true);
                    }
                }
            }
            if let Some((range, rows, opaque)) = selection {
                if rows.is_empty() {
                    if let Some(global) = run.row_range(i) {
                        self.shared.output.mark_pruned(global);
                    }
                    self.shared.frontier.finish_scout();
                    return Ok(true);
                }
                restricted = true;
                let origin = if run.retains_owner_coordinates() {
                    run_ev.visit_offset = range.start;
                    0
                } else {
                    run_ev
                        .aggregates
                        .descend(crate::plan::RowSpan::new(range.clone()));
                    range.start
                };
                for proof in &mut run_sat {
                    *proof = proof.slice_to_window(origin, range.end, &rows);
                }
                selected = Some((rows, opaque));
            }
            self.revalidate_satisfaction(&mut run_sat);
            let runtime_query = run.sequence_dtype().map(|dtype| {
                self.planner
                    .lazy_scan_query(dtype, &run_sat, restricted, &run_ev.aggregates)
                    .into_view()
            });
            let materialized = match run.materialize_child(i, runtime_query.as_deref()) {
                Ok(m) => m,
                Err(e) => {
                    self.shared.frontier.finish_scout();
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
                    return self
                        .lease_from_scout(LeaseState::new(lease, run_sat))
                        .map(|()| true);
                }
                let scout = Scout { row_range, plan };
                self.expand_scout(scout, run_sat, run_ev, purpose.lookahead())?;
                return Ok(true);
            }
        }
        self.shared.frontier.finish_scout();
        Ok(false)
    }
}
