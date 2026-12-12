//! Apply frontier claims to the existing worker state machine.

use super::{LazyStep, PendingNode, Worker};
use crate::plan::Plan;
use crate::scan::frontier::{
    DiscoveryClaim, DiscoveryHold, LazyScoutPermit, PartitionRun, PrefixWork, Visit,
};
use crate::scan::scheduling::turn::{AdmissionStop, Purpose};
use std::sync::Arc;
use vortex_error::VortexResult;

impl Worker {
    pub(super) fn admit_prefix(&mut self, purpose: Purpose) -> VortexResult<bool> {
        let Some(buffer) = self.shared.output.order_buffer() else {
            return Ok(false);
        };
        let Some((work, permit, hold)) = self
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
                self.start_claimed_child(&run, Some(index), purpose, permit, hold)
            }
            PrefixWork::Ready(item, _) => {
                self.advance_visit(*item, hold, purpose.lookahead())?;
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
        let Some((permit, hold)) = self.shared.frontier.begin_child(run, admitted) else {
            return Ok(false);
        };
        self.start_claimed_child(run, run.cursor.claim_at(admitted), purpose, permit, hold)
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
            let mut context = claim.run.child_context(claim.physical, claim.grant);
            context.placement = claim.placement;
            let visit = Visit::whole(
                Arc::new(Plan::Lazy(claim.node)),
                claim.run.satisfaction.clone(),
                context,
            );
            self.poll_pending_node_slot(
                PendingNode::Lazy {
                    task,
                    visit,
                    hold: claim.hold,
                    step: LazyStep::Prefetch,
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
            DiscoveryClaim::Child(run, index, permit, hold) => {
                self.start_claimed_child(&run, Some(index), purpose, permit, hold)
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
        run: &Arc<PartitionRun>,
        claimed: Option<usize>,
        purpose: Purpose,
        permit: Option<LazyScoutPermit>,
        hold: DiscoveryHold,
    ) -> VortexResult<bool> {
        let Some(i) = claimed else {
            return Ok(false);
        };
        self.advance_window(run);
        let child = run.child(i)?;
        let provisional = permit.is_some() && run.sequence_dtype().is_some();
        let mut context = run.child_context(child.physical, permit);
        context.placement = child.placement;
        let mut satisfaction = run.satisfaction.clone();
        let mut selection = child.selection(&mut context, &mut satisfaction)?;
        if self.shared.output.order_buffer().is_some() {
            let mut next = child.placement.delivery().end;
            if let Some(gap) = run.gap_after(i) {
                debug_assert_eq!(gap.start, next);
                next = gap.end;
                self.shared.output.mark_pruned(gap);
            }
            self.shared.frontier.advance_prefix(run, next);
        }
        if !self.recheck_region(&mut context, &mut selection)? {
            self.shared.output.mark_pruned(child.placement.delivery());
            return Ok(true);
        }
        self.revalidate_satisfaction(&mut satisfaction);
        let query = run.sequence_dtype().map(|dtype| {
            self.planner
                .lazy_scan_query(
                    dtype,
                    &satisfaction,
                    selection.is_some() || !context.evidence.is_empty(),
                    &context.aggregates,
                )
                .into_view()
        });
        let plan = child.materialize(query.as_deref())?;
        self.bind_placement(&mut context, selection.is_some(), &plan)?;
        if provisional && !plan.is_unopened_file() {
            context.grant = None;
        }
        self.advance_visit(
            Visit {
                plan,
                context,
                satisfaction,
                selection,
                cache: None,
            },
            hold,
            purpose.lookahead(),
        )?;
        Ok(true)
    }
}
