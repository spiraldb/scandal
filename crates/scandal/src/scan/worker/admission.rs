//! Apply frontier claims to the existing worker state machine.

use super::{LazyStep, PendingNode, Worker};
use crate::plan::Plan;
use crate::scan::frontier::{
    DiscoveryClaim, DiscoveryHold, LazyScoutPermit, PartitionRun, PrefixWork, Visit,
};
use crate::scan::planner::regions::RegionStep;
use crate::scan::scheduling::turn::{Admission, AdmissionStop, Purpose, Turn};
use std::sync::Arc;
use vortex_error::VortexResult;

impl Worker {
    pub(super) fn admit_step(
        &self,
        admission: Admission,
        turn: &Turn,
        purpose: Purpose,
        step: RegionStep,
        visits: Option<usize>,
        peers: usize,
    ) -> Result<(), AdmissionStop> {
        admission.admits(step)?;
        if purpose == Purpose::Overlap
            && let Some(visits) = visits
            && !self.shared.frontier.has_discovery()
            && turn.local_share_used(
                visits,
                peers,
                self.scheduling.rtt_ns > 0
                    && self.scheduling.rtt_ns < self.late_mat_gate.min_rtt_ns_for_fusion,
            )
        {
            return Err(AdmissionStop::FairShare);
        }
        Ok(())
    }

    pub(super) fn admit_prefix(
        &mut self,
        admission: Admission,
        turn: &Turn,
        mut purpose: Purpose,
        stop: &mut AdmissionStop,
    ) -> VortexResult<bool> {
        let Some(buffer) = self.shared.output.order_buffer() else {
            return Ok(false);
        };
        // The frontier invokes the admission check under its own lock.
        // Snapshot advisory membership before entering that transaction.
        let peers = self.shared.peers();
        let Some((work, permit, hold)) = self.shared.frontier.take_prefix(|start, step, visits| {
            let expected = buffer.admit_child(start)?;
            if start == expected {
                purpose = Purpose::Demand;
            } else {
                if let Err(reason) = self.admit_step(admission, turn, purpose, step, visits, peers)
                {
                    *stop = reason;
                    return None;
                }
                if step == RegionStep::Expand && !admission.allow_file {
                    *stop = AdmissionStop::FileGrant;
                    return None;
                }
            }
            Some(expected)
        }) else {
            return Ok(false);
        };
        match work {
            PrefixWork::Run(run, index) => {
                self.start_claimed_child(&run, Some(index), purpose, permit, hold)
            }
            PrefixWork::Ready(item) => {
                self.advance_visit(item.work, hold, purpose.lookahead())?;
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
            let context = claim.run.child_context(claim.physical, claim.placement);
            debug_assert!(context.resources.file.is_none());
            let mut visit = Visit::whole(
                Arc::new(Plan::Lazy(claim.node)),
                claim.run.satisfaction.clone(),
                context,
            );
            visit.opening = claim.grant;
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
        // A provisional reservation belongs to the claim until the physical
        // boundary is known. The run can only supply an inherited grant.
        let mut context = run.child_context(child.physical, child.placement);
        if self.shared.output.order_buffer().is_some() {
            let mut next = child.placement.delivery().end;
            if let Some(gap) = run.gap_after(i) {
                debug_assert_eq!(gap.start, next);
                next = gap.end;
                self.shared.output.mark_pruned(gap);
            }
            self.shared.frontier.advance_prefix(run, next);
        }
        // Exact empty seams retire the ordinal. An estimate of zero
        // remains discoverable, including below a known nonempty seam.
        if child.placement.count() == Some(0) {
            return Ok(true);
        }
        let mut satisfaction = run.satisfaction.clone();
        let mut selection = child.selection(&mut context, &mut satisfaction)?;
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
        let opening = permit.filter(|_| plan.requires_file_grant());
        debug_assert!(opening.is_none() || context.resources.file.is_none());
        self.advance_visit(
            Visit {
                opening,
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
