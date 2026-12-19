//! Apply frontier claims to the existing worker state machine.

use super::{PendingNodeTask, Recheck, ScanWorker};
use crate::plan::Plan;
use crate::scan::frontier::{
    DiscoveryGuard, DiscoveryResult, ExpansionPermit, PartitionRun, PendingSubtree, PrefixWork,
};
use crate::scan::planner::traversal::SubtreeStep;
use crate::scan::scheduling::turn::{
    SchedulingDecision, SchedulingPurpose, SchedulingStopReason, SchedulingTurn,
};
use std::sync::Arc;
use vortex_error::VortexResult;

impl ScanWorker {
    pub(super) fn admit_step(
        &self,
        decision: SchedulingDecision,
        turn: &SchedulingTurn,
        purpose: SchedulingPurpose,
        step: SubtreeStep,
        ordinal_count: Option<usize>,
        peers: usize,
    ) -> Result<(), SchedulingStopReason> {
        decision.admits(step)?;
        if purpose == SchedulingPurpose::Overlap
            && let Some(ordinal_count) = ordinal_count
            && !self.registration.frontier.has_discovery()
            && turn.local_share_used(
                ordinal_count,
                peers,
                self.scheduling.rtt_ns > 0
                    && self.scheduling.rtt_ns
                        < self
                            .registration
                            .options
                            .late_mat_gate
                            .min_rtt_ns_for_fusion,
            )
        {
            return Err(SchedulingStopReason::FairShare);
        }
        Ok(())
    }

    pub(super) fn admit_prefix(
        &mut self,
        decision: SchedulingDecision,
        turn: &SchedulingTurn,
        mut purpose: SchedulingPurpose,
        stop: &mut SchedulingStopReason,
    ) -> VortexResult<bool> {
        let Some(buffer) = self.registration.output.order_buffer() else {
            return Ok(false);
        };
        // The frontier invokes the decision check under its own lock.
        // Snapshot advisory membership before entering that transaction.
        let peers = self.registration.peers();
        let Some((work, expansion_permit, discovery_guard)) = self
            .registration
            .frontier
            .take_prefix(|start, step, ordinal_count| {
                let expected = buffer.admit_child(start)?;
                if start == expected {
                    purpose = SchedulingPurpose::Demand;
                } else {
                    if let Err(reason) =
                        self.admit_step(decision, turn, purpose, step, ordinal_count, peers)
                    {
                        *stop = reason;
                        return None;
                    }
                    if step == SubtreeStep::Expand
                        && let Err(reason) = decision.expansion
                    {
                        *stop = reason;
                        return None;
                    }
                }
                Some(expected)
            })
        else {
            return Ok(false);
        };
        match work {
            PrefixWork::Run(run, ordinal) => self.start_claimed_child(
                &run,
                Some(ordinal),
                purpose,
                expansion_permit,
                discovery_guard,
            ),
            PrefixWork::Ready(item) => {
                self.advance_subtree(item.subtree, discovery_guard, purpose.lookahead())?;
                Ok(true)
            }
        }
    }

    pub(super) fn claim_from_run(
        &mut self,
        run: &Arc<PartitionRun>,
        admitted: usize,
        purpose: SchedulingPurpose,
    ) -> VortexResult<bool> {
        let Some((expansion_permit, discovery_guard)) =
            self.registration.frontier.begin_child(run, admitted)
        else {
            return Ok(false);
        };
        self.start_claimed_child(
            run,
            run.cursor.claim_at(admitted),
            purpose,
            expansion_permit,
            discovery_guard,
        )
    }

    pub(super) fn discover_child(
        &mut self,
        purpose: SchedulingPurpose,
        expansion: Result<(), SchedulingStopReason>,
        stop: &mut SchedulingStopReason,
    ) -> VortexResult<bool> {
        if purpose == SchedulingPurpose::Metadata {
            debug_assert!(expansion.is_ok());
            let Some(claim) = self.registration.frontier.discover_metadata() else {
                *stop = SchedulingStopReason::AwaitFeedback;
                return Ok(false);
            };
            self.advance_window(&claim.run);
            let subtree_context = claim
                .run
                .child_context(claim.physical_index, claim.row_placement);
            debug_assert!(subtree_context.resources.expansion_permit.is_none());
            let mut subtree = PendingSubtree::whole(
                Arc::new(Plan::Lazy(Arc::clone(&claim.node))),
                claim.run.satisfaction_by_slot.clone(),
                subtree_context,
            );
            // Preserve deletes, partial child masks and scoped proofs across
            // both successful publication and a declined speculative open.
            // Check emptiness before issuing a metadata open so a zero-row
            // hole in a dense selection never opens a pruned file.
            subtree.selection = claim.run.child(claim.ordinal)?.selection(
                &mut subtree.subtree_context,
                &mut subtree.satisfaction_by_slot,
            )?;
            if subtree
                .selection
                .as_ref()
                .is_some_and(|selection| selection.live_rows.is_empty())
            {
                self.registration
                    .output
                    .retire_if_placed(claim.row_placement.delivery_row_range());
                return Ok(true);
            }
            let (step, task) = self.load_metadata(claim.node, true);
            subtree.pending_expansion_permit = claim.expansion_permit;
            self.poll_pending_node_slot(
                PendingNodeTask::Lazy {
                    task,
                    subtree,
                    discovery_guard: claim.discovery_guard,
                    step,
                },
                0,
            )?;
            return Ok(true);
        }
        match self.registration.frontier.discover(expansion.is_ok()) {
            DiscoveryResult::Empty => Ok(false),
            DiscoveryResult::Blocked => {
                *stop = expansion
                    .err()
                    .unwrap_or(SchedulingStopReason::ExpansionCapacity);
                Ok(false)
            }
            DiscoveryResult::Child(run, ordinal, expansion_permit, discovery_guard) => self
                .start_claimed_child(
                    &run,
                    Some(ordinal),
                    purpose,
                    expansion_permit,
                    discovery_guard,
                ),
        }
    }

    fn advance_window(&mut self, run: &PartitionRun) {
        if let Some(next) = run.successor(self.subtree_ranking.as_ref()) {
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
        purpose: SchedulingPurpose,
        expansion_permit: Option<Arc<ExpansionPermit>>,
        discovery_guard: DiscoveryGuard,
    ) -> VortexResult<bool> {
        let Some(ordinal) = claimed else {
            return Ok(false);
        };
        if let Some(missing) = self.missing_proofs(&run.subtree_context) {
            self.schedule_recheck(
                missing,
                Recheck::Claim {
                    run: Arc::clone(run),
                    ordinal,
                    purpose,
                    expansion_permit,
                    discovery_guard,
                },
            )?;
            return Ok(true);
        }
        self.resume_claim(run, ordinal, purpose, expansion_permit, discovery_guard)
    }

    pub(super) fn resume_claim(
        &mut self,
        run: &Arc<PartitionRun>,
        ordinal: usize,
        purpose: SchedulingPurpose,
        expansion_permit: Option<Arc<ExpansionPermit>>,
        discovery_guard: DiscoveryGuard,
    ) -> VortexResult<bool> {
        self.advance_window(run);
        let child = run.child(ordinal)?;
        // A provisional reservation belongs to the claim until the physical
        // boundary is known. The run can only supply an inherited expansion permit.
        let mut subtree_context = run.child_context(child.physical_index, child.row_placement);
        if self.registration.output.order_buffer().is_some() {
            let mut next = child.row_placement.require_delivery_row_range()?.end;
            if let Some(gap) = run.gap_after(ordinal) {
                debug_assert_eq!(gap.start, next);
                next = gap.end;
                self.registration.output.mark_pruned(gap);
            }
            self.registration.advance_prefix(run, next);
        }
        // Exact empty seams retire the ordinal. An estimate of zero
        // remains discoverable, including below a known nonempty seam.
        if child.row_placement.exact_physical_rows() == Some(0) {
            return Ok(true);
        }
        let mut satisfaction_by_slot = run.satisfaction_by_slot.clone();
        let mut selection = child.selection(&mut subtree_context, &mut satisfaction_by_slot)?;
        if !self.recheck_subtree(&mut subtree_context, &mut selection)? {
            self.registration
                .output
                .retire_if_placed(child.row_placement.delivery_row_range());
            return Ok(true);
        }
        self.revalidate_satisfaction(&mut satisfaction_by_slot);
        let demand = run.sequence_dtype().map(|dtype| {
            self.planner
                .subtree_request(
                    dtype,
                    &satisfaction_by_slot,
                    selection.is_some() || !subtree_context.zone_rechecks.is_empty(),
                    &subtree_context.residual_aggregate_rows,
                )
                .into_demand()
        });
        let (plan, domain) = child.partition_plan(demand.as_deref())?;
        self.resolve_row_placement(&mut subtree_context, selection.is_some(), &plan, domain)?;
        let pending_expansion_permit = expansion_permit.filter(|_| plan.needs_expansion_permit());
        debug_assert!(
            pending_expansion_permit.is_none()
                || subtree_context.resources.expansion_permit.is_none()
        );
        let subtree = PendingSubtree {
            pending_expansion_permit,
            plan,
            subtree_context,
            satisfaction_by_slot,
            selection,
            cache: None,
        };
        // A scheduling hint can miss a descriptor uncovered by a wrapper.
        // Publish it once and let the frontier arbitrate actual capacity.
        if subtree.needs_expansion_permit()
            && self.registration.frontier.max_expansion_permits_per_scan() != usize::MAX
        {
            self.registration.publish(subtree, None);
        } else {
            self.advance_subtree(subtree, discovery_guard, purpose.lookahead())?;
        }
        Ok(true)
    }
}
