//! Apply frontier claims to the existing worker state machine.

use super::{LazyStep, PendingNodeTask, ScanWorker};
use crate::plan::Plan;
use crate::scan::frontier::{
    DiscoveryGuard, DiscoveryResult, FilePermit, PartitionRun, PendingSubtree, PrefixWork,
};
use crate::scan::planner::traversal::SubtreeStep;
use crate::scan::scheduling::turn::{Admission, AdmissionStop, Purpose, Turn};
use std::sync::Arc;
use vortex_error::VortexResult;

impl ScanWorker {
    pub(super) fn admit_step(
        &self,
        admission: Admission,
        turn: &Turn,
        purpose: Purpose,
        step: SubtreeStep,
        ordinal_count: Option<usize>,
        peers: usize,
    ) -> Result<(), AdmissionStop> {
        admission.admits(step)?;
        if purpose == Purpose::Overlap
            && let Some(ordinal_count) = ordinal_count
            && !self.registration.frontier.has_discovery()
            && turn.local_share_used(
                ordinal_count,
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
        let Some(buffer) = self.registration.output.order_buffer() else {
            return Ok(false);
        };
        // The frontier invokes the admission check under its own lock.
        // Snapshot advisory membership before entering that transaction.
        let peers = self.registration.peers();
        let Some((work, file_permit, discovery_guard)) =
            self.registration
                .frontier
                .take_prefix(|start, step, ordinal_count| {
                    let expected = buffer.admit_child(start)?;
                    if start == expected {
                        purpose = Purpose::Demand;
                    } else {
                        if let Err(reason) =
                            self.admit_step(admission, turn, purpose, step, ordinal_count, peers)
                        {
                            *stop = reason;
                            return None;
                        }
                        if step == SubtreeStep::Expand && !admission.allow_file {
                            *stop = AdmissionStop::FileGrant;
                            return None;
                        }
                    }
                    Some(expected)
                })
        else {
            return Ok(false);
        };
        match work {
            PrefixWork::Run(run, ordinal) => {
                self.start_claimed_child(&run, Some(ordinal), purpose, file_permit, discovery_guard)
            }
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
        purpose: Purpose,
    ) -> VortexResult<bool> {
        let Some((file_permit, discovery_guard)) =
            self.registration.frontier.begin_child(run, admitted)
        else {
            return Ok(false);
        };
        self.start_claimed_child(
            run,
            run.cursor.claim_at(admitted),
            purpose,
            file_permit,
            discovery_guard,
        )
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
            let Some(claim) = self.registration.frontier.discover_metadata() else {
                *stop = AdmissionStop::AwaitFeedback;
                return Ok(false);
            };
            self.advance_window(&claim.run);
            let task = self.open_metadata(Arc::clone(&claim.node), true);
            let subtree_context = claim
                .run
                .child_context(claim.physical_index, claim.row_placement);
            debug_assert!(subtree_context.resources.file_permit.is_none());
            let mut subtree = PendingSubtree::whole(
                Arc::new(Plan::Lazy(claim.node)),
                claim.run.satisfaction_by_slot.clone(),
                subtree_context,
            );
            subtree.pending_file_permit = claim.file_permit;
            self.poll_pending_node_slot(
                PendingNodeTask::Lazy {
                    task,
                    subtree,
                    discovery_guard: claim.discovery_guard,
                    step: LazyStep::Prefetch,
                },
                0,
            )?;
            return Ok(true);
        }
        match self.registration.frontier.discover(allow_file) {
            DiscoveryResult::Empty => Ok(false),
            DiscoveryResult::Blocked => {
                *stop = AdmissionStop::FileGrant;
                Ok(false)
            }
            DiscoveryResult::Child(run, ordinal, file_permit, discovery_guard) => {
                self.start_claimed_child(&run, Some(ordinal), purpose, file_permit, discovery_guard)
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
        file_permit: Option<Arc<FilePermit>>,
        discovery_guard: DiscoveryGuard,
    ) -> VortexResult<bool> {
        let Some(ordinal) = claimed else {
            return Ok(false);
        };
        self.advance_window(run);
        let child = run.child(ordinal)?;
        // A provisional reservation belongs to the claim until the physical
        // boundary is known. The run can only supply an inherited file permit.
        let mut subtree_context = run.child_context(child.physical_index, child.row_placement);
        if self.registration.output.order_buffer().is_some() {
            let mut next = child.row_placement.require_delivery_row_range()?.end;
            if let Some(gap) = run.gap_after(ordinal) {
                debug_assert_eq!(gap.start, next);
                next = gap.end;
                self.registration.output.mark_pruned(gap);
            }
            self.registration.frontier.advance_prefix(run, next);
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
        let plan = child.materialize(demand.as_deref())?;
        self.resolve_row_placement(&mut subtree_context, selection.is_some(), &plan)?;
        let pending_file_permit = file_permit.filter(|_| plan.needs_file_permit());
        debug_assert!(
            pending_file_permit.is_none() || subtree_context.resources.file_permit.is_none()
        );
        self.advance_subtree(
            PendingSubtree {
                pending_file_permit,
                plan,
                subtree_context,
                satisfaction_by_slot,
                selection,
                cache: None,
            },
            discovery_guard,
            purpose.lookahead(),
        )?;
        Ok(true)
    }
}
