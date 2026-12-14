//! Create payload execution state only after discovery and ranking finish.

use super::*;
use crate::scan::compute::ResultCacheCandidate;
use crate::scan::planner::fields::FieldDemand;

impl ScanWorker {
    pub(super) fn prune_morsel(&self, execution: MorselExecution) {
        self.registration
            .output
            .mark_pruned(execution.morsel.delivery_row_range());
    }

    pub(super) fn start_morsel(
        &mut self,
        subtree: PendingSubtree,
        cache: Option<ResultCacheCandidate>,
    ) -> VortexResult<()> {
        if let Some(missing) = self.missing_proofs(&subtree.subtree_context) {
            return self.schedule_recheck(missing, Recheck::Morsel(subtree, cache));
        }
        let (mut morsel, satisfaction_by_slot) = subtree.into_morsel()?;
        let physical_row_range = morsel.physical_row_range();
        if !self.prune_live_rows_with_retained_evidence(
            &physical_row_range,
            &mut morsel.live_rows,
            &mut morsel.subtree_context,
        )? {
            self.registration
                .output
                .mark_pruned(morsel.delivery_row_range());
            return Ok(());
        }
        if let Some(order) = self.subtree_ranking.as_ref()
            && let Some(run) = PartitionRun::ranked_spans(&mut morsel, order)?
        {
            self.adopt_partition_run(Arc::new(run.with_satisfaction(satisfaction_by_slot)));
            return Ok(());
        }
        let mut execution = MorselExecution::new(morsel, satisfaction_by_slot);
        execution.pending_result_cache = cache;
        if !execution
            .morsel
            .subtree_context
            .residual_aggregate_rows
            .uses_common_selection()
        {
            // A full-request tuple would count previously completed slots twice.
            execution.pending_result_cache = None;
        } else if execution.pending_result_cache.is_none()
            && let Some((kv, meta)) = self.morsel_lookup(&mut execution)
        {
            let active = Self::spawn_kv_lookup(
                &kv,
                meta.key,
                KvLookupContinuation::MorselResult { execution, meta },
            );
            self.poll_pending_kv_slot(active, 0)?;
            return Ok(());
        }

        self.continue_morsel_after_kv_miss(execution)
    }

    pub(super) fn continue_morsel_after_kv_miss(
        &mut self,
        mut execution: MorselExecution,
    ) -> VortexResult<()> {
        if !self.resolve_dynamic_snapshots_on_morsel(&mut execution) {
            return Ok(());
        }
        if !self.registration.output.has_row_limit()
            && !self.planner.request.program().is_aggregate()
        {
            for (c_idx, conj) in self.planner.request.program().conjuncts.iter().enumerate() {
                if conj.is_advisory_dynamic()
                    && execution
                        .satisfaction_by_slot
                        .get(c_idx)
                        .is_none_or(|s| !s.is_all())
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    if self
                        .registration
                        .bindings
                        .ewma
                        .should_skip_advisory_dynamic(c_idx, cur_gen)
                        && let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx)
                    {
                        *slot = ConjunctSatisfaction::AllAtGen(cur_gen);
                    }
                }
            }
        }

        if FieldDemand::filter_first(
            &execution.morsel.plan,
            self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot),
        ) {
            return self.start_filter_then_project(execution);
        }

        self.start_project_phase(execution, &ReadBuffers::empty())
    }
}
