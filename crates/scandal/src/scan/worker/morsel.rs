//! Create payload execution state only after discovery and ranking finish.

use super::*;
use crate::scan::compute::PendingResultCacheMeta;
use crate::scan::planner::fields::FieldDemand;

impl ScanWorker {
    pub(super) fn prune_morsel(&self, execution: MorselExecution) {
        self.shared
            .output
            .mark_pruned(execution.morsel.delivery_row_range());
    }

    pub(super) fn start_morsel(
        &mut self,
        subtree: PendingSubtree,
        cache: Option<PendingResultCacheMeta>,
    ) -> VortexResult<()> {
        // Validate before converting a whole input into an addressable mask.
        // In particular, a dictionary's estimated zero cannot answer COUNT(*).
        if let Plan::Dict { codes, .. } = subtree.plan.as_ref() {
            codes.require_row_count("dictionary codes")?;
        }
        let (mut morsel, satisfaction_by_slot) = subtree.into_morsel();
        if !self.prune_live_rows_with_retained_evidence(
            &morsel.subtree_context.row_placement.physical(),
            &mut morsel.live_rows,
            &mut morsel.subtree_context,
        )? {
            self.shared.output.mark_pruned(morsel.delivery_row_range());
            return Ok(());
        }
        if let Some(order) = self.priority_order.as_ref()
            && let Some(run) = PartitionRun::ranked_spans(&mut morsel, order)?
        {
            self.adopt_partition_run(Arc::new(run.with_satisfaction(satisfaction_by_slot)));
            return Ok(());
        }
        let mut execution = MorselExecution::new(morsel, satisfaction_by_slot);
        execution.pending_result_cache = cache;
        if !execution.morsel.subtree_context.aggregates.shared() {
            // A full-query tuple would count previously folded slots twice.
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
        if !self.shared.output.has_row_limit()
            && !self.planner.request.blueprint().uses_zone_aggregates()
        {
            for (c_idx, conj) in self
                .planner
                .request
                .blueprint()
                .conjuncts
                .iter()
                .enumerate()
            {
                if conj.is_advisory_dynamic()
                    && execution
                        .satisfaction_by_slot
                        .get(c_idx)
                        .is_none_or(|s| !s.is_all())
                {
                    let cur_gen = self.conjunct_dyn_gen(c_idx);
                    if self
                        .shared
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
