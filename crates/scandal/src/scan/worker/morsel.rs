//! Create payload execution state only after discovery and ranking finish.

use super::*;
use crate::kernel::ObjectLatencyProfile;
use crate::kernel::morsel::{AdaptiveWindow, ChunkSplits};
use crate::plan::{Emit, PartitionSequence};
use crate::scan::Morsel;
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
        discovery_guard: DiscoveryGuard,
    ) -> VortexResult<()> {
        if let Some(missing) = self.missing_proofs(&subtree.subtree_context) {
            return self
                .schedule_recheck(missing, Recheck::Morsel(subtree, cache, discovery_guard));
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
        if let Some(run) = self.adaptive_owner_run(&morsel, cache.is_some())? {
            self.adopt_partition_run(Arc::new(run.with_satisfaction(satisfaction_by_slot)));
            return Ok(());
        }
        let mut execution = MorselExecution::new(morsel, satisfaction_by_slot);
        if ChunkSplits::projection_parallelism(
            execution.incoming_rows,
            self.registration.options.expected_workers,
        ) > 1
            && execution.morsel.subtree_context.owner_span_start.is_none()
            && matches!(
                execution.morsel.plan.as_ref(),
                Plan::Struct { .. } | Plan::AsyncLeaf(_)
            )
            && matches!(self.planner.request.program().emit(), Emit::Project(_))
            && self.registration.output.order_buffer().is_none()
            && !self.registration.output.has_row_limit()
            && self.subtree_ranking.is_none()
            && !self.planner.has_any_dynamic_conjunct()
            && cache.is_none()
        {
            execution.projection_guard = Some(discovery_guard);
        }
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
        let program = self.planner.request.program();
        let history = &self.registration.bindings.ewma;
        if !self.registration.output.has_row_limit() {
            for (idx, term) in program.conjuncts.iter().enumerate() {
                if !term.is_advisory()
                    || self
                        .planner
                        .residuals(&execution.satisfaction_by_slot)
                        .covers(idx)
                {
                    continue;
                }
                let generation = self
                    .planner
                    .updates
                    .get(idx)
                    .and_then(Option::as_ref)
                    .map(|u| u.version());
                if history.should_skip(idx, generation.unwrap_or(0))
                    && let Some(slot) = execution.satisfaction_by_slot.get_mut(idx)
                {
                    *slot = ConjunctSatisfaction::Omitted(generation);
                }
            }
        }

        if FieldDemand::filter_first(
            &execution.morsel.plan,
            self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot),
        ) {
            let order = history.order_for(&program.masks.filter_cols);
            return self.start_filter_then_project(execution, order.into_vec());
        }

        self.start_project_phase(execution, &ReadBuffers::empty())
    }

    /// Subdivide an oversized single-unit owner (such as a multi-million-row
    /// single RowGroup or an unsplit opaque leaf) into worker-balanced windows
    /// while preserving format-native boundaries for normal-sized morsels.
    fn adaptive_owner_run(
        &self,
        morsel: &Morsel,
        has_result_cache: bool,
    ) -> VortexResult<Option<PartitionRun>> {
        let workers = self.registration.options.expected_workers;
        if workers <= 1
            || morsel.subtree_context.owner_span_start.is_some()
            || !matches!(morsel.plan.as_ref(), Plan::Struct { .. })
            || !matches!(self.planner.request.program().emit(), Emit::Project(_))
            || self.registration.output.order_buffer().is_some()
            || self.registration.output.has_row_limit()
            || self.subtree_ranking.is_some()
            || self.planner.has_any_dynamic_conjunct()
            || has_result_cache
        {
            return Ok(None);
        }
        let Some(rows) = morsel
            .subtree_context
            .row_placement
            .exact_physical_rows()
            .filter(|&r| r > 0)
        else {
            return Ok(None);
        };
        let rtt_ns = if self.scheduling.rtt_ns > 0 {
            self.scheduling.rtt_ns
        } else {
            self.registration.scheduler.object_rtt_ns_hint()
        };
        let high_latency = rtt_ns >= ObjectLatencyProfile::HIGH_LATENCY_RTT_NS;
        let max_rows = AdaptiveWindow::max_morsel_rows(high_latency);
        if rows <= max_rows || morsel.live_rows.len() <= max_rows {
            return Ok(None);
        }
        let preferred_cuts: Vec<u64> = match morsel.plan.as_ref() {
            Plan::Struct { fields, .. } => {
                let masks = crate::scan::compute::masks_for_plan(
                    &morsel.plan,
                    &self.planner.request.program().masks.total_cols,
                );
                // Opaque AsyncLeaf fields use post-filter `PartitionRun::projection_spans`
                // so async filters execute once before fanning out survivors.
                if fields
                    .field_plans(&masks)?
                    .iter()
                    .any(|(_, child)| contains_async_leaf(child.as_ref()))
                {
                    return Ok(None);
                }
                fields
                    .split_advice(&masks)
                    .map(|advice| advice.preferred_cuts.to_vec())
                    .unwrap_or_default()
            }
            _ => Vec::new(),
        };
        let Some(windows) = AdaptiveWindow::plan(rows, workers, high_latency, &preferred_cuts)
        else {
            return Ok(None);
        };
        let owner_io_scope = Arc::new(self.registration.io_scope.child().with_read_reuse());
        Ok(Some(PartitionRun::adaptive_spans(
            morsel,
            windows,
            owner_io_scope,
        )?))
    }
}

fn contains_async_leaf(plan: &Plan) -> bool {
    match plan {
        Plan::AsyncLeaf(_) => true,
        Plan::Concat(PartitionSequence::Stored(list)) => {
            list.iter().any(|child| contains_async_leaf(child.as_ref()))
        }
        Plan::Concat(PartitionSequence::OnDemand(_)) => true,
        Plan::List {
            mapping,
            elements,
            validity,
            ..
        } => {
            contains_async_leaf(mapping.offsets())
                || mapping
                    .sizes()
                    .is_some_and(|sizes| contains_async_leaf(sizes))
                || contains_async_leaf(elements)
                || validity
                    .as_ref()
                    .is_some_and(|validity| contains_async_leaf(validity))
        }
        Plan::Struct { fields, .. } => {
            fields
                .field_plans(&[FieldMask::All])
                .map_or(true, |children| {
                    children
                        .iter()
                        .any(|(_, child)| contains_async_leaf(child.as_ref()))
                })
        }
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => contains_async_leaf(data),
        Plan::Dict { codes, values, .. } => {
            contains_async_leaf(codes) || contains_async_leaf(values)
        }
        _ => false,
    }
}
