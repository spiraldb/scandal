//! Select a projection strategy and collect the reads needed to decode it.

use super::*;
use crate::scan::planner::fields::{FieldDemand, Projection};

impl Worker {
    // A later generation may require residual filtering on decoded parents.
    // Array-level UNNEST cannot resume a partly emitted physical list, so use
    // the array path from the outset for these dynamic parent predicates.
    fn needs_nested_parent_decode(&self, plan: &Plan) -> bool {
        self.planner.has_any_dynamic_conjunct()
            && self
                .planner
                .request
                .blueprint
                .conjuncts
                .iter()
                .zip(self.planner.updates.iter())
                .any(|(conj, updates)| {
                    updates.is_some()
                        && Self::contains_nested_plan_masked(
                            plan,
                            &masks_for_plan(plan, &conj.filter_cols),
                        )
                })
    }

    pub(super) fn start_project_phase(
        &mut self,
        mut state: LeaseState,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let FieldDemand {
            columns: mut needed_cols,
            projection,
        } = FieldDemand::choose(
            &self.planner.request.blueprint,
            self.planner.residuals(&state.satisfaction),
        );
        match projection {
            Projection::RowsOnly => {
                self.queue_decode(state, bufs.clone(), LeaseNestedContinuation::DecodeLease);
                return Ok(());
            }
            Projection::FoldAggregates => {
                if self.try_fold_struct_indexed_aggregates(&mut state)? {
                    let _ = state.span_guard.take();
                    return Ok(());
                }
                if let Some(inputs) = &state.aggregate_inputs {
                    needed_cols = inputs.columns.clone();
                }
            }
            Projection::FoldGroups => {
                if self.try_fold_struct_indexed_group_by(&mut state)? {
                    return Ok(());
                }
                if let Some((values_plan, key_dtype)) = FieldDemand::distinct_values(
                    &self.planner.request.blueprint,
                    &state.lease.plan,
                    state.lease.live_rows.len(),
                )? {
                    return self.start_distinct_dict_values_phase(
                        state,
                        values_plan,
                        key_dtype,
                        bufs,
                        is_lookahead,
                    );
                }
            }
            Projection::Unnest => {
                if !self.needs_nested_parent_decode(&state.lease.plan)
                    && let Some(spec) = self.planner.request.blueprint.unnest_spec()
                    && let Some(target) = super::unnest::try_resolve_unnest_list_target(
                        &state.lease.plan,
                        &spec.list_path,
                    )?
                {
                    return self.start_unnest_offsets_phase(state, target, bufs, is_lookahead);
                }
            }
            Projection::Decode => {}
        }

        self.project_columns(state, needed_cols, bufs, true, is_lookahead)
    }

    pub(super) fn finish_project_io(
        &mut self,
        state: LeaseState,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let needed_cols = match &state.aggregate_inputs {
            Some(inputs) => inputs.columns.clone(),
            None => {
                FieldDemand::choose(
                    &self.planner.request.blueprint,
                    self.planner.residuals(&state.satisfaction),
                )
                .columns
            }
        };
        self.project_columns(state, needed_cols, bufs, check_missing_reads, is_lookahead)
    }

    fn project_columns(
        &mut self,
        state: LeaseState,
        needed_cols: ColMask,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(&state.lease.plan, &needed_cols);
        if state.has_ready_unresolved_lists(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            &masks,
            true,
            bufs,
        )? {
            let est_bytes = bufs.total_bytes();
            let work = ComputeWork::new(
                true,
                self.lease_runtime(),
                state,
                bufs.clone(),
                ComputeKind::ResolveProjectLists { masks },
            );
            self.push_ready_compute(work, est_bytes);
            return Ok(());
        }

        if check_missing_reads {
            let mut reqs = Vec::new();
            state.collect_reads_masked(
                &self.planner.request.blueprint,
                &state.lease.plan,
                &state.lease.live_rows,
                &needed_cols,
                &mut reqs,
            )?;
            let mut missing: Vec<_> = reqs
                .iter()
                .filter(|r| !bufs.satisfies_request(r))
                .cloned()
                .collect();
            if !missing.is_empty() {
                self.maybe_append_speculative_list_reads(&state, &needed_cols, bufs, &mut missing)?;
                return self.submit_io(
                    state,
                    LeasePhase::Project,
                    missing,
                    bufs.clone(),
                    is_lookahead,
                );
            }
            if !reqs.is_empty() {
                let mut next_bufs = bufs.clone();
                for r in &reqs {
                    let _ = next_bufs.ensure_subrange_entry(r);
                }
                return self.finish_project_io(state, &next_bufs, false, is_lookahead);
            }
        }

        let mut uncached_nested = Vec::new();
        state.collect_uncached_nested_nodes(
            &self.planner.request.blueprint,
            &state.lease.plan,
            &state.lease.live_rows,
            &masks,
            true,
            &mut uncached_nested,
        )?;
        self.decode_after_nested(
            state,
            bufs,
            uncached_nested,
            LeaseNestedContinuation::DecodeLease,
        )
    }

    fn start_distinct_dict_values_phase(
        &mut self,
        state: LeaseState,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        bufs: &ReadBuffers,
        is_lookahead: bool,
    ) -> VortexResult<()> {
        let val_rows = RowSet::from_range(0..values_plan.row_count());
        let mut reqs = Vec::new();
        state.collect_reads(
            &self.planner.request.blueprint,
            &values_plan,
            &val_rows,
            &mut reqs,
        )?;
        let missing: Vec<_> = reqs
            .into_iter()
            .filter(|r| !bufs.satisfies_request(r))
            .collect();
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
                missing,
                bufs.clone(),
                is_lookahead,
            );
        }
        self.finish_distinct_dict_values_io(state, values_plan, key_dtype, bufs)
    }

    pub(super) fn finish_distinct_dict_values_io(
        &mut self,
        state: LeaseState,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = RowSet::from_range(0..values_plan.row_count());
        let mut uncached_nested = Vec::new();
        state.collect_uncached_nested_nodes(
            &self.planner.request.blueprint,
            &values_plan,
            &val_rows,
            &[FieldMask::All],
            false,
            &mut uncached_nested,
        )?;
        self.decode_after_nested(
            state,
            bufs,
            uncached_nested,
            LeaseNestedContinuation::DistinctDictValues {
                values_plan,
                key_dtype,
            },
        )
    }
}
