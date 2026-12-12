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
                .blueprint()
                .conjuncts
                .iter()
                .zip(self.planner.updates.iter())
                .any(|(conj, updates)| {
                    updates.is_some()
                        && ReadGoal::Collect
                            .needs_stage(plan, &masks_for_plan(plan, &conj.filter_cols))
                })
    }

    pub(super) fn start_project_phase(
        &mut self,
        mut state: LeaseState,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let FieldDemand {
            columns: mut needed_cols,
            projection,
        } = FieldDemand::choose(
            self.planner.request.blueprint(),
            self.planner.residuals(&state.satisfaction),
        );
        if projection == Projection::FoldAggregates
            || !state.lease.lease_evidence.aggregates.shared()
        {
            let residual = projection == Projection::Decode;
            if self.plan_aggregate_inputs(&mut state, residual)? {
                let _ = state.span_guard.take();
                return Ok(());
            }
            if let Some(inputs) = &mut state.aggregate_inputs {
                if residual {
                    // Read and decode the same shared batch across I/O resumes.
                    inputs.columns = self.planner.request.blueprint().masks.with_filters(
                        &inputs.columns,
                        state.lease.plan.dtype(),
                        self.planner.residuals(&state.satisfaction).remaining(),
                    );
                }
                needed_cols = inputs.columns.clone();
            }
        }
        if projection == Projection::RowsOnly
            || (projection == Projection::FoldAggregates && needed_cols.is_empty())
        {
            self.queue_decode(state, bufs.clone(), ComputeKind::DecodeLease);
            return Ok(());
        }
        match projection {
            Projection::RowsOnly | Projection::FoldAggregates => {}
            Projection::FoldGroups => {
                if self.try_fold_struct_indexed_group_by(&mut state)? {
                    return Ok(());
                }
                if let Some((values_plan, key_dtype)) = FieldDemand::distinct_values(
                    self.planner.request.blueprint(),
                    &state.lease.plan,
                    state.lease.live_rows.len(),
                )? {
                    return self.start_distinct_dict_values_phase(
                        state,
                        values_plan,
                        key_dtype,
                        bufs,
                    );
                }
            }
            Projection::Unnest => {
                if !self.needs_nested_parent_decode(&state.lease.plan)
                    && let Some(spec) = self.planner.request.blueprint().unnest_spec()
                    && let Some(target) = super::unnest::try_resolve_unnest_list_target(
                        &state.lease.plan,
                        &spec.list_path,
                    )?
                {
                    return self.start_unnest_offsets_phase(state, target, bufs);
                }
            }
            Projection::Decode => {}
        }

        self.project_columns(state, needed_cols, bufs, true)
    }

    pub(super) fn finish_project_io(
        &mut self,
        state: LeaseState,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
    ) -> VortexResult<()> {
        let needed_cols = match &state.aggregate_inputs {
            Some(inputs) => inputs.columns.clone(),
            None => {
                FieldDemand::choose(
                    self.planner.request.blueprint(),
                    self.planner.residuals(&state.satisfaction),
                )
                .columns
            }
        };
        self.project_columns(state, needed_cols, bufs, check_missing_reads)
    }

    fn project_columns(
        &mut self,
        state: LeaseState,
        needed_cols: ColMask,
        bufs: &ReadBuffers,
        check_missing_reads: bool,
    ) -> VortexResult<()> {
        let masks = masks_for_plan(&state.lease.plan, &needed_cols);
        if state.has_ready_unresolved_lists(
            self.planner.request.blueprint(),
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
            let bp = self.planner.request.blueprint();
            if let Some(inputs) = &state.aggregate_inputs
                && !self.planner.residuals(&state.satisfaction).any_remaining()
            {
                for projection in &inputs.projections {
                    if projection.columns.is_empty() {
                        continue;
                    }
                    state.collect_reads_masked(
                        bp,
                        &state.lease.plan,
                        &projection.rows,
                        &projection.columns,
                        &mut reqs,
                    )?;
                }
            } else {
                state.collect_reads_masked(
                    bp,
                    &state.lease.plan,
                    &state.lease.live_rows,
                    &needed_cols,
                    &mut reqs,
                )?;
            }
            if !reqs.is_empty() {
                let (carried, mut missing) = bufs.prepare_reads(reqs);
                if missing.is_empty() {
                    return self.finish_project_io(state, &carried, false);
                }
                self.maybe_append_speculative_list_reads(
                    &state,
                    &needed_cols,
                    &carried,
                    &mut missing,
                );
                return self.submit_io(state, LeasePhase::Project, missing, carried);
            }
        }

        let mut uncached_nested = Vec::new();
        state.collect_uncached_nested_nodes(
            self.planner.request.blueprint(),
            &state.lease.plan,
            &state.lease.live_rows,
            &masks,
            true,
            &mut uncached_nested,
        )?;
        if !uncached_nested.is_empty() {
            return self.submit_nested(state, bufs, uncached_nested, LeasePhase::Project);
        }
        self.queue_decode(state, bufs.clone(), ComputeKind::DecodeLease);
        Ok(())
    }

    fn start_distinct_dict_values_phase(
        &mut self,
        state: LeaseState,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = values_plan.dictionary_value_rows()?;
        let mut reqs = Vec::new();
        state.collect_reads(
            self.planner.request.blueprint(),
            &values_plan,
            &val_rows,
            &mut reqs,
        )?;
        let (carried, missing) = bufs.prepare_reads(reqs);
        if !missing.is_empty() {
            return self.submit_io(
                state,
                LeasePhase::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
                missing,
                carried,
            );
        }
        self.finish_distinct_dict_values_io(state, values_plan, key_dtype, &carried)
    }

    pub(super) fn finish_distinct_dict_values_io(
        &mut self,
        state: LeaseState,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        let val_rows = values_plan.dictionary_value_rows()?;
        let mut uncached_nested = Vec::new();
        state.collect_uncached_nested_nodes(
            self.planner.request.blueprint(),
            &values_plan,
            &val_rows,
            &[FieldMask::All],
            false,
            &mut uncached_nested,
        )?;
        if !uncached_nested.is_empty() {
            return self.submit_nested(
                state,
                bufs,
                uncached_nested,
                LeasePhase::DistinctDictValues {
                    values_plan,
                    key_dtype,
                },
            );
        }
        self.queue_decode(
            state,
            bufs.clone(),
            ComputeKind::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            },
        );
        Ok(())
    }
}
