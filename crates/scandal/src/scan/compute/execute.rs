use super::{
    ComputeOutcome, ComputeOutput, ComputeSnapshot, ComputeTask, MorselExecution, MorselOperation,
    MorselTask, ReadyCompute,
};
use crate::plan::ReadBuffers;
use crate::scan::planner::evaluation::ExactFilterPlan;
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;
mod bound;
mod dictionary;
mod filters;
mod unnest;

/// Inputs shared by one morsel operation. A turn produces exactly one outcome.
struct MorselComputeContext {
    snapshot: ComputeSnapshot,
    execution: MorselExecution,
    buffers: ReadBuffers,
}

impl ReadyCompute {
    /// Produce the local [`ComputeOutput`]. The issuer wraps it in
    /// a [`super::ComputeResult`] for [`crate::operator::scan::ScanWorker::complete`].
    pub(in crate::scan) fn execute(self) -> VortexResult<ComputeOutput> {
        let session = match self.task {
            ComputeTask::Merge(work) => return work.execute(),
            ComputeTask::Summary(ref work) => &work.bindings.session,
            ComputeTask::Format(_, ref session) => session,
            ComputeTask::Cache(ref work) => &work.bindings.session,
            ComputeTask::Metadata(ref work) => &work.bindings.session,
            ComputeTask::Morsel(ref work) => &work.snapshot.bindings.session,
            ComputeTask::AggregatePartial(ref work) => &work.bindings.session,
        };
        let mut ctx = ExecutionCtx::new(session.clone());
        self.execute_with(&mut ctx)
    }

    /// Executes this pure-CPU work unit reusing an existing [`ExecutionCtx`].
    pub(in crate::scan) fn execute_with(
        self,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutput> {
        let MorselTask {
            snapshot,
            execution,
            buffers,
            operation,
        } = match self.task {
            ComputeTask::Format(job, _) => {
                return Ok(ComputeOutput {
                    expansion_permit: None,
                    storage_bytes_read: 0,
                    outcome: Box::new(ComputeOutcome::Format(job.run(exec_ctx))),
                });
            }
            ComputeTask::Cache(work) => return work.execute(exec_ctx),
            ComputeTask::Metadata(work) => return work.execute(exec_ctx),
            ComputeTask::Summary(work) => return work.execute(self.delivery_row_start),
            ComputeTask::Merge(work) => return work.execute(),
            ComputeTask::Morsel(work) => *work,
            ComputeTask::AggregatePartial(work) => {
                return work.execute(self.delivery_row_start, exec_ctx);
            }
        };

        let expansion_permit = execution
            .morsel
            .subtree_context
            .resources
            .expansion_permit
            .clone();

        let mut turn = MorselComputeContext {
            snapshot,
            execution,
            buffers,
        };
        let storage_bytes_read = turn.execution.storage_bytes_read;
        let outcome = match operation {
            MorselOperation::BindFilter {
                cursor,
                eval_rows,
                can_chain,
            } => {
                let exact = ExactFilterPlan::bind(
                    &turn.snapshot,
                    &turn.execution,
                    &turn.buffers,
                    cursor.current(),
                    &turn.execution.morsel.live_rows,
                    eval_rows,
                )?;
                match exact {
                    ExactFilterPlan::Fields(binding, requests) if can_chain && !binding.lists => {
                        if requests.is_empty() {
                            turn.filter_step(cursor, binding, None, exec_ctx)?
                        } else {
                            let (carried, missing) = turn.buffers.prepare_reads(requests);
                            turn.buffers = carried;
                            if missing.is_empty() {
                                turn.filter_step(cursor, binding, None, exec_ctx)?
                            } else {
                                ComputeOutcome::BoundFilter {
                                    execution: turn.execution,
                                    cursor,
                                    buffers: turn.buffers,
                                    exact: Box::new(ExactFilterPlan::Fields(
                                        binding,
                                        missing.required().to_vec(),
                                    )),
                                }
                            }
                        }
                    }
                    other => ComputeOutcome::BoundFilter {
                        execution: turn.execution,
                        cursor,
                        buffers: turn.buffers,
                        exact: Box::new(other),
                    },
                }
            }
            MorselOperation::BindCodes {
                cursor,
                dictionary,
                cached,
                scope,
            } => {
                let mut reads = Vec::new();
                turn.execution.collect_dictionary_codes(
                    &turn.snapshot.bindings.program,
                    &dictionary.codes_plan,
                    &dictionary.ancestor_validities,
                    &scope,
                    &mut reads,
                )?;
                ComputeOutcome::BoundFilter {
                    execution: turn.execution,
                    cursor,
                    buffers: turn.buffers,
                    exact: Box::new(ExactFilterPlan::Codes {
                        dictionary,
                        cached,
                        scope,
                        reads,
                    }),
                }
            }
            MorselOperation::FilterOffers {
                admission,
                speculate_lists,
            } => {
                let offers = admission.collect(
                    &turn.execution,
                    &turn.snapshot,
                    &turn.buffers,
                    speculate_lists,
                );
                ComputeOutcome::FilterOffers {
                    execution: turn.execution,
                    buffers: turn.buffers,
                    admission,
                    offers,
                }
            }
            MorselOperation::FilterStep {
                cursor,
                binding,
                kv_store_meta,
            } => turn.filter_step(cursor, binding, kv_store_meta, exec_ctx)?,
            MorselOperation::DictValues {
                cursor,
                dictionary,
                gen_before,
            } => turn.dict_values(cursor, dictionary, gen_before, exec_ctx)?,
            MorselOperation::DictCodes {
                cursor,
                dictionary,
                cached,
                kv_store_meta,
            } => turn.dict_codes(cursor, dictionary, cached, kv_store_meta, exec_ctx)?,
            MorselOperation::ResolveFilterLists { cursor, binding } => {
                turn.resolve_filter_lists(cursor, binding, exec_ctx)?
            }
            MorselOperation::FilterParents { columns, target } => {
                turn.filter_parents(columns, target, exec_ctx)?
            }
            MorselOperation::Project {
                input,
                speculate_lists,
            } => turn.execution.project(
                &turn.snapshot,
                input,
                turn.buffers,
                speculate_lists,
                exec_ctx,
            )?,
            MorselOperation::DecodeDistinctDictValues {
                values_plan,
                key_dtype,
            } => turn.decode_distinct_dict_values(values_plan, key_dtype, exec_ctx)?,
            MorselOperation::UnnestResolveOffsets { target } => {
                turn.unnest_resolve_offsets(target, exec_ctx)?
            }
            MorselOperation::ResolveUnnestElemFilterLists {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            } => turn.resolve_unnest_elem_filter_lists(
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
                exec_ctx,
            )?,
            MorselOperation::UnnestEvalElemFilter {
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
            } => turn.unnest_eval_elem_filter(
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
                exec_ctx,
            )?,
            MorselOperation::ResolveUnnestProjectLists { target, final_plan } => {
                turn.resolve_unnest_project_lists(target, final_plan, exec_ctx)?
            }
            MorselOperation::UnnestDecode { target, final_plan } => {
                turn.unnest_decode(target, final_plan, exec_ctx)?
            }
            MorselOperation::Reduce(reduction) => {
                reduction.execute(turn.execution, &turn.snapshot, turn.buffers, exec_ctx)?
            }
            MorselOperation::Decode => {
                turn.execution
                    .decode_output(&turn.snapshot, &turn.buffers, exec_ctx)?
            }
        };
        Ok(ComputeOutput {
            expansion_permit,
            storage_bytes_read,
            outcome: Box::new(outcome),
        })
    }
}
