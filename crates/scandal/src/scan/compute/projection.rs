//! Discover physical inputs on the compute executor. The issuer registers
//! reads and async leaves, then resumes at decode or the next list level.

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};

use super::decode::DecodeBindings;
use super::lists::resolve_lists;
use super::morsel_execution::SpeculativeListCandidate;
use super::project::decode_morsel;
use super::{
    ComputeOutcome, ComputeSnapshot, DecodeInputCollector, MorselExecution, PendingAsyncLeaf,
    PlanPath, masks_for_plan,
};
use crate::io::{IoRequest, ReadDependencies};
use crate::plan::{ColMask, FieldPath, LeafNode, ReadBuffers, RowSet};
use crate::scan::planner::fields::ProjectInput;

pub(in crate::scan) struct ProjectDependencies {
    pub resume: ProjectResume,
    pub reads: ReadDependencies,
    pub candidates: Vec<SpeculativeListCandidate>,
}

#[derive(Debug)]
pub(in crate::scan) struct ProjectResume {
    pub input: ProjectInput,
    pub async_leaves: Vec<PendingAsyncLeaf>,
    pub lists: bool,
}

#[derive(Default)]
struct Inputs {
    requests: Vec<IoRequest>,
    async_leaves: Vec<PendingAsyncLeaf>,
    lists: bool,
}

impl DecodeInputCollector for Inputs {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, _: &PlanPath) {
        leaf.collect_fetches(rows, &mut self.requests);
    }

    fn async_leaf(&mut self, node: impl FnOnce() -> PendingAsyncLeaf) {
        self.async_leaves.push(node());
    }

    fn unresolved_list(&mut self) {
        self.lists = true;
    }
}

impl Inputs {
    fn finish(
        self,
        input: ProjectInput,
        candidates: Vec<SpeculativeListCandidate>,
    ) -> ProjectDependencies {
        ProjectDependencies {
            resume: ProjectResume {
                input,
                async_leaves: self.async_leaves,
                lists: self.lists,
            },
            reads: ReadDependencies::new(self.requests),
            candidates,
        }
    }
}

impl MorselExecution {
    /// Only for a predeclared input or an async leaf descriptor. Discover
    /// row-dependent page and segment sets in `project`.
    pub(in crate::scan) fn leaf_dependencies(
        &self,
        snapshot: &ComputeSnapshot,
        input: ProjectInput,
        buffers: &mut ReadBuffers,
    ) -> VortexResult<ProjectDependencies> {
        let inputs = self.projection_inputs(snapshot, input.columns(), buffers)?;
        Ok(inputs.finish(input, Vec::new()))
    }

    /// One traversal discovers both kinds of physical dependency in the
    /// coordinates that decode will use, including split aggregate inputs.
    fn projection_inputs(
        &self,
        snapshot: &ComputeSnapshot,
        columns: &ColMask,
        buffers: &mut ReadBuffers,
    ) -> VortexResult<Inputs> {
        self.projection_inputs_for_rows(snapshot, &self.morsel.live_rows, columns, buffers)
    }

    pub(super) fn try_chain_project(
        mut self,
        snapshot: &ComputeSnapshot,
        active_rows: &RowSet,
        decode_cols: &ColMask,
        mut buffers: ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Result<ComputeOutcome, (Self, ReadBuffers)>> {
        let inputs =
            self.projection_inputs_for_rows(snapshot, active_rows, decode_cols, &mut buffers)?;
        if inputs.lists {
            return Ok(Err((self, buffers)));
        }
        self.morsel.live_rows = active_rows.clone();
        if inputs.requests.is_empty() && inputs.async_leaves.is_empty() {
            let output = decode_morsel(&mut self, snapshot, &buffers, ctx)?;
            let delivery_row_range = self.morsel.delivery_row_range();
            let result_cache = self.pending_result_cache.take();
            return Ok(Ok(ComputeOutcome::Decoded {
                delivery_row_range,
                output,
                result_cache,
            }));
        }
        let dependencies = inputs.finish(ProjectInput::Output(decode_cols.clone()), Vec::new());
        Ok(Ok(ComputeOutcome::ProjectPending {
            execution: self,
            buffers,
            dependencies,
        }))
    }

    fn projection_inputs_for_rows(
        &self,
        snapshot: &ComputeSnapshot,
        live_rows: &RowSet,
        columns: &ColMask,
        buffers: &mut ReadBuffers,
    ) -> VortexResult<Inputs> {
        let mut inputs = Inputs::default();
        let plan = &self.morsel.plan;
        let mut collect = |rows: &RowSet, columns: &ColMask| {
            self.decode_cache.collect_inputs(
                Some(&snapshot.bindings.program),
                plan,
                rows,
                &masks_for_plan(plan, columns),
                &PlanPath::root(),
                Some(&FieldPath::root()),
                &mut inputs,
            )
        };
        if let Some(aggregates) = &self.aggregate_inputs
            && !snapshot.needs_residual_filter(self)
        {
            for projection in &aggregates.projections {
                if !projection.columns.is_empty() {
                    collect(&projection.rows, &projection.columns)?;
                }
            }
        } else {
            collect(live_rows, columns)?;
        }
        inputs
            .requests
            .retain(|req| !buffers.ensure_subrange_entry(req));
        Ok(inputs)
    }

    pub(super) fn project(
        mut self,
        snapshot: &ComputeSnapshot,
        input: ProjectInput,
        mut buffers: ReadBuffers,
        speculate_lists: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let program = &snapshot.bindings.program;
        let columns = input.columns();
        loop {
            let inputs = self.projection_inputs(snapshot, columns, &mut buffers)?;
            let resident = inputs.requests.is_empty() && inputs.async_leaves.is_empty();
            // A sibling's missing bytes do not block a resident mapping.
            // Discover its actual element selection before offering reads.
            if inputs.lists {
                let plan = &self.morsel.plan;
                if resolve_lists(
                    &mut self.decode_cache,
                    DecodeBindings::scan(snapshot),
                    plan,
                    &self.morsel.live_rows,
                    &masks_for_plan(plan, columns),
                    &PlanPath::root(),
                    true,
                    &buffers,
                    ctx,
                )? {
                    // At least one mapping advanced to its element domain.
                    continue;
                }
                if resident {
                    vortex_bail!("Projection has an unresolved list without pending inputs");
                }
            }

            // Scalar reductions bind their destination on the issuing
            // worker only once all physical dependencies are satisfied.
            if resident
                && matches!(input, ProjectInput::Output(_))
                && !program.is_scalar_aggregate()
            {
                return self.decode_output(snapshot, &buffers, ctx);
            }

            let mut candidates = Vec::new();
            if speculate_lists
                && inputs.lists
                && !inputs.requests.is_empty()
                && self
                    .collect_speculative_list_candidates(
                        program,
                        &self.morsel.plan,
                        &self.morsel.live_rows,
                        columns,
                        &mut candidates,
                    )
                    .is_err()
            {
                candidates.clear();
            }
            return Ok(ComputeOutcome::ProjectPending {
                execution: self,
                buffers,
                dependencies: inputs.finish(input, candidates),
            });
        }
    }

    pub(super) fn decode_output(
        mut self,
        snapshot: &ComputeSnapshot,
        buffers: &ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let output = decode_morsel(&mut self, snapshot, buffers, ctx)?;
        Ok(ComputeOutcome::Decoded {
            delivery_row_range: self.morsel.delivery_row_range(),
            output,
            result_cache: self.pending_result_cache.take(),
        })
    }
}
