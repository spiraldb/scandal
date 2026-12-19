//! Discover physical inputs on the compute executor. The issuer registers
//! reads and async leaves, then resumes at decode or the next input discovery pass.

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
use crate::plan::{ColumnSelection, FieldPath, LeafNode, ProjectionReads, ReadBuffers, RowSet};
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
    pub revisit: bool,
}

#[derive(Default)]
struct Inputs {
    requests: Vec<IoRequest>,
    async_leaves: Vec<PendingAsyncLeaf>,
    lists: bool,
    revisit: bool,
}

struct Collector<'a> {
    buffers: &'a ReadBuffers,
    inputs: Inputs,
}

impl DecodeInputCollector for Collector<'_> {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, path: &PlanPath) {
        // ListMetadata::ready checks the complete mapping inputs.
        let requests = &mut self.inputs.requests;
        if leaf.has_fixed_inputs() || path.in_list_metadata() {
            leaf.reads(rows, requests);
        } else if leaf.projection_reads(rows, self.buffers, requests) == ProjectionReads::Revisit {
            self.inputs.revisit = true;
        }
    }

    fn async_leaf(&mut self, node: impl FnOnce() -> PendingAsyncLeaf) {
        self.inputs.async_leaves.push(node());
    }

    fn unresolved_list(&mut self) {
        self.inputs.lists = true;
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
                revisit: self.lists || self.revisit,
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
        columns: &ColumnSelection,
        buffers: &mut ReadBuffers,
    ) -> VortexResult<Inputs> {
        let mut collector = Collector {
            buffers,
            inputs: Inputs::default(),
        };
        let plan = &self.morsel.plan;
        let mut collect = |rows: &RowSet, columns: &ColumnSelection| {
            self.decode_cache.collect_inputs(
                Some(&snapshot.bindings.program),
                plan,
                rows,
                &masks_for_plan(plan, columns),
                &PlanPath::root(),
                Some(&FieldPath::root()),
                &mut collector,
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
            collect(&self.morsel.live_rows, columns)?;
        }
        let mut inputs = collector.inputs;
        inputs
            .requests
            .retain(|req| req.intent.delivers_completion() && !buffers.ensure_subrange_entry(req));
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
            let before = buffers.len();
            let inputs = self.projection_inputs(snapshot, columns, &mut buffers)?;
            if inputs.revisit && inputs.requests.is_empty() {
                // An enclosing resident read may have supplied a new exact slice.
                if buffers.len() > before {
                    continue;
                }
                vortex_bail!("Projection leaf requested a revisit without missing inputs");
            }
            let resident = inputs.requests.is_empty() && inputs.async_leaves.is_empty();
            // A sibling's missing bytes do not block a resident mapping.
            // Discover its actual element selection before offering reads.
            if inputs.lists {
                let plan = &self.morsel.plan;
                if resolve_lists(
                    &mut self.decode_cache,
                    DecodeBindings::scan(snapshot)
                        .with_shared_owner(self.morsel.subtree_context.owner_span_start.is_some()),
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
