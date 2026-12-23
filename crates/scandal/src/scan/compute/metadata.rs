//! Owned zone answers, detached from the I/O session that obtained them.
//! Keep the continuation with the facts: until completion no child owns
//! residual rows and no peer may assume discovery is finished.

mod groups;
mod measures;

pub(in crate::scan) use groups::GroupFacts;
pub(in crate::scan) use measures::{MeasureColumn, MeasureFacts};

use std::sync::Arc;

use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};

use super::{
    AggregateResult, ComputeBindings, ComputeOutcome, ComputeOutput, ComputeTask, MorselExecution,
    ReadGoal, ReadyCompute, Reduction, masks_for_plan,
};
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{ReadBuffers, ResidentAggregates, RowSet, ZoneBounds};
use crate::scan::frontier::{DiscoveryGuard, PendingSubtree, SatisfactionBySlot};
use crate::scan::planner::fields::{FieldDemand, Projection};
use crate::scan::planner::metadata_aggregates::AggregateInputs;

pub(in crate::scan) type Columns = Vec<Vec<Option<Scalar>>>;

/// Both compatibility probes and owned computations must cover exactly
/// the requested columns and zone ordinals. A prefix cannot stand in for a
/// malformed response.
pub(in crate::scan) enum Answers {
    Resident(ResidentAggregates),
    Ready(Columns),
}

impl Answers {
    pub(super) fn resolve(
        self,
        columns: usize,
        zones: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Columns>> {
        let values = match self {
            Self::Resident(compute) => compute(ctx)?,
            Self::Ready(values) => values,
        };
        Ok(
            (values.len() == columns && values.iter().all(|column| column.len() == zones))
                .then_some(values),
        )
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "The dispatch task and its outcome are already boxed. Keep the execution inline in both."
)]
pub(in crate::scan) enum MetadataScope {
    Subtree {
        subtree: PendingSubtree,
        guard: DiscoveryGuard,
        physical_rows: u64,
    },
    Fields {
        execution: MorselExecution,
        buffers: ReadBuffers,
        demand: FieldDemand,
    },
}

impl MetadataScope {
    pub(in crate::scan) fn satisfaction(&self) -> &SatisfactionBySlot {
        match self {
            Self::Subtree { subtree, .. } => &subtree.satisfaction_by_slot,
            Self::Fields { execution, .. } => &execution.satisfaction_by_slot,
        }
    }
}

pub(in crate::scan) enum MetadataFacts {
    Groups(GroupFacts),
    Measures {
        inputs: AggregateInputs,
        fields: Vec<MeasureFacts>,
        /// Partition and live count at the first resident decision.
        report: Option<(ZoneBounds, u64)>,
        dynamic: bool,
    },
}

pub(in crate::scan) struct MetadataTask {
    pub(super) bindings: Arc<ComputeBindings>,
    pub(in crate::scan) scope: MetadataScope,
    facts: MetadataFacts,
    pub(in crate::scan) reduction: Option<Reduction>,
}

pub(in crate::scan) struct MetadataResult {
    pub(in crate::scan) scope: MetadataScope,
    pub(in crate::scan) output: MetadataOutput,
    pub(in crate::scan) zones: Option<ZoneReduction>,
}

pub(in crate::scan) struct ZoneReduction {
    pub(in crate::scan) answered: u64,
    pub(in crate::scan) residual: u64,
}

impl ZoneReduction {
    fn new(bounds: &ZoneBounds, live: u64, rows: &RowSet) -> Self {
        let residual = ZoneSet::touched(bounds, rows).count() as u64;
        Self {
            answered: live - residual,
            residual,
        }
    }
}

pub(in crate::scan) enum MetadataOutput {
    Descend(Option<crate::scan::AccumulatorSet>),
    Grouped(ArrayRef, RowSet),
    Scalar(AggregateResult, RowSet),
}

impl ReadyCompute {
    pub(in crate::scan) fn metadata(
        bindings: Arc<ComputeBindings>,
        scope: MetadataScope,
        facts: MetadataFacts,
    ) -> Self {
        let delivery_row_start = match &scope {
            MetadataScope::Subtree { subtree, .. } => subtree
                .subtree_context
                .row_placement
                .delivery_row_range()
                .map_or(0, |span| span.start),
            MetadataScope::Fields { execution, .. } => execution.morsel.delivery_row_range().start,
        };
        Self {
            unlocks_io: true,
            delivery_row_start,
            task: ComputeTask::Metadata(Box::new(MetadataTask {
                bindings,
                scope,
                facts,
                reduction: None,
            })),
        }
    }
}

impl MetadataTask {
    pub(super) fn execute(self, ctx: &mut ExecutionCtx) -> VortexResult<ComputeOutput> {
        let Self {
            bindings,
            mut scope,
            facts,
            mut reduction,
        } = self;
        let program = &bindings.program;
        let mut zones = None;
        let mut output = MetadataOutput::Descend(None);
        match facts {
            MetadataFacts::Groups(group) => {
                if let Some((batch, rows)) = group.evaluate(program, ctx)? {
                    output = MetadataOutput::Grouped(batch, rows);
                }
            }
            MetadataFacts::Measures {
                mut inputs,
                fields,
                report,
                dynamic,
            } => {
                for field in fields {
                    field.offer(&mut inputs, ctx)?;
                }
                // A partial answer must not bind the tail to a stale generation.
                let complete = inputs.complete();
                let can_commit = complete || !dynamic;
                let mut reduce = |position, candidate| {
                    reduction
                        .take()
                        .ok_or_else(|| vortex_err!("missing reduction owner"))?
                        .apply(program, position, candidate, |state| {
                            state.merge_partials(&inputs)
                        })
                };
                match &mut scope {
                    MetadataScope::Subtree {
                        subtree,
                        physical_rows,
                        ..
                    } => {
                        if can_commit && inputs.changed() {
                            let context = &mut subtree.subtree_context;
                            let start = context.row_placement.require_physical_row_range()?.start;
                            let contribution = reduce(context.position.at_row(start), None)?;
                            let whole;
                            let active = if let Some(selection) = &subtree.selection {
                                &selection.live_rows
                            } else {
                                whole = RowSet::from_range(0..*physical_rows);
                                &whole
                            };
                            let rows = inputs.split(active, &mut context.residual_aggregate_rows);
                            zones = report
                                .map(|(bounds, live)| ZoneReduction::new(&bounds, live, &rows));
                            output = MetadataOutput::Scalar(contribution, rows);
                        } else {
                            zones = report.map(|(_, live)| ZoneReduction {
                                answered: 0,
                                residual: live,
                            });
                        }
                        // Unissued tasks can still be discarded on a dynamic update.
                        // Only a completed decision suppresses descendant reports.
                        subtree.subtree_context.reported_aggregate_zones |= zones.is_some();
                    }
                    MetadataScope::Fields {
                        execution, demand, ..
                    } => {
                        let morsel = &execution.morsel;
                        let inherited = &morsel.subtree_context.residual_aggregate_rows;
                        let requests = program.aggregates();
                        if can_commit && let Some((bounds, live)) = report {
                            let rows = inputs.residual_rows(&morsel.live_rows);
                            zones = Some(ZoneReduction::new(&bounds, live, &rows));
                        }
                        if complete {
                            let position = morsel
                                .subtree_context
                                .position
                                .at_row(morsel.delivery_row_range().start);
                            let candidate = execution
                                .pending_result_cache
                                .take()
                                .map(|meta| (meta, morsel.live_rows.len()));
                            output = MetadataOutput::Scalar(
                                reduce(position, candidate)?,
                                RowSet::empty(),
                            );
                        } else {
                            if dynamic {
                                inputs = AggregateInputs::new(
                                    requests.len(),
                                    inherited,
                                    &morsel.live_rows,
                                );
                            }
                            if !inherited.uses_common_selection()
                                || inputs
                                    .partials
                                    .iter()
                                    .zip(requests)
                                    .any(|(values, req)| !values.is_empty() && !req.is_row_count())
                            {
                                execution.aggregate_inputs = Some(inputs.plan(
                                    requests,
                                    &morsel.plan,
                                    &morsel.live_rows,
                                    |cols| {
                                        demand.projection == Projection::Decode
                                            || ReadGoal::Decode.needs_stage(
                                                &morsel.plan,
                                                &masks_for_plan(&morsel.plan, cols),
                                            )
                                    },
                                ));
                            }
                        }
                    }
                }
            }
        }
        // No compatible partial was accepted. Return the prefix unchanged
        // before residual discovery or decode can issue another operation.
        if let Some(Reduction::Ordered(prefix) | Reduction::InPlace(prefix)) = reduction {
            output = MetadataOutput::Descend(Some(prefix));
        }
        Ok(ComputeOutput {
            expansion_permit: None,
            storage_bytes_read: 0,
            outcome: Box::new(ComputeOutcome::Metadata(MetadataResult {
                scope,
                output,
                zones,
            })),
        })
    }
}
