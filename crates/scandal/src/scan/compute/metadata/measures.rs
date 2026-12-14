//! The worker gathers answers. The compute turn checks arithmetic bounds
//! and consumes only complete, position-compatible states.

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use super::Answers;
use crate::compile::program::PartialMergeStrategy;
use crate::plan::{SumBounds, ZoneSelection};
use crate::scan::planner::metadata_aggregates::{AggregateInputs, ZoneAggregateCoverage};

pub(in crate::scan) struct MeasureFacts {
    pub(in crate::scan) coverage: ZoneAggregateCoverage,
    pub(in crate::scan) whole_domain: Option<ZoneSelection>,
    pub(in crate::scan) columns: Vec<MeasureColumn>,
    pub(in crate::scan) answers: Answers,
}

pub(in crate::scan) struct MeasureColumn {
    pub(in crate::scan) slot: usize,
    pub(in crate::scan) strategy: PartialMergeStrategy,
    pub(in crate::scan) proof: Option<(SumBounds, Answers)>,
}

impl MeasureFacts {
    pub(super) fn offer(
        self,
        inputs: &mut AggregateInputs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let Some(values) = self.answers.resolve(
            self.columns.len(),
            self.coverage.eligible_zones().selected_count(),
            ctx,
        )?
        else {
            return Ok(());
        };
        let selected = self
            .whole_domain
            .as_ref()
            .unwrap_or_else(|| self.coverage.eligible_zones());
        for (column, values) in self.columns.into_iter().zip(values) {
            let mut strategy = column.strategy;
            if let Some((proof, answers)) = column.proof
                && values.iter().any(Option::is_some)
                && let Some(bounds) =
                    answers.resolve(proof.requests.len(), selected.selected_count(), ctx)?
            {
                // A local proof permits concatenation only. A reordering
                // proof must include all live zones across the domain.
                if self.whole_domain.is_some()
                    && proof.permits_reordering(&bounds, self.coverage.bounds(), selected)
                {
                    strategy = PartialMergeStrategy::Reorderable;
                } else if proof.permits_concatenation(&bounds, self.coverage.bounds(), selected) {
                    strategy = PartialMergeStrategy::Ordered;
                }
            }
            inputs.offer(column.slot, &self.coverage, values, strategy);
        }
        Ok(())
    }
}
