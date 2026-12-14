//! Suspend a decoded aggregate at a vector boundary. Each pull is a regular
//! host compute turn. Keep the input, accumulator and lazy expansion permit
//! together across suspension and worker handoff.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use super::{ComputeBindings, ComputeOutcome, ComputeOutput, ComputeTask, ReadyCompute};
use crate::scan::agg::{AccumulatorSet, AggregateBatch, PartialCursor, PartialWindow};
use crate::scan::frontier::ExpansionPermit;

pub(in crate::scan) struct AggregatePartialTask {
    pub(super) bindings: Arc<ComputeBindings>,
    window: Arc<PartialWindow>,
    cursor: PartialCursor,
    // Advisory scheduler charge. Slices may share their backing allocation
    // throughout the cursor's lifetime, so estimate once before slicing.
    pub(super) estimated_input_bytes: usize,
    state: AccumulatorSet,
    expansion_permit: Option<Arc<ExpansionPermit>>,
}

impl ReadyCompute {
    pub(in crate::scan) fn aggregate_partial(
        delivery_row_start: u64,
        bindings: Arc<ComputeBindings>,
        window: Arc<PartialWindow>,
        batch: AggregateBatch,
        expansion_permit: Option<Arc<ExpansionPermit>>,
    ) -> VortexResult<(Self, usize)> {
        let estimated_input_bytes = match &batch {
            AggregateBatch::Dense(array) => array.nbytes(),
            AggregateBatch::Projected { batches, .. } => batches
                .iter()
                .fold(0_u64, |sum, a| sum.saturating_add(a.nbytes())),
        };
        let estimated_input_bytes = usize::try_from(estimated_input_bytes).unwrap_or(usize::MAX);
        let state = AccumulatorSet::try_new(bindings.program.aggregates())?;
        Ok(Self::resume(
            delivery_row_start,
            Box::new(AggregatePartialTask {
                bindings,
                window,
                cursor: PartialCursor::new(batch),
                estimated_input_bytes,
                state,
                expansion_permit,
            }),
        ))
    }

    fn resume(delivery_row_start: u64, partial: Box<AggregatePartialTask>) -> (Self, usize) {
        let bytes = partial.estimated_input_bytes;
        (
            Self {
                unlocks_io: false,
                delivery_row_start,
                task: ComputeTask::AggregatePartial(partial),
            },
            bytes,
        )
    }
}

impl AggregatePartialTask {
    pub(super) fn execute(
        mut self: Box<Self>,
        delivery_row_start: u64,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutput> {
        let more = self.cursor.advance(
            &mut self.state,
            self.bindings.program.aggregates(),
            self.window.max_input_rows,
            ctx,
        )?;
        let batch = self.window.flush(&mut self.state)?;
        let (expansion_permit, next) = if more {
            (None, Some(ReadyCompute::resume(delivery_row_start, self)))
        } else {
            (self.expansion_permit, None)
        };
        Ok(ComputeOutput {
            expansion_permit,
            outcome: Box::new(ComputeOutcome::AggregatePartial { batch, next }),
        })
    }
}
