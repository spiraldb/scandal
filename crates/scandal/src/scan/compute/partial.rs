//! Suspend a decoded aggregate at a vector boundary. Each pull is a regular
//! host compute turn. Keep the input, accumulator and lazy file permit
//! together across suspension and worker handoff.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;

use super::{ComputeOutcome, ComputeResult, ComputeTask, ComputeWork, LeaseBindings};
use crate::scan::agg::{AggregateBatch, PartialCursor, PartialWindow, ScanAggState};
use crate::scan::frontier::LazyScoutPermit;

pub(in crate::scan) struct PartialWork {
    pub(super) bindings: Arc<LeaseBindings>,
    window: Arc<PartialWindow>,
    cursor: PartialCursor,
    // Advisory scheduler charge. Slices may share their backing allocation
    // throughout the cursor's lifetime, so estimate once before slicing.
    input_bytes: usize,
    state: ScanAggState,
    grant: Option<LazyScoutPermit>,
}

impl ComputeWork {
    pub(in crate::scan) fn partial(
        row_start: u64,
        bindings: Arc<LeaseBindings>,
        window: Arc<PartialWindow>,
        batch: AggregateBatch,
        grant: Option<LazyScoutPermit>,
    ) -> VortexResult<(Self, usize)> {
        let input_bytes = match &batch {
            AggregateBatch::Dense(array) => array.nbytes(),
            AggregateBatch::Projected { batches, .. } => batches
                .iter()
                .fold(0_u64, |sum, a| sum.saturating_add(a.nbytes())),
        };
        let input_bytes = usize::try_from(input_bytes).unwrap_or(usize::MAX);
        let state = ScanAggState::try_new(bindings.blueprint.aggregates())?;
        Ok(Self::resume(
            row_start,
            Box::new(PartialWork {
                bindings,
                window,
                cursor: PartialCursor::new(batch),
                input_bytes,
                state,
                grant,
            }),
        ))
    }

    fn resume(row_start: u64, partial: Box<PartialWork>) -> (Self, usize) {
        let bytes = partial.input_bytes;
        (
            Self {
                unlocks_io: false,
                row_start,
                inner: ComputeTask::Partial(partial),
            },
            bytes,
        )
    }
}

impl PartialWork {
    pub(super) fn execute(
        mut self: Box<Self>,
        row_start: u64,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeResult> {
        let more = self.cursor.advance(
            &mut self.state,
            self.bindings.blueprint.aggregates(),
            self.window.max_rows,
            ctx,
        )?;
        let batch = self.window.flush(&mut self.state)?;
        let (grant, next) = if more {
            (None, Some(ComputeWork::resume(row_start, self)))
        } else {
            (self.grant, None)
        };
        Ok(ComputeResult {
            grant,
            outcome: Box::new(ComputeOutcome::Partial { batch, next }),
        })
    }
}
