//! A contribution has exactly one destination regardless of how it was obtained.
//! The common case folds in place. Only selector slots require temporary state.

use super::*;
use crate::scan::agg::SelectorScratch;
use crate::scan::compute::PendingResultCacheMeta;
use crate::scan::frontier::SourcePosition;
use crate::sync::SpanGuard;

pub(super) enum ReductionOutput {
    Accumulate,
    Positioned(SelectorScratch),
    Stream(Arc<PartialWindow>),
}

impl ReductionOutput {
    pub(super) fn new(bp: &Blueprint, window: Option<Arc<PartialWindow>>) -> Self {
        if let Some(window) = window {
            Self::Stream(window)
        } else if bp.needs_source_positions() {
            Self::Positioned(SelectorScratch::new(bp.aggregates()))
        } else {
            Self::Accumulate
        }
    }

    pub(super) fn window(&self) -> Option<&Arc<PartialWindow>> {
        match self {
            Self::Stream(window) => Some(window),
            _ => None,
        }
    }
}

type CacheWrite = Option<(PendingResultCacheMeta, u64)>;

impl Worker {
    // Sequential prefixes move exclusively through FoldOwner. Independent
    // contributions travel with the same handoff as unfinished operations.
    pub(super) fn retire_partial(&mut self) -> Option<RetiredFold> {
        match self.fold_turn {
            FoldTurn::Independent { outstanding, .. } if outstanding != 0 => {
                Some(RetiredFold::Abandoned)
            }
            FoldTurn::Independent {
                contributed: true, ..
            }
            | FoldTurn::Finished { contributed: true }
                if self.reduction.window().is_none() =>
            {
                Some(RetiredFold::Partial(std::mem::take(&mut self.agg_state)))
            }
            _ => None,
        }
    }

    pub(super) fn resume_partial(&mut self, fold: RetiredFold) -> VortexResult<()> {
        let RetiredFold::Partial(mut partial) = fold else {
            vortex_error::vortex_bail!("Aggregate worker retired with outstanding computation");
        };
        self.agg_state.merge_from(&mut partial)?;
        self.fold_turn.contributed();
        Ok(())
    }

    pub(super) fn reduce(
        &mut self,
        position: &SourcePosition,
        cache: CacheWrite,
        fold: impl FnOnce(&mut ScanAggState, &mut ExecutionCtx) -> VortexResult<()>,
    ) -> VortexResult<Option<ArrayRef>> {
        // Start the positional selectors empty for this region. Other
        // measures keep their running state even when a selector is present.
        if let ReductionOutput::Positioned(scratch) = &mut self.reduction {
            self.agg_state.swap_selectors(scratch);
        }
        if let Some((meta, count)) = cache {
            let bp = self.planner.request.blueprint();
            let mut local = ScanAggState::try_new(bp.aggregates())?;
            fold(&mut local, &mut self.exec_ctx)?;
            if let Ok(partials) = local.export_partials() {
                self.maybe_enqueue_agg_partials_cache(meta, partials, count);
            }
            self.agg_state.merge_from(&mut local)?;
        } else {
            fold(&mut self.agg_state, &mut self.exec_ctx)?;
        }
        self.fold_turn.contributed();
        match &mut self.reduction {
            ReductionOutput::Positioned(scratch) => {
                self.agg_state.merge_selectors_at(scratch, position)?;
                Ok(None)
            }
            ReductionOutput::Accumulate => Ok(None),
            ReductionOutput::Stream(window) => window.flush(&mut self.agg_state).map(Some),
        }
    }

    pub(super) fn reduce_ready(
        &mut self,
        position: &SourcePosition,
        cache: CacheWrite,
        fold: impl FnOnce(&mut ScanAggState, &mut ExecutionCtx) -> VortexResult<()>,
    ) -> VortexResult<()> {
        if let Some(batch) = self.reduce(position, cache, fold)? {
            self.push_ready_batch(batch);
        }
        Ok(())
    }

    pub(super) fn retire_aggregate(
        &self,
        rows: Range<u64>,
        guard: Option<SpanGuard<DeliveryBatch>>,
    ) {
        if guard.is_none() {
            self.shared.output.mark_pruned(rows);
        }
    }
}
