//! A contribution has exactly one destination regardless of how it was obtained.
//! The common case accumulates in place. Only selector slots require temporary state.

use super::*;
use crate::scan::agg::SelectorScratch;
use crate::scan::compute::ResultCacheCandidate;
use crate::scan::frontier::SourcePosition;

pub(super) enum ReductionOutput {
    Bypass,
    Accumulate,
    Positioned(SelectorScratch),
    Stream(Arc<PartialWindow>),
}

impl ReductionOutput {
    pub(super) fn bind(
        delivery: &ResultDelivery,
        planner: &Planner,
    ) -> (Self, WorkerReductionPhase) {
        match delivery {
            ResultDelivery::Rows | ResultDelivery::GroupedPartials => {
                (Self::Bypass, WorkerReductionPhase::Bypass)
            }
            ResultDelivery::ScalarPartials(window) => (
                Self::Stream(Arc::clone(window)),
                WorkerReductionPhase::Bypass,
            ),
            ResultDelivery::WorkerAccumulators => {
                let program = planner.request.program();
                let output = if program.needs_source_positions() {
                    Self::Positioned(SelectorScratch::new(program.aggregates()))
                } else {
                    Self::Accumulate
                };
                let phase = if planner.ordered_reduction {
                    WorkerReductionPhase::AwaitOwner
                } else {
                    WorkerReductionPhase::Independent { contributed: false }
                };
                (output, phase)
            }
        }
    }

    pub(super) fn window(&self) -> Option<&Arc<PartialWindow>> {
        match self {
            Self::Stream(window) => Some(window),
            _ => None,
        }
    }
}

type CacheWrite = Option<(ResultCacheCandidate, u64)>;

impl ScanWorker {
    // Sequential prefixes move exclusively through OrderedReductionOwner. Independent
    // contributions travel with the same handoff as unfinished operations.
    pub(super) fn retire_partial(&mut self) -> Option<AccumulatorSet> {
        match self.reduction_phase {
            WorkerReductionPhase::Independent {
                contributed: true, ..
            }
            | WorkerReductionPhase::Finished { contributed: true } => {
                Some(std::mem::take(&mut self.accumulators))
            }
            _ => None,
        }
    }

    pub(super) fn resume_partial(&mut self, mut partial: AccumulatorSet) -> VortexResult<()> {
        self.accumulators.merge_from(&mut partial)?;
        self.reduction_phase.contributed();
        Ok(())
    }

    pub(super) fn reduce(
        &mut self,
        position: &SourcePosition,
        cache: CacheWrite,
        accumulate: impl FnOnce(&mut AccumulatorSet, &mut ExecutionCtx) -> VortexResult<()>,
    ) -> VortexResult<Option<ArrayRef>> {
        // Start the positional selectors empty for this subtree. Other
        // measures keep their running state even when a selector is present.
        if let ReductionOutput::Positioned(scratch) = &mut self.reduction {
            self.accumulators.swap_selectors(scratch);
        }
        if let Some((meta, count)) = cache {
            let program = self.planner.request.program();
            let mut local = AccumulatorSet::try_new(program.aggregates())?;
            accumulate(&mut local, &mut self.exec_ctx)?;
            if let Ok(partials) = local.export_partials() {
                self.maybe_enqueue_agg_partials_cache(meta, partials, count);
            }
            self.accumulators.merge_from(&mut local)?;
        } else {
            accumulate(&mut self.accumulators, &mut self.exec_ctx)?;
        }
        self.reduction_phase.contributed();
        match &mut self.reduction {
            ReductionOutput::Positioned(scratch) => {
                self.accumulators.merge_selectors_at(scratch, position)?;
                Ok(None)
            }
            ReductionOutput::Bypass => {
                vortex_error::vortex_bail!("unexpected scalar contribution to batch output")
            }
            ReductionOutput::Accumulate => Ok(None),
            ReductionOutput::Stream(window) => window.flush(&mut self.accumulators).map(Some),
        }
    }

    pub(super) fn reduce_ready(
        &mut self,
        position: &SourcePosition,
        cache: CacheWrite,
        accumulate: impl FnOnce(&mut AccumulatorSet, &mut ExecutionCtx) -> VortexResult<()>,
    ) -> VortexResult<()> {
        if let Some(batch) = self.reduce(position, cache, accumulate)? {
            self.push_ready_batch(batch);
        }
        Ok(())
    }
}
