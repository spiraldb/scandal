//! Reduce decoded rows before returning to the driver. Only the owner of a
//! sequential reduction can lend its prefix. Independent tasks own disjoint
//! states, so completion order cannot overwrite a concurrent contribution.

use std::sync::Arc;

use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};

use super::project::{AggregateInput, decode_aggregate};
use super::{
    ComputeBindings, ComputeOutcome, ComputeOutput, ComputeSnapshot, ComputeTask, DecodedOutput,
    MorselExecution, ReadyCompute, ResultCacheCandidate,
};
use crate::compile::ScanProgram;
use crate::plan::{AggRequest, ReadBuffers};
use crate::scan::agg::{AccumulatorSet, AggregateBatch, PartialWindow, SelectorScratch};
use crate::scan::frontier::{DiscoveryGuard, PendingSubtree, SourcePosition};

pub(in crate::scan) enum Reduction {
    Ordered(AccumulatorSet),
    InPlace(AccumulatorSet),
    Independent,
    Stream(Arc<PartialWindow>),
}

pub(in crate::scan) enum AggregateResult {
    EmptyPrefix(AccumulatorSet),
    EmptyInPlace(AccumulatorSet),
    Windowed(Arc<PartialWindow>, AggregateBatch),
    Reduced {
        contribution: Contribution,
        cache: Option<CacheEntry>,
    },
}

pub(in crate::scan) enum Contribution {
    Prefix(AccumulatorSet),
    InPlace(AccumulatorSet),
    Partial(AccumulatorSet),
    Batch(ArrayRef),
}

pub(in crate::scan) struct MergeTask(AccumulatorSet, AccumulatorSet);

impl MergeTask {
    pub(super) fn execute(mut self) -> VortexResult<ComputeOutput> {
        self.0.merge_planned(&mut self.1)?;
        Ok(ComputeOutput {
            expansion_permit: None,
            storage_bytes_read: 0,
            outcome: Box::new(ComputeOutcome::Merged(self.0)),
        })
    }
}

/// A lazy summary can cover an entire slot without knowing the physical extent.
/// Keep discovery open until those slots have actually been folded.
pub(in crate::scan) struct SummaryTask {
    pub(super) bindings: Arc<ComputeBindings>,
    pub(in crate::scan) subtree: PendingSubtree,
    guard: DiscoveryGuard,
    summaries: Vec<(usize, Scalar)>,
    pub(in crate::scan) reduction: Option<Reduction>,
}

impl ReadyCompute {
    pub(in crate::scan) fn merge(left: AccumulatorSet, right: AccumulatorSet) -> Self {
        Self {
            unlocks_io: false,
            delivery_row_start: 0,
            task: ComputeTask::Merge(Box::new(MergeTask(left, right))),
        }
    }

    pub(in crate::scan) fn summary(
        bindings: Arc<ComputeBindings>,
        subtree: PendingSubtree,
        guard: DiscoveryGuard,
        summaries: Vec<(usize, Scalar)>,
    ) -> Self {
        Self {
            unlocks_io: true,
            delivery_row_start: subtree
                .subtree_context
                .row_placement
                .delivery_row_range()
                .map_or(0, |span| span.start),
            task: ComputeTask::Summary(Box::new(SummaryTask {
                bindings,
                subtree,
                guard,
                summaries,
                reduction: None,
            })),
        }
    }
}

impl SummaryTask {
    pub(super) fn execute(mut self, start: u64) -> VortexResult<ComputeOutput> {
        let program = &self.bindings.program;
        let context = &mut self.subtree.subtree_context;
        let position = context.position.at_row(start);
        let reduction = self
            .reduction
            .ok_or_else(|| vortex_err!("missing summary owner"))?;
        let (contribution, _) = reduction.contribute(program, position, None, |state| {
            for (slot, partial) in self.summaries {
                state.merge_planned_partial(slot, &partial)?;
                context
                    .residual_aggregate_rows
                    .consume_whole(slot, program.aggregates().len());
            }
            Ok(())
        })?;
        Ok(ComputeOutput {
            expansion_permit: None,
            storage_bytes_read: 0,
            outcome: Box::new(ComputeOutcome::Summary {
                subtree: self.subtree,
                guard: self.guard,
                contribution,
            }),
        })
    }
}

impl Reduction {
    pub(super) fn execute(
        self,
        mut execution: MorselExecution,
        snapshot: &ComputeSnapshot,
        buffers: ReadBuffers,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let input = decode_aggregate(&mut execution, snapshot, &buffers, ctx)?;
        let delivery_row_range = execution.morsel.delivery_row_range();
        let position = execution
            .morsel
            .subtree_context
            .position
            .at_row(delivery_row_range.start);
        let result_cache = execution.pending_result_cache.take();
        drop(buffers);
        drop(execution);

        let rows = match &input {
            AggregateInput::Empty => {
                // A residual can reject an entire morsel after the prefix
                // has moved. No selector or cache state should change.
                let output = match self {
                    Self::Ordered(state) => {
                        DecodedOutput::Aggregate(AggregateResult::EmptyPrefix(state))
                    }
                    Self::InPlace(state) => {
                        DecodedOutput::Aggregate(AggregateResult::EmptyInPlace(state))
                    }
                    _ => DecodedOutput::Empty,
                };
                return Ok(ComputeOutcome::Decoded {
                    delivery_row_range,
                    output,
                    result_cache,
                });
            }
            AggregateInput::Rows(rows) => *rows,
            AggregateInput::Batch(batch) => batch.row_count(),
        };

        // Keep the cursor pull-based. Cache a whole region only when it
        // fits in one window, never a prefix masquerading as a full state.
        if let Self::Stream(window) = &self
            && (result_cache.is_none() || rows > window.max_input_rows as u64)
            && let AggregateInput::Batch(batch) = input
        {
            return Ok(ComputeOutcome::Decoded {
                delivery_row_range,
                output: DecodedOutput::Aggregate(AggregateResult::Windowed(
                    Arc::clone(window),
                    batch,
                )),
                result_cache: None,
            });
        }

        let program = &snapshot.bindings.program;
        let accumulate = |state: &mut AccumulatorSet| match input {
            AggregateInput::Rows(rows) => state.add_row_count(rows),
            AggregateInput::Batch(batch) => state.accumulate_inputs(&batch, ctx),
            AggregateInput::Empty => unreachable!(),
        };
        let candidate = result_cache.map(|meta| (meta, rows));
        let result = self.apply(program, position, candidate, accumulate)?;
        Ok(ComputeOutcome::Decoded {
            delivery_row_range,
            output: DecodedOutput::Aggregate(result),
            result_cache: None,
        })
    }

    pub(super) fn apply(
        self,
        program: &ScanProgram,
        position: SourcePosition,
        candidate: Option<(ResultCacheCandidate, u64)>,
        accumulate: impl FnOnce(&mut AccumulatorSet) -> VortexResult<()>,
    ) -> VortexResult<AggregateResult> {
        let (contribution, cache) = self.contribute(program, position, candidate, accumulate)?;
        Ok(AggregateResult::Reduced {
            contribution,
            cache,
        })
    }

    pub(super) fn contribute(
        self,
        program: &ScanProgram,
        position: SourcePosition,
        candidate: Option<(ResultCacheCandidate, u64)>,
        accumulate: impl FnOnce(&mut AccumulatorSet) -> VortexResult<()>,
    ) -> VortexResult<(Contribution, Option<CacheEntry>)> {
        let requests = program.aggregates();
        let mut scratch = program
            .needs_source_positions()
            .then(|| SelectorScratch::new(requests));
        Ok(match self {
            Self::Ordered(mut state) => {
                let cache = state.reduce_region(
                    requests,
                    &position,
                    scratch.as_mut(),
                    candidate,
                    accumulate,
                )?;
                (Contribution::Prefix(state), cache)
            }
            Self::InPlace(mut state) => {
                let cache = state.reduce_region(
                    requests,
                    &position,
                    scratch.as_mut(),
                    candidate,
                    accumulate,
                )?;
                (Contribution::InPlace(state), cache)
            }
            destination => {
                let mut state = AccumulatorSet::try_new(requests)?;
                // Attach a source tag to each winning selector before the
                // state can move or be paired with another worker's partial.
                state.reduce_region(requests, &position, scratch.as_mut(), None, accumulate)?;
                let cache = state.cache_entry(candidate);
                let contribution = if let Self::Stream(window) = destination {
                    Contribution::Batch(window.flush(&mut state)?)
                } else {
                    Contribution::Partial(state)
                };
                (contribution, cache)
            }
        })
    }
}

type CacheEntry = (ResultCacheCandidate, Vec<Option<Scalar>>, u64);

impl AccumulatorSet {
    fn cache_entry(&self, candidate: Option<(ResultCacheCandidate, u64)>) -> Option<CacheEntry> {
        let (meta, rows) = candidate?;
        Some((meta, self.export_partials().ok()?, rows))
    }

    /// Metadata and decoded regions use the same selector and cache rules.
    /// A cache record describes this region alone. Otherwise, keep the live
    /// prefix for every measure except the positional selectors.
    fn reduce_region(
        &mut self,
        requests: &[AggRequest],
        position: &SourcePosition,
        mut scratch: Option<&mut SelectorScratch>,
        candidate: Option<(ResultCacheCandidate, u64)>,
        accumulate: impl FnOnce(&mut Self) -> VortexResult<()>,
    ) -> VortexResult<Option<CacheEntry>> {
        if let Some(selectors) = scratch.as_deref_mut() {
            self.swap_selectors(selectors);
        }
        let cache = if candidate.is_some() {
            let mut local = Self::try_new(requests)?;
            accumulate(&mut local)?;
            let entry = local.cache_entry(candidate);
            self.merge_planned(&mut local)?;
            entry
        } else {
            accumulate(self)?;
            None
        };
        if let Some(selectors) = scratch {
            self.merge_selectors_at(selectors, position)?;
        }
        Ok(cache)
    }
}
