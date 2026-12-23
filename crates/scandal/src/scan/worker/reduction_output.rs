//! A contribution has exactly one destination regardless of how it was obtained.
//! Bind the destination at issue time and publish only completed contributions.

use super::*;
use crate::scan::compute::{AggregateResult, Contribution, Reduction, ResultCacheCandidate};
use crate::scan::frontier::ExpansionPermit;

impl ScanWorker {
    pub(super) fn partial_window(&self) -> Option<&PartialWindow> {
        match &self.registration.delivery {
            ResultDelivery::ScalarPartials(window) => Some(window),
            _ => None,
        }
    }

    // Only bind after stealing, handoff and generation checks. While the
    // ordered prefix is away, poll_turn waits for the issuer to complete.
    // Inline execution exclusively owns `self.accumulators` and accumulates
    // directly in-place without allocating a fresh `AccumulatorSet` or
    // scheduling a boxed `Merge` task per morsel.
    pub(super) fn bind_reduction<const INLINE: bool>(
        &mut self,
        mut work: ReadyCompute,
    ) -> ReadyCompute {
        let mut destination = || match &self.registration.delivery {
            ResultDelivery::Rows | ResultDelivery::GroupedPartials => None,
            ResultDelivery::ScalarPartials(window) => Some(Reduction::Stream(Arc::clone(window))),
            _ if self.reduction_phase == WorkerReductionPhase::Driving => {
                Some(Reduction::Ordered(std::mem::take(&mut self.accumulators)))
            }
            ResultDelivery::WorkerAccumulators
                if INLINE
                    && matches!(
                        self.reduction_phase,
                        WorkerReductionPhase::Independent { .. }
                    )
                    && self.compute_issuer.outstanding() == 0
                    && self.accumulators.slot_count()
                        == self.planner.request.program().aggregates().len() =>
            {
                Some(Reduction::InPlace(std::mem::take(&mut self.accumulators)))
            }
            ResultDelivery::WorkerAccumulators => Some(Reduction::Independent),
        };
        match &mut work.task {
            ComputeTask::Morsel(task) if matches!(task.operation, MorselOperation::Decode) => {
                if let Some(reduction) = destination() {
                    task.operation = MorselOperation::Reduce(reduction);
                }
            }
            ComputeTask::Cache(task) if task.is_result() => task.reduction = destination(),
            ComputeTask::Metadata(task) => task.reduction = destination(),
            ComputeTask::Summary(task) => task.reduction = destination(),
            _ => {}
        }
        work
    }

    pub(super) fn complete_reduction(
        &mut self,
        aggregate: AggregateResult,
        range: Range<u64>,
        result_cache: Option<ResultCacheCandidate>,
        permit: Option<Arc<ExpansionPermit>>,
    ) -> VortexResult<Option<ArrayRef>> {
        match aggregate {
            AggregateResult::EmptyPrefix(prefix) | AggregateResult::EmptyInPlace(prefix) => {
                self.accumulators = prefix;
                if let Some(meta) = result_cache {
                    self.maybe_enqueue_empty_result_cache(meta);
                }
                self.registration.output.mark_pruned(range);
            }
            AggregateResult::Windowed(window, batch) => {
                let (work, estimated_bytes) = ReadyCompute::aggregate_partial(
                    range.start,
                    Arc::clone(&self.registration.bindings),
                    window,
                    batch,
                    permit,
                )?;
                self.pipeline.push_local(WorkerTask::ReadyCompute {
                    work,
                    estimated_bytes,
                });
            }
            AggregateResult::Reduced {
                contribution,
                cache,
            } => {
                if let Some((meta, partials, rows)) = cache {
                    self.maybe_enqueue_agg_partials_cache(meta, partials, rows);
                }
                return Ok(self.complete_contribution(contribution));
            }
        }
        Ok(None)
    }

    pub(super) fn complete_summary(
        &mut self,
        subtree: PendingSubtree,
        _guard: DiscoveryGuard,
        contribution: Contribution,
    ) {
        if let Some(batch) = self.complete_contribution(contribution) {
            self.push_ready_batch(batch);
        }
        let context = &subtree.subtree_context;
        let count = self.planner.request.program().aggregates().len();
        if (0..count).any(|slot| context.residual_aggregate_rows.outstanding(slot)) {
            self.registration.publish(subtree, None);
        } else {
            self.stats.nodes_answered_from_metadata += 1;
            self.flush_telemetry();
            self.registration
                .output
                .retire_if_placed(context.row_placement.delivery_row_range());
        }
    }

    pub(super) fn complete_contribution(&mut self, contribution: Contribution) -> Option<ArrayRef> {
        match contribution {
            Contribution::Prefix(state) => self.accumulators = state,
            Contribution::InPlace(state) => {
                self.accumulators = state;
                if let WorkerReductionPhase::Independent { contributed } = &mut self.reduction_phase
                {
                    *contributed = true;
                }
            }
            Contribution::Partial(state) => self.accept_partial(state),
            Contribution::Batch(batch) => return Some(batch),
        }
        None
    }

    /// The slot holds at most one independent result. While a pair is away
    /// the next result can occupy it, even if several merges finish out of order.
    pub(super) fn accept_partial(&mut self, partial: AccumulatorSet) {
        let WorkerReductionPhase::Independent { contributed } = &mut self.reduction_phase else {
            unreachable!("only independent reductions can return a partial");
        };
        if *contributed {
            let running = std::mem::take(&mut self.accumulators);
            *contributed = false;
            self.pipeline.push_local(WorkerTask::ReadyCompute {
                work: ReadyCompute::merge(running, partial),
                estimated_bytes: 0,
            });
        } else {
            self.accumulators = partial;
            *contributed = true;
        }
    }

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
}
