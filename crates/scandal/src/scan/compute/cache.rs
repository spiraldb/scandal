// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Decode a cache candidate before publishing any part of it. The original
//! lookup owns discovery and the fallback path until the issuer accepts it.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use super::{
    ComputeBindings, ComputeOutcome, ComputeOutput, ComputeTask, Contribution, MorselExecution,
    OutputBatch, ReadyCompute, Reduction, ResultCacheCandidate, subset_positional_mask,
};
use crate::cache::codec::decode_aggregate_partials_with_ctx;
use crate::cache::{decode_array, decode_row_set};
use crate::plan::{ReadBuffers, RowSet};
use crate::scan::AccumulatorSet;
use crate::scan::frontier::{DiscoveryGuard, PendingSubtree, SubtreeContext};
use crate::scan::planner::Selection;

#[derive(Debug)]
pub(in crate::scan) enum KvLookupContinuation {
    SubtreeResult {
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        subtree_request: crate::format::SubtreeRequest,
        meta: ResultCacheCandidate,
    },
    MorselResult {
        execution: MorselExecution,
        meta: ResultCacheCandidate,
    },
    MorselFilterBitmap {
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        c_idx: usize,
        active_rows: RowSet,
        carried_bufs: ReadBuffers,
    },
}

impl KvLookupContinuation {
    pub(super) fn delivery_row_start(&self) -> Option<u64> {
        self.context()
            .row_placement
            .delivery_row_range()
            .map(|span| span.start)
    }

    pub(in crate::scan) fn context(&self) -> &SubtreeContext {
        match self {
            Self::SubtreeResult { subtree, .. } => &subtree.subtree_context,
            Self::MorselResult { execution, .. } | Self::MorselFilterBitmap { execution, .. } => {
                &execution.morsel.subtree_context
            }
        }
    }
}

pub(in crate::scan) struct CacheTask {
    pub(super) bindings: Arc<ComputeBindings>,
    pub(super) continuation: KvLookupContinuation,
    bytes: ByteBuffer,
    pub(in crate::scan) reduction: Option<Reduction>,
}

pub(in crate::scan) enum CacheOutput {
    Miss(Option<AccumulatorSet>),
    Batch(OutputBatch),
    Scalar(Contribution),
}

impl ReadyCompute {
    pub(in crate::scan) fn cache(
        bindings: Arc<ComputeBindings>,
        continuation: KvLookupContinuation,
        bytes: ByteBuffer,
    ) -> Self {
        Self {
            // Even a result lookup may need to resume storage on a corrupt entry.
            unlocks_io: true,
            delivery_row_start: continuation.delivery_row_start().unwrap_or(0),
            task: ComputeTask::Cache(Box::new(CacheTask {
                bindings,
                continuation,
                bytes,
                reduction: None,
            })),
        }
    }
}

impl CacheTask {
    pub(in crate::scan) fn is_result(&self) -> bool {
        !matches!(
            self.continuation,
            KvLookupContinuation::MorselFilterBitmap { .. }
        )
    }

    pub(super) fn execute(self, ctx: &mut ExecutionCtx) -> VortexResult<ComputeOutput> {
        let Self {
            bindings,
            continuation,
            bytes,
            reduction,
        } = self;
        if let KvLookupContinuation::MorselFilterBitmap {
            mut execution,
            order,
            step,
            c_idx,
            active_rows,
            carried_bufs,
        } = continuation
        {
            let expansion_permit = execution
                .morsel
                .subtree_context
                .resources
                .expansion_permit
                .clone();
            // An invalid bitmap retries the same step. The recorded probe
            // prevents this retry from looking up the same key again.
            let mut next_step = step;
            let mut rows = active_rows;
            if let Ok(bitmap) = decode_row_set(bytes.as_slice()) {
                let next = rows.intersect(&bitmap);
                let selectivity = next
                    .len()
                    .saturating_mul(1_000_000)
                    .checked_div(rows.len())
                    .unwrap_or(0);
                bindings.ewma.record(c_idx, 0, 100, selectivity);
                if next.is_empty() {
                    return Ok(ComputeOutput {
                        expansion_permit,
                        outcome: Box::new(ComputeOutcome::Pruned {
                            delivery_row_range: execution.morsel.delivery_row_range(),
                            kv_empty_filter: None,
                            result_cache: execution.pending_result_cache,
                        }),
                    });
                }
                if next.len() < rows.len() {
                    let keep = subset_positional_mask(&rows, &next);
                    execution
                        .decode_cache
                        .col_cache
                        .narrow_rows(&rows, &next, &keep);
                }
                rows = next;
                Selection::new(&rows, &mut execution.satisfaction_by_slot).resolve(c_idx, None);
                next_step += 1;
            }
            return Ok(ComputeOutput {
                expansion_permit,
                outcome: Box::new(ComputeOutcome::FilterStep {
                    execution,
                    order,
                    next_step,
                    active_rows: rows,
                    buffers: carried_bufs,
                    kv_filter_bitmap: None,
                }),
            });
        }

        let output = if let Some(reduction) = reduction {
            if let Some(partials) = bindings.cached_partials(bytes, ctx) {
                let start = continuation.delivery_row_start().unwrap_or(0);
                let (contribution, _) = reduction.contribute(
                    &bindings.program,
                    continuation.context().position.at_row(start),
                    None,
                    |state| {
                        for (index, partial) in partials.iter().flatten().enumerate() {
                            state.merge_partial(index, partial)?;
                        }
                        Ok(())
                    },
                )?;
                CacheOutput::Scalar(contribution)
            } else {
                CacheOutput::Miss(match reduction {
                    Reduction::Ordered(prefix) => Some(prefix),
                    _ => None,
                })
            }
        } else if let Some(dtype) = bindings.program.expected_output_dtype()
            && let Ok(array) = decode_array(bytes, &dtype, &bindings.session)
        {
            CacheOutput::Batch(bindings.prepare_delivery(array)?)
        } else {
            CacheOutput::Miss(None)
        };
        Ok(ComputeOutput {
            expansion_permit: None,
            outcome: Box::new(ComputeOutcome::Cache {
                continuation,
                output,
            }),
        })
    }
}

impl ComputeBindings {
    // No prefix can be merged before all measures are present. A typed SQL
    // null counts as a partial, an absent slot requires a full retry.
    pub(in crate::scan) fn is_complete_aggregate_result(
        &self,
        partials: &[Option<Scalar>],
    ) -> bool {
        partials.len() == self.program.aggregates().len() && partials.iter().all(Option::is_some)
    }

    fn cached_partials(
        &self,
        bytes: ByteBuffer,
        ctx: &mut ExecutionCtx,
    ) -> Option<Vec<Option<Scalar>>> {
        let dtypes = AccumulatorSet::expected_partial_dtypes(self.program.aggregates())?;
        let partials =
            decode_aggregate_partials_with_ctx(bytes, &dtypes, &self.session, ctx).ok()?;
        self.is_complete_aggregate_result(&partials)
            .then_some(partials)
    }
}
