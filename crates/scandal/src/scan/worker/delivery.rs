//! Publication, slicing and row claims at the worker delivery boundary.

use std::collections::VecDeque;
use std::ops::Range;

use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use super::{Obligation, ScanWorker};
use crate::scan::compute::OutputBatch;
use crate::scan::driver::{OrderedBatch, SharedScan};
use crate::sync::{ByteWeighted, OrderBuffer, OrderedStep};

/// Unclaimed batches stay transferable until a worker delivers them.
#[derive(Default)]
pub(super) struct ReadyBatches {
    local: VecDeque<OutputBatch>,
}

impl ReadyBatches {
    pub(super) fn is_empty(&self) -> bool {
        self.local.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.local.clear();
    }

    pub(super) fn byte_weight(&self) -> usize {
        self.local.iter().fold(0usize, |bytes, batch| {
            bytes.saturating_add(batch.byte_weight())
        })
    }

    pub(super) fn handoff(&mut self, scan: &SharedScan) {
        if !self.is_empty() {
            scan.frontier.return_output(&mut self.local);
        }
    }

    #[inline]
    fn next(&mut self, scan: &SharedScan, has_local_work: bool) -> Option<OutputBatch> {
        let mut batch = self
            .local
            .pop_front()
            .or_else(|| scan.frontier.take_output())?;
        let Some(first) = batch.take_prefix() else {
            return Some(batch);
        };
        // Remaining rows only decrease. A prefix covering the budget
        // makes its tail redundant even if another worker wins the claim.
        let tail_needed = scan
            .output
            .unordered_limit()
            .is_none_or(|limit| limit.remaining() > u64::try_from(first.len()).unwrap_or(u64::MAX));
        if tail_needed && !batch.is_empty() {
            // Preserve file-to-partition locality while local or frontier work remains;
            // only publish the remainder globally once peers would otherwise starve.
            if scan.options.expected_workers > 1
                && !has_local_work
                && !scan.frontier.has_discovery()
                && !scan.frontier.has_unclaimed_work()
            {
                scan.frontier.share_output(batch);
            } else {
                self.local.push_front(batch);
            }
        }
        Some(first)
    }
}

impl ScanWorker {
    #[inline]
    pub(super) fn push_ready_batch(&mut self, batch: impl Into<OutputBatch>) {
        let batch = batch.into();
        if !batch.is_empty() {
            self.ready_batches.local.push_back(batch);
        }
    }

    pub(super) fn stage_metadata_batch(
        &mut self,
        delivery_row_range: Option<Range<u64>>,
        batch: OutputBatch,
    ) -> VortexResult<()> {
        if batch.is_empty() {
            self.registration
                .output
                .retire_if_placed(delivery_row_range);
        } else if let Some(buffer) = self.registration.output.order_buffer() {
            let range = delivery_row_range.ok_or_else(|| {
                vortex_error::vortex_err!("ordered batch lacks a delivery interval")
            })?;
            self.publish_ordered(buffer, range, batch, true);
        } else {
            self.push_ready_batch(batch);
        }
        Ok(())
    }

    pub(super) fn publish_ordered(
        &self,
        buffer: &OrderBuffer<OrderedBatch>,
        range: Range<u64>,
        batch: OutputBatch,
        terminal: bool,
    ) {
        if batch.is_empty() {
            if terminal {
                buffer.guard(range).emit_empty();
            }
            return;
        }
        let rows = batch.len() as u64;
        let payload = if self.planner.request.program().is_unnest() || !batch.is_whole() {
            OrderedBatch::Page { batch, terminal }
        } else {
            debug_assert!(terminal);
            OrderedBatch::Whole(batch.into_whole())
        };
        buffer.guard(range).emit(rows, payload);
    }

    #[inline]
    pub(super) fn deliver_project<const INLINE: bool>(
        &mut self,
        delivery_row_range: Range<u64>,
        batch: OutputBatch,
    ) -> VortexResult<Option<ArrayRef>> {
        if let Some(buffer) = self.registration.output.order_buffer() {
            self.publish_ordered(buffer, delivery_row_range, batch, true);
            if INLINE {
                self.try_pop_ordered_batch()
            } else {
                Ok(None)
            }
        } else if !self.registration.output.has_row_limit()
            && self.ready_batches.is_empty()
            && batch.is_whole()
        {
            Ok(Some(batch.into_whole()))
        } else {
            self.push_ready_batch(batch);
            if INLINE {
                self.pop_ready_batch()
            } else {
                Ok(None)
            }
        }
    }

    pub(super) fn pop_ready_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        self.claim_unordered()
            .map_err(|err| self.registration.fail(err))
    }

    fn claim_unordered(&mut self) -> VortexResult<Option<ArrayRef>> {
        let has_local_work = !self.local_runs.is_empty()
            || !self.pipeline.local().is_empty()
            || !self.registration.deque.is_empty();
        while let Some(batch) = self.ready_batches.next(&self.registration, has_local_work) {
            if batch.is_empty() {
                continue;
            }
            let mut rows = batch.len();
            if let Some(limit) = self.registration.output.unordered_limit() {
                let requested = u64::try_from(rows).unwrap_or(u64::MAX);
                let claimed = limit.claim(requested);
                if claimed == 0 {
                    self.abort_early();
                    return Ok(None);
                }
                self.obligation = Obligation::Delivery;
                if limit.remaining() == 0 {
                    self.registration.needs_input();
                }
                if claimed < requested {
                    self.registration.telemetry.mark_cancelled_early();
                    rows = usize::try_from(claimed).unwrap_or(rows);
                }
            }
            return Ok(Some(batch.into_view(rows)?));
        }
        Ok(None)
    }

    // Once claimed, the slice is a delivery obligation. A failing slice
    // cannot be discarded as a late input error, even after LIMIT.
    pub(super) fn pop_ordered(
        &mut self,
        buffer: &OrderBuffer<OrderedBatch>,
    ) -> VortexResult<OrderedStep<ArrayRef>> {
        // Both segmented drain and slicing can unwind after advancing
        // the shared prefix. They own delivery throughout the operation.
        self.obligation = Obligation::Delivery;
        let step = if let Some(segments) = self.registration.output.segments() {
            segments.pop_next(buffer)
        } else {
            match buffer.pop_with(OrderedBatch::claim) {
                OrderedStep::Batch {
                    delivery_row_range: range,
                    emitted_rows,
                    row_limit_take,
                    payload,
                } => Self::delivery_slice(payload, row_limit_take as usize).map(|payload| {
                    OrderedStep::Batch {
                        delivery_row_range: range,
                        emitted_rows,
                        row_limit_take,
                        payload,
                    }
                }),
                OrderedStep::Blocked(waiter) => Ok(OrderedStep::Blocked(waiter)),
                OrderedStep::Done => Ok(OrderedStep::Done),
            }
        };
        if !matches!(step, Ok(OrderedStep::Batch { .. })) {
            self.obligation = Obligation::Input;
        }
        step.map_err(|err| self.registration.fail(err))
    }

    // A LIMIT may cut a prepared chunk. As for a plain projection, return a
    // constant-time view and leave any further execution to the consumer.
    fn delivery_slice(payload: OrderedBatch, take: usize) -> VortexResult<ArrayRef> {
        let array = match payload {
            OrderedBatch::Page { batch, .. } => return batch.into_view(take),
            OrderedBatch::Whole(array) => array,
            OrderedBatch::Selected(..) => {
                return Err(vortex_error::vortex_err!("missing segmented consumer"));
            }
        };
        if take < array.len() {
            array.slice(0..take)
        } else {
            Ok(array)
        }
    }

    pub(super) fn try_pop_ordered_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        let Some(ob) = self.registration.output.order_buffer().cloned() else {
            return Ok(None);
        };
        match self.pop_ordered(&ob)? {
            OrderedStep::Batch { payload, .. } => Ok(Some(payload)),
            OrderedStep::Blocked(_) | OrderedStep::Done => Ok(None),
        }
    }
}
