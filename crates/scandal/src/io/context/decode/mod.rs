//! Schedule a stream of independently pollable decoder tasks in output order.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;

use futures::stream::{self, FuturesOrdered};
use futures::{Stream, StreamExt};
use vortex_array::dtype::DType;

use super::IoContext;
use crate::io::IoScheduler;
use crate::io::scope::DecodeCredit;
use crate::kernel::decode::DecodeWindow;

/// A decoder's batch size and the resources used to pipeline its tasks.
#[derive(Debug)]
pub struct DecodePlan {
    scheduler: Arc<IoScheduler>,
    window: DecodeWindow,
    credit: Lookahead,
}

// Charge only tasks beyond the current head. A credit refusal never parks
// the stream. It keeps polling its existing tasks until a result is ready.
#[derive(Debug)]
struct Lookahead {
    remaining: Option<Arc<DecodeCredit>>,
    held: usize,
}

impl Lookahead {
    fn take(&mut self, bytes: usize) -> bool {
        let Some(remaining) = &self.remaining else {
            return true;
        };
        if remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_sub(bytes)
            })
            .is_err()
        {
            return false;
        }
        self.held += bytes;
        true
    }

    fn release(&mut self, bytes: usize) {
        if let Some(remaining) = &self.remaining {
            self.held -= bytes;
            remaining.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

impl Drop for Lookahead {
    fn drop(&mut self) {
        self.release(self.held);
    }
}

impl IoContext<'_> {
    /// Plan an ordered stream for `rows` output values. Supply the decoder's
    /// maximum legal batch size, or `NonZeroU32::MAX` if it has no smaller limit.
    /// Variable-width values use a 16-byte view as a scheduling estimate.
    /// Batch size uses configured I/O and memory limits. A small minimum
    /// batch keeps mandatory work moving even when those limits are tight.
    /// Physical reads still require separate scheduler admission.
    #[must_use]
    pub fn plan_decodes(&self, rows: u64, dtype: &DType, max_rows: NonZeroU32) -> DecodePlan {
        let scheduler = self.scheduler();
        let mut capacity = scheduler.limits().in_flight_bytes;
        if capacity == 0 {
            capacity = usize::MAX;
        }
        if let Some(budget) = scheduler.budget() {
            capacity = capacity.min(budget.capacity_bytes());
        }
        DecodePlan {
            scheduler: Arc::clone(scheduler),
            credit: Lookahead {
                remaining: self.scope.decode_credit.clone(),
                held: 0,
            },
            window: DecodeWindow::new(
                rows,
                max_rows.get(),
                dtype.element_size().unwrap_or(16),
                self.scope.expected_workers,
                capacity,
            ),
        }
    }
}

impl DecodePlan {
    /// Positive target to configure before the decoder produces any tasks.
    #[must_use]
    pub fn batch_rows(&self) -> u32 {
        self.window.rows
    }

    /// Yield results in input order. Completed results waiting behind a
    /// slower task still occupy slots. Every stream may pull one mandatory
    /// task. Extra tasks share the scan's decoded lookahead allowance, estimated
    /// at one full output batch per task. The worker separately checks its
    /// pending and queued outputs against the same configured limit.
    /// A zero allowance disables overlap within each stream.
    ///
    /// A single scan worker can drive several futures. Each stream targets
    /// a share of the pipeline divided among expected scan workers, rounded
    /// up. Standalone streams use the full target. Available read slots and
    /// byte headroom bound new admissions on each poll. Already admitted
    /// tasks may finish as headroom shrinks.
    ///
    /// Admission controls pulling and polling futures from this source.
    /// Dropping the stream drops those futures and releases its credit.
    /// The decoder can independently issue I/O or spawn work before yielding
    /// a future. Such work may outlive cancellation.
    pub fn ordered<S>(mut self, tasks: S) -> impl Stream<Item = <S::Item as Future>::Output> + Unpin
    where
        S: Stream + Unpin,
        S::Item: Future,
    {
        let mut source = tasks.fuse();
        let mut active = FuturesOrdered::new();
        stream::poll_fn(move |cx| {
            let slots = self
                .scheduler
                .limits()
                .concurrency
                .saturating_sub(self.scheduler.in_flight_reads());
            let width = self
                .window
                .width(slots, self.scheduler.prefetch_headroom_bytes());
            while active.len() < width {
                let optional = !active.is_empty();
                if optional && !self.credit.take(self.window.bytes) {
                    break;
                }
                match source.poll_next_unpin(cx) {
                    Poll::Ready(Some(task)) => active.push_back(task),
                    Poll::Pending if !optional => return Poll::Pending,
                    Poll::Ready(None) | Poll::Pending => {
                        if optional {
                            self.credit.release(self.window.bytes);
                        }
                        break;
                    }
                }
            }
            let next = active.poll_next_unpin(cx);
            if next.is_ready() && !active.is_empty() {
                // The successor becomes mandatory as soon as the head leaves.
                self.credit.release(self.window.bytes);
            }
            next
        })
    }
}

#[cfg(test)]
mod tests;
