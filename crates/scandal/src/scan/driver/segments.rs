//! Ordered projection delivery at physical segment boundaries.

use std::mem;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;
use smallvec::SmallVec;
use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use crate::kernel::row_set::SelectedSegments;
use crate::plan::RowSet;
use crate::sync::order_buffer::Portion;
use crate::sync::{ByteWeighted, OrderBuffer, OrderedStep, Waiter};

/// A batch usually has no need for physical ordinals after projection.
/// Only a morsel straddling a delivery boundary retains its selection.
#[derive(Debug)]
pub(crate) enum OrderedBatch {
    Whole(ArrayRef),
    Page {
        array: ArrayRef,
        offset: usize,
        terminal: bool,
    },
    Selected(ArrayRef, Box<RowSet>),
}

impl From<ArrayRef> for OrderedBatch {
    fn from(array: ArrayRef) -> Self {
        Self::Whole(array)
    }
}

impl ByteWeighted for OrderedBatch {
    fn byte_weight(&self) -> usize {
        match self {
            Self::Whole(a) | Self::Page { array: a, .. } => a.byte_weight(),
            Self::Selected(a, rows) => a.byte_weight().saturating_add(rows.selection_bytes()),
        }
        .max(size_of::<Self>())
    }
}

impl OrderedBatch {
    pub(super) fn is_terminal(&self) -> bool {
        !matches!(
            self,
            Self::Page {
                terminal: false,
                ..
            }
        )
    }

    pub(in crate::scan) fn claim(&mut self, remaining: u64, max_rows: usize) -> Portion<Self> {
        let Self::Page {
            array,
            offset,
            terminal,
        } = self
        else {
            return Portion::Whole;
        };
        if remaining > max_rows as u64 {
            let payload = Self::Page {
                array: array.clone(),
                offset: *offset,
                terminal: false,
            };
            *offset += max_rows;
            Portion::Prefix {
                payload,
                rows: max_rows as u64,
            }
        } else if *terminal {
            Portion::Whole
        } else {
            Portion::EndPage
        }
    }
}

#[derive(Debug, Default)]
struct PendingOutputSegment {
    current: OutputSegment,
    next_index: usize,
    // Slice the batch as each segment becomes visible. Even a morsel
    // spanning millions of segments takes one slot in the order buffer.
    tail: Option<BatchRemainder>,
}

#[derive(Debug)]
struct BatchRemainder {
    selection_bytes: usize,
    array: ArrayRef,
    offset: usize,
    cuts: std::iter::Peekable<SelectedSegments>,
}

/// Shared by all workers draining one ordered buffer. Only the current segment
/// needs storage. Its fragments leave the reorder budget as the frontier moves,
/// so a segment larger than the ceiling can still make progress.
#[derive(Debug)]
pub(in crate::scan) struct OutputSegmentBuffer {
    delivery_row_ends: Arc<[u64]>,
    // None after cancellation.
    pending: Mutex<Option<PendingOutputSegment>>,
    reverse: bool,
}

#[derive(Debug, Default)]
struct OutputSegment {
    range: Range<u64>,
    chunks: SmallVec<[ArrayRef; 1]>,
}

enum SegmentPoll {
    Complete(OutputSegment),
    Blocked(Waiter),
    Done,
}

impl OutputSegmentBuffer {
    /// The builder validates strictly increasing ends covering the scan.
    pub(in crate::scan) fn new(delivery_row_ends: Arc<[u64]>, reverse: bool) -> Self {
        Self {
            delivery_row_ends,
            pending: Mutex::new(Some(PendingOutputSegment::default())),
            reverse,
        }
    }

    pub(in crate::scan) fn delivery_row_ends(&self) -> &Arc<[u64]> {
        &self.delivery_row_ends
    }

    /// Called together with OrderBuffer::cancel, which wakes parked workers.
    pub(in crate::scan) fn cancel(&self) {
        let pending = self.pending.lock().take();
        drop(pending);
    }

    pub(in crate::scan) fn pop_next(
        &self,
        buffer: &OrderBuffer<OrderedBatch>,
    ) -> VortexResult<OrderedStep<ArrayRef>> {
        loop {
            let mut wake = false;
            let result = self.drain(buffer, &mut wake);
            // Wakers may synchronously poll this same delivery. Release both
            // locks first, even on an invalid fragment or a partial drain.
            if wake {
                buffer.notify_progress();
            }
            match result? {
                SegmentPoll::Complete(segment) => return segment.into_step(),
                // Our notification invalidated this waiter. Recheck the
                // frontier and arm a fresh waiter under the buffer lock.
                SegmentPoll::Blocked(_) if wake => continue,
                SegmentPoll::Blocked(waiter) => return Ok(OrderedStep::Blocked(waiter)),
                SegmentPoll::Done => return Ok(OrderedStep::Done),
            }
        }
    }

    pub(in crate::scan) fn buffered_bytes(&self) -> usize {
        let guard = self.pending.lock();
        let Some(pending) = guard.as_ref() else {
            return 0;
        };
        let tail = pending.tail.as_ref().map_or(0, |t| {
            t.array.byte_weight().saturating_add(t.selection_bytes)
        });
        pending
            .current
            .chunks
            .iter()
            .fold(tail, |n, chunk| n.saturating_add(chunk.byte_weight()))
    }

    pub(in crate::scan) fn has_pending(&self) -> bool {
        self.pending
            .lock()
            .as_ref()
            .is_some_and(|p| p.tail.is_some() || !p.current.chunks.is_empty())
    }

    fn drain(
        &self,
        buffer: &OrderBuffer<OrderedBatch>,
        wake: &mut bool,
    ) -> VortexResult<SegmentPoll> {
        let mut guard = self.pending.lock();
        let Some(PendingOutputSegment {
            current,
            tail,
            next_index,
        }) = guard.as_mut()
        else {
            return Ok(SegmentPoll::Done);
        };
        loop {
            let boundary = (!current.chunks.is_empty()).then_some(current.range.end);
            let (range, array) = if let Some(cursor) = tail {
                let Some((span, count)) = cursor.cuts.peek() else {
                    vortex_bail!("segment selection exhausted before its projected rows");
                };
                if boundary.is_some_and(|end| span.start >= end) {
                    return Ok(SegmentPoll::Complete(mem::take(current)));
                }
                let end = cursor.offset + usize::try_from(*count)?;
                let array = cursor.array.slice(cursor.offset..end)?;
                let range = span.clone();
                cursor.offset = end;
                cursor.cuts.next();
                if end == cursor.array.len() {
                    *tail = None;
                }
                (range, array)
            } else {
                match buffer.pop_before(boundary, wake) {
                    None => return Ok(SegmentPoll::Complete(mem::take(current))),
                    Some(OrderedStep::Blocked(waiter)) => return Ok(SegmentPoll::Blocked(waiter)),
                    Some(OrderedStep::Done) => return Ok(SegmentPoll::Done),
                    Some(OrderedStep::Batch {
                        delivery_row_range: range,
                        payload,
                        ..
                    }) => match payload {
                        OrderedBatch::Page { .. } => {
                            vortex_bail!("UNNEST cannot deliver physical segments")
                        }
                        OrderedBatch::Whole(array) => (range, array),
                        OrderedBatch::Selected(array, rows) => {
                            if rows.checked_row_count_within(range.end - range.start)
                                != Some(array.len() as u64)
                            {
                                vortex_bail!("segment selection does not match projected rows");
                            }
                            *tail = Some(BatchRemainder {
                                selection_bytes: rows.selection_bytes(),
                                array,
                                offset: 0,
                                cuts: rows
                                    .into_selected_segments(
                                        range,
                                        Arc::clone(&self.delivery_row_ends),
                                        self.reverse,
                                    )
                                    .peekable(),
                            });
                            continue;
                        }
                    },
                }
            };
            if current.chunks.is_empty() {
                // Adjacent segments advance in constant time. Only gaps
                // require a search through the remaining boundaries.
                let index = if self
                    .delivery_row_ends
                    .get(*next_index)
                    .is_some_and(|&end| end <= range.start)
                {
                    *next_index
                        + self.delivery_row_ends[*next_index..]
                            .partition_point(|&end| end <= range.start)
                } else {
                    *next_index
                };
                *next_index = index + 1;
                let Some(&end) = self.delivery_row_ends.get(index) else {
                    vortex_bail!("batch {range:?} outside the delivery segments");
                };
                let start = if index == 0 {
                    0
                } else {
                    self.delivery_row_ends[index - 1]
                };
                current.range = start..end;
            }
            if range.end > current.range.end {
                vortex_bail!(
                    "batch {range:?} crosses delivery segment {:?}",
                    current.range
                );
            }
            current.chunks.push(array);
            if range.end == current.range.end {
                return Ok(SegmentPoll::Complete(mem::take(current)));
            }
        }
    }
}

impl OutputSegment {
    fn into_step(mut self) -> VortexResult<OrderedStep<ArrayRef>> {
        let payload = if self.chunks.len() == 1 {
            self.chunks.pop().unwrap_or_else(|| unreachable!())
        } else {
            let dtype = self.chunks[0].dtype().clone();
            ChunkedArray::try_new(self.chunks.into_vec(), dtype)?.into_array()
        };
        let emitted_rows = payload.len() as u64;
        Ok(OrderedStep::Batch {
            delivery_row_range: self.range,
            emitted_rows,
            row_limit_take: emitted_rows,
            payload,
        })
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests;
