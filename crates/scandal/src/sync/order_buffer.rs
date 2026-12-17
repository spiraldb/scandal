//! Interval `OrderBuffer`, `ByteWeighted`, RAII `OrderedSpanCompletion`, and contiguous `RowLimit` (`R2`, `R20`, `S0`).

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Arc;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[cfg(not(all(loom, feature = "loom")))]
use parking_lot::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::Arc;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use std::collections::BTreeMap;
use std::fmt;
use std::mem::{self, size_of};
use std::ops::Range;
#[cfg(all(loom, feature = "loom"))]
use std::sync::PoisonError;

use bytes::Bytes;
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;

use super::waiter::{WaitQueue, Waiter};

/// Computes the in-memory byte footprint of a batch payload buffered inside [`OrderBuffer`].
pub trait ByteWeighted {
    /// Returns the in-memory byte weight of `self`.
    fn byte_weight(&self) -> usize;
}

impl ByteWeighted for ArrayRef {
    #[inline]
    fn byte_weight(&self) -> usize {
        usize::try_from(self.nbytes()).unwrap_or(usize::MAX)
    }
}

impl ByteWeighted for ByteBuffer {
    #[inline]
    fn byte_weight(&self) -> usize {
        self.len()
    }
}

impl ByteWeighted for Bytes {
    #[inline]
    fn byte_weight(&self) -> usize {
        self.len()
    }
}

impl ByteWeighted for Vec<u8> {
    #[inline]
    fn byte_weight(&self) -> usize {
        self.len()
    }
}

impl ByteWeighted for &[u8] {
    #[inline]
    fn byte_weight(&self) -> usize {
        self.len()
    }
}

impl ByteWeighted for String {
    #[inline]
    fn byte_weight(&self) -> usize {
        self.len()
    }
}

impl ByteWeighted for &str {
    #[inline]
    fn byte_weight(&self) -> usize {
        self.len()
    }
}

impl<T: ByteWeighted + ?Sized> ByteWeighted for Arc<T> {
    #[inline]
    fn byte_weight(&self) -> usize {
        (**self).byte_weight()
    }
}

impl<T: ByteWeighted + ?Sized> ByteWeighted for Box<T> {
    #[inline]
    fn byte_weight(&self) -> usize {
        (**self).byte_weight()
    }
}

macro_rules! impl_scalar_byte_weighted {
    ($($ty:ty),* $(,)?) => {
        $(
            impl ByteWeighted for $ty {
                #[inline]
                fn byte_weight(&self) -> usize {
                    size_of::<Self>()
                }
            }
        )*
    };
}

impl_scalar_byte_weighted!(
    (),
    bool,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
);

/// Delivery entry committed for a contiguous logical row span `Range<u64>`.
#[derive(Debug, PartialEq, Eq)]
pub enum OrderedSpan<T> {
    /// Span pruned in 0 I/O, skipped after `LIMIT`, or aborted via RAII [`OrderedSpanCompletion::drop`].
    Empty(Range<u64>),
    /// Materialized batch covering `delivery_row_range` with `emitted_rows` surviving post-filter rows.
    Batch {
        delivery_row_range: Range<u64>,
        emitted_rows: u64,
        byte_weight: usize,
        payload: T,
    },
}

impl<T> OrderedSpan<T> {
    /// Logical pre-filter row range covered by this entry.
    #[must_use]
    pub fn delivery_row_range(&self) -> Range<u64> {
        match self {
            Self::Empty(delivery_row_range)
            | Self::Batch {
                delivery_row_range, ..
            } => delivery_row_range.clone(),
        }
    }
}

/// A page stays in its existing entry until its final slice leaves.
/// Only the end of the last page retires the physical interval.
pub(crate) enum Portion<T> {
    Prefix { payload: T, rows: u64 },
    EndPage,
    Whole,
}

/// Result of popping the next contiguous ordered batch from [`OrderBuffer`].
#[derive(Debug)]
pub enum OrderedStep<T> {
    /// Contiguous batch ready at the frontier (`row_limit_take` caps rows when `LIMIT` finishes mid-batch).
    Batch {
        delivery_row_range: Range<u64>,
        emitted_rows: u64,
        row_limit_take: u64,
        payload: T,
    },
    /// Next contiguous row range has not arrived yet; wake on `Waiter`.
    Blocked(Waiter),
    /// Entire `[0..total_rows)` scan completed or `RowLimit` strictly reached `0` at `next_delivery_row`.
    Done,
}

/// Contiguous row-limit tracker (`R2`, `S8`).
///
/// Exposes an advisory atomic `delivery_cutoff_row_hint` so out-of-order workers can prune spans
/// cleanly past a known dense prefix, while strict `remaining_limit` decrements happen **only**
/// inside [`OrderBuffer`] as `next_delivery_row` advances contiguously.
#[derive(Debug)]
pub struct RowLimit {
    delivery_cutoff_row_hint: AtomicU64,
    initial_limit: Option<u64>,
}

impl RowLimit {
    /// Unlimited row scan (`delivery_cutoff_row_hint == u64::MAX`).
    #[must_use]
    pub fn unlimited() -> Self {
        Self {
            delivery_cutoff_row_hint: AtomicU64::new(u64::MAX),
            initial_limit: None,
        }
    }

    /// Bounded `LIMIT n` scan.
    #[must_use]
    pub fn bounded(limit: u64) -> Self {
        let init_cutoff = if limit == 0 { 0 } else { u64::MAX };
        Self {
            delivery_cutoff_row_hint: AtomicU64::new(init_cutoff),
            initial_limit: Some(limit),
        }
    }

    /// Returns the configured initial limit, if any.
    #[must_use]
    pub fn initial_limit(&self) -> Option<u64> {
        self.initial_limit
    }

    /// Advisory upper ordinal cutoff: any span with `delivery_row_range.start >= delivery_cutoff_row_hint()` is
    /// guaranteed never to be needed by `RowOrdered` output and can immediately drop its `OrderedSpanCompletion`.
    #[must_use]
    pub fn delivery_cutoff_row_hint(&self) -> u64 {
        self.delivery_cutoff_row_hint.load(Ordering::Acquire)
    }

    /// Tightens `delivery_cutoff_row_hint` monotonically downward (`fetch_min`).
    pub fn tighten_cutoff(&self, candidate_row: u64) {
        let mut cur = self.delivery_cutoff_row_hint.load(Ordering::Acquire);
        while candidate_row < cur {
            match self.delivery_cutoff_row_hint.compare_exchange_weak(
                cur,
                candidate_row,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

struct OrderBufferState<T> {
    next_delivery_row: u64,
    total_rows: u64,
    remaining_limit: Option<u64>,
    ready: BTreeMap<u64, OrderedSpan<T>>,
    // Speculative contiguous coverage, in delivery coordinates. Strict EOF
    // must still check whether earlier parents have more pages.
    covered_end: u64,
    covered_rows: u64,
    buffered_bytes: usize,
    exhausted: bool,
}

impl<T> OrderBufferState<T> {
    /// The head owns LIMIT, including when a single physical interval
    /// produces several pages. Drop any displaced buffers after unlocking.
    fn take_rows(
        &mut self,
        rows: u64,
        limit: &RowLimit,
        tail: &mut BTreeMap<u64, OrderedSpan<T>>,
    ) -> u64 {
        let Some(remaining) = &mut self.remaining_limit else {
            return rows;
        };
        let take = (*remaining).min(rows);
        *remaining -= take;
        self.covered_rows = self.covered_rows.saturating_sub(take);
        if *remaining == 0 {
            self.exhausted = true;
            *tail = mem::take(&mut self.ready);
            self.buffered_bytes = 0;
            limit.tighten_cutoff(self.next_delivery_row);
        }
        take
    }

    /// A stalled pioneer can be followed by arbitrarily many pruned
    /// children. Store one interval per gap between actual payloads.
    fn queue(&mut self, span: OrderedSpan<T>) {
        let OrderedSpan::Empty(mut gap) = span else {
            self.ready.insert(span.delivery_row_range().start, span);
            return;
        };
        // Commits do not overlap. At most one adjacent gap on either
        // side can touch this interval, even in reverse delivery.
        if let Some(OrderedSpan::Empty(right)) = self.ready.get(&gap.end) {
            let end = right.end;
            self.ready.remove(&gap.end);
            gap.end = end;
        }
        if let Some((_, OrderedSpan::Empty(left))) = self.ready.range_mut(..gap.start).next_back()
            && left.end == gap.start
        {
            left.end = gap.end;
        } else {
            self.ready.insert(gap.start, OrderedSpan::Empty(gap));
        }
    }
}

struct OrderBufferInner<T> {
    state: Mutex<OrderBufferState<T>>,
    limit: RowLimit,
    queue: WaitQueue,
    reorder_ceiling_bytes: AtomicUsize,
    next_delivery_row: AtomicU64,
    buffered_bytes: AtomicUsize,
    exhausted: AtomicBool,
}

impl<T> OrderBufferInner<T> {
    fn sync_mirrors(&self, state: &OrderBufferState<T>) {
        self.next_delivery_row
            .store(state.next_delivery_row, Ordering::Release);
        self.buffered_bytes
            .store(state.buffered_bytes, Ordering::Release);
        self.exhausted.store(state.exhausted, Ordering::Release);
    }
}

/// Interval-keyed reorder buffer for `ScanOrder::RowOrdered` (`R2`, `R20`, `S0`).
///
/// Keyed by non-overlapping `Range<u64>` start ordinals so out-of-order lazy expansions,
/// `Cursor` bisections, and 0-row pruned morsels seamlessly advance `next_delivery_row` without
/// dense sequence counter gaps. Enforces a configurable non-Pioneer `reorder_ceiling_bytes`
/// backpressure gate while always admitting the Pioneer (`delivery_row_start <= next_delivery_row`) for
/// deadlock freedom.
pub struct OrderBuffer<T: ByteWeighted> {
    inner: Arc<OrderBufferInner<T>>,
}

impl<T: ByteWeighted> fmt::Debug for OrderBuffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderBuffer")
            .field("next_delivery_row", &self.next_delivery_row())
            .field("reorder_ceiling_bytes", &self.reorder_ceiling_bytes())
            .finish_non_exhaustive()
    }
}

impl<T: ByteWeighted> Clone for OrderBuffer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: ByteWeighted> OrderBuffer<T> {
    /// Default non-Pioneer out-of-order byte ceiling (`128 MiB`).
    pub const DEFAULT_REORDER_CEILING_BYTES: usize = 128 * 1024 * 1024;

    /// Creates an `OrderBuffer` spanning `[0..total_rows)` with optional `limit`.
    #[must_use]
    pub fn new(total_rows: u64, limit: Option<u64>) -> Self {
        let exhausted = total_rows == 0 || limit == Some(0);
        let row_limit = match limit {
            Some(n) => RowLimit::bounded(n),
            None => RowLimit::unlimited(),
        };
        Self {
            inner: Arc::new(OrderBufferInner {
                state: Mutex::new(OrderBufferState {
                    next_delivery_row: 0,
                    total_rows,
                    remaining_limit: limit,
                    ready: BTreeMap::new(),
                    covered_end: 0,
                    covered_rows: 0,
                    buffered_bytes: 0,
                    exhausted,
                }),
                limit: row_limit,
                queue: WaitQueue::new(),
                reorder_ceiling_bytes: AtomicUsize::new(Self::DEFAULT_REORDER_CEILING_BYTES),
                next_delivery_row: AtomicU64::new(0),
                buffered_bytes: AtomicUsize::new(0),
                exhausted: AtomicBool::new(exhausted),
            }),
        }
    }

    /// Configures the non-Pioneer out-of-order byte ceiling (`reorder_ceiling_bytes`).
    #[must_use]
    pub fn with_reorder_ceiling_bytes(self, ceiling_bytes: usize) -> Self {
        self.inner
            .reorder_ceiling_bytes
            .store(ceiling_bytes, Ordering::Release);
        self
    }

    /// Updates the non-Pioneer out-of-order byte ceiling dynamically, waking parked producers if raised.
    pub fn set_reorder_ceiling_bytes(&self, ceiling_bytes: usize) {
        let prev = self
            .inner
            .reorder_ceiling_bytes
            .swap(ceiling_bytes, Ordering::AcqRel);
        if ceiling_bytes > prev {
            let _ = self.inner.queue.notify_all();
        }
    }

    /// Returns the configured non-Pioneer out-of-order byte ceiling.
    #[must_use]
    pub fn reorder_ceiling_bytes(&self) -> usize {
        self.inner.reorder_ceiling_bytes.load(Ordering::Acquire)
    }

    /// Accesses the shared [`RowLimit`] tracker.
    #[must_use]
    pub fn row_limit(&self) -> &RowLimit {
        &self.inner.limit
    }

    /// Returns the current contiguous `next_delivery_row` frontier.
    #[must_use]
    pub fn next_delivery_row(&self) -> u64 {
        self.inner.next_delivery_row.load(Ordering::Acquire)
    }

    /// Observe progress before testing admission so a concurrent prefix
    /// advance cannot be missed between a failed check and `pop_next`.
    pub(crate) fn progress_waiter(&self) -> Waiter {
        self.inner.queue.waiter()
    }

    /// A dense prefix could satisfy LIMIT by this exclusive row. Filtering
    /// and pruning move the horizon forward, so defer later runs without
    /// consuming their cursors or tightening the permanent cutoff.
    pub(crate) fn admit_child(&self, delivery_row_start: u64) -> Option<u64> {
        let guard = Self::lock_state(&self.inner.state);
        let expected = guard.next_delivery_row;
        if guard.exhausted
            || guard
                .remaining_limit
                .is_some_and(|remaining| delivery_row_start >= expected.saturating_add(remaining))
        {
            return None;
        }
        (delivery_row_start <= expected || guard.buffered_bytes < self.reorder_ceiling_bytes())
            .then_some(expected)
    }

    /// Committed spans that a worker can still drain, including gaps.
    pub(crate) fn queued_spans(&self) -> usize {
        Self::lock_state(&self.inner.state).ready.len()
    }

    /// Returns bytes currently buffered out-of-order inside `OrderBuffer`.
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes.load(Ordering::Acquire)
    }

    /// Lock-free relaxed read of the currently buffered decoded bytes.
    #[must_use]
    pub fn buffered_bytes_relaxed(&self) -> usize {
        self.inner.buffered_bytes.load(Ordering::Relaxed)
    }

    /// Returns `true` if `RowOrdered` delivery has finished (`next_delivery_row >= total_rows`,
    /// `LIMIT` satisfied, or [`Self::cancel`] called).
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.inner.exhausted.load(Ordering::Acquire)
    }

    /// Returns `true` if a span starting at `delivery_row_start` may currently be admitted under the
    /// non-Pioneer `reorder_ceiling_bytes` gate.
    ///
    /// The Pioneer (`delivery_row_start <= next_delivery_row`) is **always** admitted regardless of
    /// `buffered_bytes` to guarantee deadlock freedom.
    #[must_use]
    pub fn can_admit(&self, delivery_row_start: u64) -> bool {
        let ceiling = self.reorder_ceiling_bytes();
        self.inner.exhausted.load(Ordering::Acquire)
            || delivery_row_start <= self.inner.next_delivery_row.load(Ordering::Acquire)
            || self.inner.buffered_bytes.load(Ordering::Acquire) < ceiling
    }

    /// Checks whether a span starting at `delivery_row_start` can be admitted without exceeding
    /// `reorder_ceiling_bytes`.
    ///
    /// - Always returns `Ok(())` for the Pioneer (`delivery_row_start <= next_delivery_row`) or when the
    ///   buffer is already exhausted.
    /// - Returns `Err(waiter)` when `delivery_row_start > next_delivery_row` and
    ///   `buffered_bytes >= reorder_ceiling_bytes`; the returned epoch-checked [`Waiter`] fires as
    ///   soon as `pop_next()` drains bytes, advances `next_delivery_row`, or `cancel()` runs.
    pub fn try_admit(&self, delivery_row_start: u64) -> Result<(), Waiter> {
        let waiter = self.inner.queue.waiter();
        let ceiling = self.reorder_ceiling_bytes();
        let guard = Self::lock_state(&self.inner.state);
        if guard.exhausted
            || delivery_row_start <= guard.next_delivery_row
            || guard.buffered_bytes < ceiling
        {
            Ok(())
        } else {
            Err(waiter)
        }
    }

    /// Attempts to acquire a [`OrderedSpanCompletion`] for `delivery_row_range`, gating non-Pioneer spans behind
    /// `reorder_ceiling_bytes` while always admitting the Pioneer (`delivery_row_range.start <= next_delivery_row`).
    pub fn try_guard(
        &self,
        delivery_row_range: Range<u64>,
    ) -> Result<OrderedSpanCompletion<T>, Waiter> {
        self.try_admit(delivery_row_range.start)?;
        Ok(self.guard(delivery_row_range))
    }

    /// Cancels this `OrderBuffer`, immediately purging all buffered out-of-order batches outside
    /// the internal lock, resetting `buffered_bytes` to `0`, marking the buffer exhausted, and
    /// waking all parked consumers and producers.
    pub fn cancel(&self) {
        let dropped = {
            let mut guard = Self::lock_state(&self.inner.state);
            guard.exhausted = true;
            guard.buffered_bytes = 0;
            self.inner.limit.tighten_cutoff(guard.next_delivery_row);
            self.inner.sync_mirrors(&guard);
            mem::take(&mut guard.ready)
        };
        drop(dropped);
        let _ = self.inner.queue.notify_all();
    }

    /// Alias for [`Self::cancel`].
    pub fn clear(&self) {
        self.cancel();
    }

    /// Issues an RAII [`OrderedSpanCompletion`] owning `delivery_row_range`.
    ///
    /// Dropping the completion commits any remaining interval as empty so
    /// `RowOrdered` can advance even on early exit (`R2`, `R20`).
    #[must_use]
    pub fn guard(&self, delivery_row_range: Range<u64>) -> OrderedSpanCompletion<T> {
        OrderedSpanCompletion {
            order_buffer: Arc::clone(&self.inner),
            state: OrderedSpanState::Active(delivery_row_range),
        }
    }

    /// Advances contiguous `Empty` tombstones at `next_delivery_row` and pops the next `Batch`
    /// if available, strictly decrementing `remaining_limit` only at `next_delivery_row`.
    pub fn pop_next(&self) -> OrderedStep<T> {
        self.pop_with(|_, _| Portion::Whole)
    }

    // Only split the cursor here. Slicing and any array execution happen after unlocking.
    pub(crate) fn pop_with(&self, select: impl FnMut(&mut T, u64) -> Portion<T>) -> OrderedStep<T> {
        let mut wake = false;
        let step = self.pop_inner(None, &mut wake, select);
        if wake {
            self.notify_progress();
        }
        step.unwrap_or(OrderedStep::Done)
    }

    /// Stop before consuming a batch from the following segment. Empty spans may
    /// advance beyond the boundary. Return None once the frontier reaches it.
    /// The caller must notify progress after releasing any outer delivery lock.
    pub(crate) fn pop_before(&self, end: Option<u64>, wake: &mut bool) -> Option<OrderedStep<T>> {
        self.pop_inner(end, wake, |_, _| Portion::Whole)
    }

    fn pop_inner(
        &self,
        end: Option<u64>,
        wake: &mut bool,
        mut select: impl FnMut(&mut T, u64) -> Portion<T>,
    ) -> Option<OrderedStep<T>> {
        let mut dropped_tail: BTreeMap<u64, OrderedSpan<T>> = BTreeMap::new();
        let step = {
            let mut guard = Self::lock_state(&self.inner.state);
            let prev_expected = guard.next_delivery_row;
            let prev_bytes = guard.buffered_bytes;
            let prev_exhausted = guard.exhausted;

            let out = loop {
                if end.is_some_and(|end| guard.next_delivery_row >= end) {
                    break None;
                }

                if guard.exhausted || guard.next_delivery_row >= guard.total_rows {
                    guard.exhausted = true;
                    dropped_tail = mem::take(&mut guard.ready);
                    guard.buffered_bytes = 0;
                    break Some(OrderedStep::Done);
                }

                if guard.remaining_limit == Some(0) {
                    let cutoff = guard.next_delivery_row;
                    guard.exhausted = true;
                    dropped_tail = mem::take(&mut guard.ready);
                    guard.buffered_bytes = 0;
                    self.inner.limit.tighten_cutoff(cutoff);
                    break Some(OrderedStep::Done);
                }

                let expected = guard.next_delivery_row;
                let Some(mut entry) = guard.ready.first_entry().filter(|e| *e.key() <= expected)
                else {
                    break Some(OrderedStep::Blocked(self.inner.queue.waiter()));
                };

                let mut advance = true;
                if let OrderedSpan::Batch {
                    delivery_row_range,
                    payload,
                    emitted_rows,
                    ..
                } = entry.get_mut()
                {
                    match select(payload, *emitted_rows) {
                        Portion::Prefix { payload, rows } => {
                            debug_assert!(rows > 0 && rows < *emitted_rows);
                            *emitted_rows -= rows;
                            let delivery_row_range = delivery_row_range.clone();
                            let take = guard.take_rows(rows, &self.inner.limit, &mut dropped_tail);
                            break Some(OrderedStep::Batch {
                                delivery_row_range,
                                emitted_rows: rows,
                                row_limit_take: take,
                                payload,
                            });
                        }
                        Portion::EndPage => {
                            advance = false;
                            *wake = true;
                        }
                        Portion::Whole => {}
                    }
                }
                match entry.remove() {
                    OrderedSpan::Empty(delivery_row_range) => {
                        if delivery_row_range.end > guard.next_delivery_row {
                            guard.next_delivery_row = delivery_row_range.end;
                        }
                    }
                    OrderedSpan::Batch {
                        delivery_row_range,
                        emitted_rows,
                        byte_weight,
                        payload,
                    } => {
                        guard.buffered_bytes = guard.buffered_bytes.saturating_sub(byte_weight);
                        if delivery_row_range.end <= guard.next_delivery_row {
                            continue;
                        }
                        if advance {
                            guard.next_delivery_row = delivery_row_range.end;
                        } else {
                            // An unfinished page leaves a hole at the head.
                            guard.covered_end = guard.next_delivery_row;
                            guard.covered_rows = 0;
                        }

                        if emitted_rows == 0 {
                            continue;
                        }

                        let take =
                            guard.take_rows(emitted_rows, &self.inner.limit, &mut dropped_tail);

                        break Some(OrderedStep::Batch {
                            delivery_row_range,
                            emitted_rows,
                            row_limit_take: take,
                            payload,
                        });
                    }
                }
            };

            if guard.next_delivery_row != prev_expected
                || guard.buffered_bytes != prev_bytes
                || (guard.exhausted && !prev_exhausted)
            {
                self.inner.sync_mirrors(&guard);
                *wake = true;
            }
            out
        };

        drop(dropped_tail);
        step
    }

    /// Callers snapshot progress before polling. Every prefix advance
    /// and removal of a nonterminal page invalidates that snapshot.
    pub(crate) fn await_head(&self, row: u64, multiple_pages: bool) -> bool {
        let state = Self::lock_state(&self.inner.state);
        !state.exhausted
            && ((multiple_pages && row > state.next_delivery_row) || state.ready.contains_key(&row))
    }

    pub(crate) fn input_done(&self, terminal: impl Fn(&T) -> bool) -> bool {
        let state = Self::lock_state(&self.inner.state);
        state.exhausted
            || (state
                .remaining_limit
                .is_some_and(|n| state.covered_rows >= n)
                && Self::limit_covered(&state, terminal).is_some())
    }

    pub(crate) fn notify_progress(&self) {
        let _ = self.inner.queue.notify_all();
    }

    fn commit_span(inner: &OrderBufferInner<T>, span: OrderedSpan<T>, byte_weight: usize) {
        let delivery_row_range = span.delivery_row_range();
        if delivery_row_range.is_empty() {
            return;
        }

        let should_wake = {
            let mut guard = Self::lock_state(&inner.state);
            if guard.exhausted || delivery_row_range.end <= guard.next_delivery_row {
                false
            } else {
                // Fast-path advance contiguous Empty prefix immediately without map allocation!
                if let OrderedSpan::Empty(empty_range) = &span
                    && empty_range.start <= guard.next_delivery_row
                {
                    let state = &mut *guard;
                    state.next_delivery_row = empty_range.end;
                    while let Some(entry) = state.ready.first_entry() {
                        if *entry.key() > state.next_delivery_row {
                            break;
                        }
                        if let OrderedSpan::Empty(chained) = entry.get() {
                            let end = chained.end;
                            let _ = entry.remove();
                            if end > state.next_delivery_row {
                                state.next_delivery_row = end;
                            }
                        } else {
                            break;
                        }
                    }
                    Self::extend_prefix(&mut guard, &inner.limit);
                    // Even below the byte ceiling an advance can unlock
                    // a expansion permit, a page continuation or a segment.
                    inner.sync_mirrors(&guard);
                    true
                } else {
                    let touches_frontier = delivery_row_range.start <= guard.next_delivery_row;
                    guard.buffered_bytes = guard.buffered_bytes.saturating_add(byte_weight);
                    guard.queue(span);
                    // Opportunistically compute speculative cutoff when queued batches from
                    // next_delivery_row already satisfy remaining_limit.
                    let wake = Self::extend_prefix(&mut guard, &inner.limit) || touches_frontier;
                    inner.sync_mirrors(&guard);
                    wake
                }
            }
        };

        if should_wake {
            let _ = inner.queue.notify_all();
        }
    }

    // Only cross newly connected spans. Once the prefix covers LIMIT, no
    // later sibling can tighten it until the head changes.
    fn extend_prefix(state: &mut OrderBufferState<T>, limit: &RowLimit) -> bool {
        let Some(remaining) = state.remaining_limit else {
            return false;
        };
        if state.covered_rows >= remaining {
            return false;
        }
        state.covered_end = state.covered_end.max(state.next_delivery_row);
        // A new empty range can have coalesced with the previous last gap.
        if let Some((_, OrderedSpan::Empty(gap))) =
            state.ready.range(..state.covered_end).next_back()
        {
            state.covered_end = state.covered_end.max(gap.end);
        }
        while let Some(span) = state.ready.get(&state.covered_end) {
            state.covered_end = span.delivery_row_range().end;
            if let OrderedSpan::Batch { emitted_rows, .. } = span {
                state.covered_rows = state.covered_rows.saturating_add(*emitted_rows);
                if state.covered_rows >= remaining {
                    limit.tighten_cutoff(state.covered_end);
                    return true;
                }
            }
        }
        false
    }

    // Strict input closure requires a contiguous deliverable prefix.
    // No sibling may fill the hole left by an unfinished parent.
    fn limit_covered(state: &OrderBufferState<T>, terminal: impl Fn(&T) -> bool) -> Option<u64> {
        let mut remaining = state.remaining_limit?;
        let mut cursor = state.next_delivery_row;
        for (&start, span) in &state.ready {
            if start != cursor {
                return None;
            }
            cursor = span.delivery_row_range().end;
            if let OrderedSpan::Batch {
                emitted_rows,
                payload,
                ..
            } = span
            {
                if *emitted_rows >= remaining {
                    return Some(cursor);
                }
                if !terminal(payload) {
                    return None;
                }
                remaining -= *emitted_rows;
            }
        }
        None
    }

    #[cfg(all(loom, feature = "loom"))]
    fn lock_state(
        state: &Mutex<OrderBufferState<T>>,
    ) -> loom::sync::MutexGuard<'_, OrderBufferState<T>> {
        state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(not(all(loom, feature = "loom")))]
    fn lock_state(
        state: &Mutex<OrderBufferState<T>>,
    ) -> parking_lot::MutexGuard<'_, OrderBufferState<T>> {
        state.lock()
    }
}

/// Explicit state enum for [`OrderedSpanCompletion`] (`AGENTS.md` #3 — zero loose `bool` + `Option` combos).
#[derive(Debug)]
enum OrderedSpanState {
    Active(Range<u64>),
    Committed,
}

/// Obligation to retire a logical row interval in [`OrderBuffer`].
///
/// Supports bisection (`split_off`), sub-morsel emission (`advance_batch`), terminal batch
/// emission (`emit_batch`), and automatic `Empty(Range<u64>)` tombstone emission on prune,
/// error unwind, or worker drop (`R2`, `R20`).
pub struct OrderedSpanCompletion<T: ByteWeighted> {
    order_buffer: Arc<OrderBufferInner<T>>,
    state: OrderedSpanState,
}

impl<T: ByteWeighted> fmt::Debug for OrderedSpanCompletion<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderedSpanCompletion")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl<T: ByteWeighted> OrderedSpanCompletion<T> {
    /// Returns the remaining uncommitted logical row range.
    #[must_use]
    pub fn delivery_row_range(&self) -> Range<u64> {
        match &self.state {
            OrderedSpanState::Active(r) => r.clone(),
            OrderedSpanState::Committed => 0..0,
        }
    }

    /// Splits `[mid..end)` off into a sibling `OrderedSpanCompletion` (e.g., on `Cursor::try_bisect` steal),
    /// shrinking `self` to `[start..mid)`. Returns `None` if `mid` is not strictly inside `self.delivery_row_range()`.
    pub fn split_off(&mut self, mid: u64) -> Option<Self> {
        match &mut self.state {
            OrderedSpanState::Active(delivery_row_range)
                if mid > delivery_row_range.start && mid < delivery_row_range.end =>
            {
                let tail = mid..delivery_row_range.end;
                delivery_row_range.end = mid;
                Some(Self {
                    order_buffer: Arc::clone(&self.order_buffer),
                    state: OrderedSpanState::Active(tail),
                })
            }
            _ => None,
        }
    }

    /// Emits a sub-slice `[delivery_row_range.start..sub_end)` batch using `payload.byte_weight()` and advances
    /// `self` to `[sub_end..delivery_row_range.end)`.
    pub fn advance(&mut self, sub_end: u64, emitted_rows: u64, payload: T) {
        self.advance_batch(sub_end, emitted_rows, payload, 0);
    }

    /// Emits a sub-slice `[delivery_row_range.start..sub_end)` batch (computing byte weight via
    /// `payload.byte_weight().max(byte_weight)`) and advances `self` to `[sub_end..delivery_row_range.end)`.
    pub fn advance_batch(
        &mut self,
        sub_end: u64,
        emitted_rows: u64,
        payload: T,
        byte_weight: usize,
    ) {
        let sub_range = match &mut self.state {
            OrderedSpanState::Active(delivery_row_range)
                if sub_end > delivery_row_range.start && sub_end <= delivery_row_range.end =>
            {
                let emitted_range = delivery_row_range.start..sub_end;
                if sub_end == delivery_row_range.end {
                    self.state = OrderedSpanState::Committed;
                } else {
                    delivery_row_range.start = sub_end;
                }
                emitted_range
            }
            _ => return,
        };
        let actual_weight = payload.byte_weight().max(byte_weight);
        OrderBuffer::commit_span(
            &self.order_buffer,
            OrderedSpan::Batch {
                delivery_row_range: sub_range,
                emitted_rows,
                byte_weight: actual_weight,
                payload,
            },
            actual_weight,
        );
    }

    /// Emits a batch covering the entire remaining `Range<u64>` owned by this guard, weighting via
    /// [`ByteWeighted::byte_weight`].
    pub fn emit(self, emitted_rows: u64, payload: T) {
        self.emit_batch(emitted_rows, payload, 0);
    }

    /// Emits a batch covering the entire remaining `Range<u64>` owned by this guard (computing byte
    /// weight automatically via `payload.byte_weight().max(byte_weight)`).
    pub fn emit_batch(mut self, emitted_rows: u64, payload: T, byte_weight: usize) {
        let delivery_row_range = match mem::replace(&mut self.state, OrderedSpanState::Committed) {
            OrderedSpanState::Active(r) => r,
            OrderedSpanState::Committed => return,
        };
        let actual_weight = payload.byte_weight().max(byte_weight);
        OrderBuffer::commit_span(
            &self.order_buffer,
            OrderedSpan::Batch {
                delivery_row_range,
                emitted_rows,
                byte_weight: actual_weight,
                payload,
            },
            actual_weight,
        );
    }

    /// Explicitly marks the remaining range as `Empty(Range<u64>)` (equivalent to dropping the guard).
    pub fn emit_empty(mut self) {
        if let OrderedSpanState::Active(delivery_row_range) =
            mem::replace(&mut self.state, OrderedSpanState::Committed)
        {
            OrderBuffer::commit_span(
                &self.order_buffer,
                OrderedSpan::Empty(delivery_row_range),
                0,
            );
        }
    }
}

impl<T: ByteWeighted> Drop for OrderedSpanCompletion<T> {
    fn drop(&mut self) {
        if let OrderedSpanState::Active(delivery_row_range) =
            mem::replace(&mut self.state, OrderedSpanState::Committed)
        {
            OrderBuffer::commit_span(
                &self.order_buffer,
                OrderedSpan::Empty(delivery_row_range),
                0,
            );
        }
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests {
    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;

    use super::{OrderBuffer, OrderedStep};

    #[test]
    fn closing_a_limit_gap_behind_the_head_wakes_progress() {
        let buf = OrderBuffer::new(60, Some(3));
        buf.guard(0..10).emit(1, "a");
        buf.guard(40..50).emit(2, "b");
        buf.guard(10..20).emit_empty();
        buf.guard(30..40).emit_empty();
        let waiter = buf.progress_waiter();
        assert!(!buf.input_done(|_| true));
        buf.guard(20..30).emit_empty();
        assert!(waiter.has_advanced());
        assert_eq!(buf.row_limit().delivery_cutoff_row_hint(), 50);
        assert!(buf.input_done(|_| true));
        assert!(!buf.input_done(|_| false));
    }

    #[test]
    fn paged_waiters_rearm_after_each_empty_advance() {
        let buf: OrderBuffer<&'static str> = OrderBuffer::new(12, None);
        let first = buf.progress_waiter();
        assert!(buf.await_head(8, true));
        assert!(buf.await_head(4, true));
        buf.guard(0..2).emit_empty();
        assert!(first.has_advanced());
        assert!(buf.await_head(4, true));
        let first = buf.progress_waiter();
        buf.guard(2..4).emit_empty();
        assert!(first.has_advanced());
        let next = buf.progress_waiter();
        assert!(!buf.await_head(4, true));
        assert!(buf.await_head(8, true));
        buf.guard(4..8).emit_empty();
        assert!(next.has_advanced());
        assert!(!buf.await_head(8, true));
    }

    #[test]
    fn empty_suffixes_cost_one_gap_and_preserve_limit_and_wakeup() {
        let buf: OrderBuffer<&'static str> = OrderBuffer::new(4097, Some(2));
        let OrderedStep::Blocked(waiter) = buf.pop_next() else {
            panic!("no prefix yet")
        };
        buf.guard(4095..4096).emit_batch(1, "second", 16);
        for i in (2049..4095).rev().chain(1..2048) {
            drop(buf.guard(i..i + 1));
        }
        assert_eq!(buf.queued_spans(), 3);
        assert_eq!(buf.buffered_bytes(), 16);
        buf.guard(0..1).emit_batch(1, "first", 8);
        assert!(waiter.has_advanced());
        assert_eq!(buf.row_limit().delivery_cutoff_row_hint(), u64::MAX);
        drop(buf.guard(2048..2049));
        assert_eq!(buf.queued_spans(), 3);
        assert_eq!(buf.row_limit().delivery_cutoff_row_hint(), 4096);
        for expected in ["first", "second"] {
            assert!(matches!(buf.pop_next(),OrderedStep::Batch{payload,..} if payload==expected));
        }
        assert!(matches!(buf.pop_next(), OrderedStep::Done));
        assert_eq!((buf.queued_spans(), buf.buffered_bytes()), (0, 0));
    }

    #[test]
    fn out_of_order_splits_pruned_drops_and_strict_row_limit() {
        let buf: OrderBuffer<&'static str> = OrderBuffer::new(1_000, Some(25));

        let mut g0 = buf.guard(0..400);
        let g1 = g0.split_off(200).unwrap_or_else(|| unreachable!());
        let g2 = buf.guard(400..700);
        let g3 = buf.guard(700..1_000);

        // Out-of-order completion: g3 (700..1000) finishes first with 50 rows — MUST NOT decrement limit yet!
        g3.emit_batch(50, "tail", 1024);
        assert!(matches!(buf.pop_next(), OrderedStep::Blocked(_)));
        assert_eq!(buf.row_limit().delivery_cutoff_row_hint(), u64::MAX);

        // g1 (200..400) finishes with 20 rows, g2 (400..700) finishes with 15 rows.
        g1.emit_batch(20, "mid1", 512);
        g2.emit_batch(15, "mid2", 512);
        assert!(matches!(buf.pop_next(), OrderedStep::Blocked(_)));

        // g0 (0..200) is pruned in 0 I/O and simply dropped -> RAII OrderedSpanCompletion emits Empty(0..200)!
        drop(g0);

        // Now [0..200) Empty + [200..400) (20 rows) + [400..700) (15 rows >= remaining 5) unlocks!
        match buf.pop_next() {
            OrderedStep::Batch {
                delivery_row_range,
                emitted_rows,
                row_limit_take,
                payload,
            } => {
                assert_eq!(delivery_row_range, 200..400);
                assert_eq!(emitted_rows, 20);
                assert_eq!(row_limit_take, 20);
                assert_eq!(payload, "mid1");
            }
            other => unreachable!("expected mid1, got {other:?}"),
        }

        match buf.pop_next() {
            OrderedStep::Batch {
                delivery_row_range,
                emitted_rows,
                row_limit_take,
                payload,
            } => {
                assert_eq!(delivery_row_range, 400..700);
                assert_eq!(emitted_rows, 15);
                assert_eq!(row_limit_take, 5); // Strict contiguous cap: 25 - 20 = 5!
                assert_eq!(payload, "mid2");
            }
            other => unreachable!("expected mid2, got {other:?}"),
        }

        // Limit strictly satisfied at row 700 -> Done, delivery_cutoff_row_hint == 700, tail discarded!
        assert!(matches!(buf.pop_next(), OrderedStep::Done));
        assert_eq!(buf.row_limit().delivery_cutoff_row_hint(), 700);
    }

    #[test]
    fn byte_weighted_array_ref_accounts_real_nbytes_with_zero_hint() {
        let buf = OrderBuffer::new(200, None);
        let arr = PrimitiveArray::from_iter(0_i64..128).into_array();
        let expected_bytes = usize::try_from(arr.nbytes()).unwrap_or(0);
        assert!(expected_bytes >= 1024);

        // Out-of-order span [100..200) passes `0` byte_weight hint -> `ByteWeighted` still records `arr.nbytes()`.
        buf.guard(100..200).emit_batch(128, arr, 0);
        assert_eq!(buf.buffered_bytes(), expected_bytes);

        drop(buf.guard(0..100));
        assert!(matches!(buf.pop_next(), OrderedStep::Batch { .. }));
        assert_eq!(buf.buffered_bytes(), 0);
    }

    #[test]
    fn non_pioneer_ceiling_gates_future_spans_admits_pioneer_and_cancel_purges() {
        let buf: OrderBuffer<Vec<u8>> =
            OrderBuffer::new(400, None).with_reorder_ceiling_bytes(1024);

        // Non-pioneer [100..200) buffers 1024 bytes, reaching ceiling.
        buf.guard(100..200).emit(100, vec![0xAB; 1024]);
        assert_eq!(buf.buffered_bytes(), 1024);

        // Subsequent non-Pioneer [200..300) is gated with a Waiter, while Pioneer [0..100) is ALWAYS admitted!
        let parked_waiter = buf
            .try_admit(200)
            .expect_err("non-pioneer must block at reorder ceiling");
        assert!(!parked_waiter.has_advanced());
        assert!(buf.can_admit(0));
        let g_pioneer = buf
            .try_guard(0..100)
            .expect("pioneer must always be admitted");

        // Prune Pioneer [0..100) and pop [100..200) -> buffered_bytes drops to 0 and parked_waiter wakes!
        drop(g_pioneer);
        assert!(matches!(buf.pop_next(), OrderedStep::Batch { .. }));
        assert_eq!(buf.buffered_bytes(), 0);
        assert_eq!(buf.buffered_bytes_relaxed(), 0);
        assert!(parked_waiter.has_advanced());
        assert!(buf.try_admit(200).is_ok());

        // Buffer [300..400) to hit ceiling again, park [250..300), then cancel() -> purges & wakes!
        buf.guard(300..400).emit(100, vec![0xCD; 2048]);
        assert_eq!(buf.buffered_bytes(), 2048);
        assert_eq!(buf.buffered_bytes_relaxed(), 2048);
        let cancel_waiter = buf
            .try_admit(250)
            .expect_err("non-pioneer at 250 must block");
        buf.cancel();
        assert_eq!(buf.buffered_bytes(), 0);
        assert_eq!(buf.buffered_bytes_relaxed(), 0);
        assert!(buf.is_done());
        assert!(cancel_waiter.has_advanced());
        assert!(matches!(buf.pop_next(), OrderedStep::Done));
    }
}
