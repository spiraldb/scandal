//! Interval `OrderBuffer`, RAII `SpanGuard`, and contiguous `RowLimit` (`R2`, `R20`, `S0`).

#[cfg(feature = "loom")]
use loom::sync::Arc;
#[cfg(feature = "loom")]
use loom::sync::Mutex;
#[cfg(feature = "loom")]
use loom::sync::atomic::{AtomicU64, Ordering};

#[cfg(not(feature = "loom"))]
use parking_lot::Mutex;
#[cfg(not(feature = "loom"))]
use std::sync::Arc;
#[cfg(not(feature = "loom"))]
use std::sync::atomic::{AtomicU64, Ordering};

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

use super::waiter::{WaitQueue, Waiter};

/// Delivery entry committed for a contiguous logical row span `Range<u64>`.
#[derive(Debug, PartialEq, Eq)]
pub enum OrderedSpan<T> {
    /// Span pruned in 0 I/O, skipped after `LIMIT`, or aborted via RAII [`SpanGuard::drop`].
    Empty(Range<u64>),
    /// Materialized batch covering `range` with `emitted_rows` surviving post-filter rows.
    Batch {
        range: Range<u64>,
        emitted_rows: u64,
        byte_weight: usize,
        payload: T,
    },
}

impl<T> OrderedSpan<T> {
    /// Logical pre-filter row range covered by this entry.
    #[must_use]
    pub fn range(&self) -> Range<u64> {
        match self {
            Self::Empty(range) | Self::Batch { range, .. } => range.clone(),
        }
    }
}

/// Result of popping the next contiguous ordered batch from [`OrderBuffer`].
#[derive(Debug)]
pub enum OrderedStep<T> {
    /// Contiguous batch ready at the frontier (`row_limit_take` caps rows when `LIMIT` finishes mid-batch).
    Batch {
        range: Range<u64>,
        emitted_rows: u64,
        row_limit_take: u64,
        payload: T,
    },
    /// Next contiguous row range has not arrived yet; wake on `Waiter`.
    Blocked(Waiter),
    /// Entire `[0..total_rows)` scan completed or `RowLimit` strictly reached `0` at `next_expected_row`.
    Done,
}

/// Contiguous row-limit tracker (`R2`, `S8`).
///
/// Exposes an advisory atomic `speculative_cutoff_row` so out-of-order workers can prune spans
/// cleanly past a known dense prefix, while strict `remaining_limit` decrements happen **only**
/// inside [`OrderBuffer`] as `next_expected_row` advances contiguously.
#[derive(Debug)]
pub struct RowLimit {
    speculative_cutoff_row: AtomicU64,
    initial_limit: Option<u64>,
}

impl RowLimit {
    /// Unlimited row scan (`speculative_cutoff_row == u64::MAX`).
    #[must_use]
    pub fn unlimited() -> Self {
        Self {
            speculative_cutoff_row: AtomicU64::new(u64::MAX),
            initial_limit: None,
        }
    }

    /// Bounded `LIMIT n` scan.
    #[must_use]
    pub fn bounded(limit: u64) -> Self {
        let init_cutoff = if limit == 0 { 0 } else { u64::MAX };
        Self {
            speculative_cutoff_row: AtomicU64::new(init_cutoff),
            initial_limit: Some(limit),
        }
    }

    /// Returns the configured initial limit, if any.
    #[must_use]
    pub fn initial_limit(&self) -> Option<u64> {
        self.initial_limit
    }

    /// Advisory upper ordinal cutoff: any span with `range.start >= speculative_cutoff_row()` is
    /// guaranteed never to be needed by `RowOrdered` output and can immediately drop its `SpanGuard`.
    #[must_use]
    pub fn speculative_cutoff_row(&self) -> u64 {
        self.speculative_cutoff_row.load(Ordering::Acquire)
    }

    /// Tightens `speculative_cutoff_row` monotonically downward (`fetch_min`).
    pub fn tighten_cutoff(&self, candidate_row: u64) {
        let mut cur = self.speculative_cutoff_row.load(Ordering::Acquire);
        while candidate_row < cur {
            match self.speculative_cutoff_row.compare_exchange_weak(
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
    next_expected_row: u64,
    total_rows: u64,
    remaining_limit: Option<u64>,
    ready: BTreeMap<u64, OrderedSpan<T>>,
    buffered_bytes: usize,
    exhausted: bool,
}

struct OrderBufferInner<T> {
    state: Mutex<OrderBufferState<T>>,
    limit: RowLimit,
    queue: WaitQueue,
}

/// Interval-keyed reorder buffer for `OrderMode::RowOrdered` (`R2`, `R20`, `S0`).
///
/// Keyed by non-overlapping `Range<u64>` start ordinals so out-of-order `Scout` expansions,
/// `Cursor` bisections, and 0-row pruned morsels seamlessly advance `next_expected_row` without
/// dense sequence counter gaps.
pub struct OrderBuffer<T> {
    inner: Arc<OrderBufferInner<T>>,
}

impl<T> fmt::Debug for OrderBuffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderBuffer")
            .field("next_expected_row", &self.next_expected_row())
            .finish_non_exhaustive()
    }
}

impl<T> Clone for OrderBuffer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> OrderBuffer<T> {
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
                    next_expected_row: 0,
                    total_rows,
                    remaining_limit: limit,
                    ready: BTreeMap::new(),
                    buffered_bytes: 0,
                    exhausted,
                }),
                limit: row_limit,
                queue: WaitQueue::new(),
            }),
        }
    }

    /// Accesses the shared [`RowLimit`] tracker.
    #[must_use]
    pub fn row_limit(&self) -> &RowLimit {
        &self.inner.limit
    }

    /// Returns the current contiguous `next_expected_row` frontier.
    #[must_use]
    pub fn next_expected_row(&self) -> u64 {
        Self::lock_state(&self.inner.state).next_expected_row
    }

    /// Returns bytes currently buffered out-of-order inside `OrderBuffer`.
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        Self::lock_state(&self.inner.state).buffered_bytes
    }

    /// Returns `true` if `RowOrdered` delivery has finished (`next_expected_row >= total_rows` or `LIMIT` satisfied).
    #[must_use]
    pub fn is_done(&self) -> bool {
        Self::lock_state(&self.inner.state).exhausted
    }

    /// Issues an RAII [`SpanGuard`] owning `range`.
    ///
    /// If dropped without calling [`SpanGuard::emit_batch`] or [`SpanGuard::split_off`], the guard
    /// automatically commits `OrderedSpan::Empty(range)` so `RowOrdered` never deadlocks (`R2`, `R20`).
    #[must_use]
    pub fn guard(&self, range: Range<u64>) -> SpanGuard<T> {
        SpanGuard {
            inner: Arc::clone(&self.inner),
            state: SpanGuardState::Active(range),
        }
    }

    /// Advances contiguous `Empty` tombstones at `next_expected_row` and pops the next `Batch`
    /// if available, strictly decrementing `remaining_limit` only at `next_expected_row`.
    pub fn pop_next(&self) -> OrderedStep<T> {
        let mut guard = Self::lock_state(&self.inner.state);
        loop {
            if guard.exhausted || guard.next_expected_row >= guard.total_rows {
                guard.exhausted = true;
                guard.ready.clear();
                guard.buffered_bytes = 0;
                return OrderedStep::Done;
            }

            if guard.remaining_limit == Some(0) {
                let cutoff = guard.next_expected_row;
                guard.exhausted = true;
                guard.ready.clear();
                guard.buffered_bytes = 0;
                self.inner.limit.tighten_cutoff(cutoff);
                return OrderedStep::Done;
            }

            let expected = guard.next_expected_row;
            let Some(first_key) = guard.ready.keys().next().copied() else {
                return OrderedStep::Blocked(self.inner.queue.waiter());
            };

            if first_key > expected {
                return OrderedStep::Blocked(self.inner.queue.waiter());
            }

            let Some(span) = guard.ready.remove(&first_key) else {
                return OrderedStep::Blocked(self.inner.queue.waiter());
            };

            match span {
                OrderedSpan::Empty(range) => {
                    if range.end > guard.next_expected_row {
                        guard.next_expected_row = range.end;
                    }
                }
                OrderedSpan::Batch {
                    range,
                    emitted_rows,
                    byte_weight,
                    payload,
                } => {
                    guard.buffered_bytes = guard.buffered_bytes.saturating_sub(byte_weight);
                    if range.end <= guard.next_expected_row {
                        continue;
                    }
                    guard.next_expected_row = range.end;

                    if emitted_rows == 0 {
                        continue;
                    }

                    let take = match &mut guard.remaining_limit {
                        Some(rem) => {
                            let n = (*rem).min(emitted_rows);
                            *rem -= n;
                            if *rem == 0 {
                                guard.exhausted = true;
                                guard.ready.clear();
                                guard.buffered_bytes = 0;
                                self.inner.limit.tighten_cutoff(range.end);
                            }
                            n
                        }
                        None => emitted_rows,
                    };

                    return OrderedStep::Batch {
                        range,
                        emitted_rows,
                        row_limit_take: take,
                        payload,
                    };
                }
            }
        }
    }

    fn commit_span(inner: &OrderBufferInner<T>, span: OrderedSpan<T>, byte_weight: usize) {
        let range = span.range();
        if range.is_empty() {
            return;
        }

        let should_wake = {
            let mut guard = Self::lock_state(&inner.state);
            if guard.exhausted || range.end <= guard.next_expected_row {
                false
            } else {
                // Fast-path advance contiguous Empty prefix immediately without map allocation!
                if let OrderedSpan::Empty(empty_range) = &span
                    && empty_range.start <= guard.next_expected_row
                {
                    guard.next_expected_row = empty_range.end;
                    while let Some(next_key) = guard.ready.keys().next().copied() {
                        if next_key > guard.next_expected_row {
                            break;
                        }
                        if let Some(OrderedSpan::Empty(chained)) = guard.ready.get(&next_key) {
                            let end = chained.end;
                            let _ = guard.ready.remove(&next_key);
                            if end > guard.next_expected_row {
                                guard.next_expected_row = end;
                            }
                        } else {
                            break;
                        }
                    }
                    Self::maybe_tighten_speculative_cutoff(&guard, &inner.limit);
                    guard.next_expected_row >= guard.total_rows
                        || guard
                            .ready
                            .keys()
                            .next()
                            .is_some_and(|&k| k <= guard.next_expected_row)
                } else {
                    let touches_frontier = range.start <= guard.next_expected_row;
                    guard.buffered_bytes = guard.buffered_bytes.saturating_add(byte_weight);
                    guard.ready.insert(range.start, span);
                    // Opportunistically compute speculative cutoff when queued batches from
                    // next_expected_row already satisfy remaining_limit.
                    Self::maybe_tighten_speculative_cutoff(&guard, &inner.limit);
                    touches_frontier
                }
            }
        };

        if should_wake {
            let _ = inner.queue.notify_all();
        }
    }

    fn maybe_tighten_speculative_cutoff(state: &OrderBufferState<T>, limit: &RowLimit) {
        let Some(mut rem) = state.remaining_limit else {
            return;
        };
        let mut cursor = state.next_expected_row;
        for (&start, span) in &state.ready {
            if start > cursor {
                break;
            }
            match span {
                OrderedSpan::Empty(r) => {
                    if r.end > cursor {
                        cursor = r.end;
                    }
                }
                OrderedSpan::Batch {
                    range,
                    emitted_rows,
                    ..
                } => {
                    if range.end > cursor {
                        cursor = range.end;
                        if *emitted_rows >= rem {
                            limit.tighten_cutoff(cursor);
                            return;
                        }
                        rem -= *emitted_rows;
                    }
                }
            }
        }
    }

    #[cfg(feature = "loom")]
    fn lock_state(
        state: &Mutex<OrderBufferState<T>>,
    ) -> loom::sync::MutexGuard<'_, OrderBufferState<T>> {
        state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[cfg(not(feature = "loom"))]
    fn lock_state(
        state: &Mutex<OrderBufferState<T>>,
    ) -> parking_lot::MutexGuard<'_, OrderBufferState<T>> {
        state.lock()
    }
}

/// Explicit state enum for [`SpanGuard`] (`AGENTS.md` #3 — zero loose `bool` + `Option` combos).
#[derive(Debug)]
enum SpanGuardState {
    Active(Range<u64>),
    Committed,
}

/// RAII ownership guard over a logical row interval `Range<u64>` in [`OrderBuffer`].
///
/// Supports bisection (`split_off`), sub-morsel emission (`advance_batch`), terminal batch
/// emission (`emit_batch`), and automatic `Empty(Range<u64>)` tombstone emission on prune,
/// error unwind, or worker drop (`R2`, `R20`).
pub struct SpanGuard<T> {
    inner: Arc<OrderBufferInner<T>>,
    state: SpanGuardState,
}

impl<T> fmt::Debug for SpanGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SpanGuard")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl<T> SpanGuard<T> {
    /// Returns the remaining uncommitted logical row range owned by this guard.
    #[must_use]
    pub fn range(&self) -> Range<u64> {
        match &self.state {
            SpanGuardState::Active(r) => r.clone(),
            SpanGuardState::Committed => 0..0,
        }
    }

    /// Splits `[mid..end)` off into a sibling `SpanGuard` (e.g., on `Cursor::try_split` steal),
    /// shrinking `self` to `[start..mid)`. Returns `None` if `mid` is not strictly inside `self.range()`.
    pub fn split_off(&mut self, mid: u64) -> Option<Self> {
        match &mut self.state {
            SpanGuardState::Active(range) if mid > range.start && mid < range.end => {
                let tail = mid..range.end;
                range.end = mid;
                Some(Self {
                    inner: Arc::clone(&self.inner),
                    state: SpanGuardState::Active(tail),
                })
            }
            _ => None,
        }
    }

    /// Emits a sub-slice `[range.start..sub_end)` batch and advances `self` to `[sub_end..range.end)`.
    pub fn advance_batch(
        &mut self,
        sub_end: u64,
        emitted_rows: u64,
        payload: T,
        byte_weight: usize,
    ) {
        let sub_range = match &mut self.state {
            SpanGuardState::Active(range) if sub_end > range.start && sub_end <= range.end => {
                let emitted_range = range.start..sub_end;
                if sub_end == range.end {
                    self.state = SpanGuardState::Committed;
                } else {
                    range.start = sub_end;
                }
                emitted_range
            }
            _ => return,
        };
        OrderBuffer::commit_span(
            &self.inner,
            OrderedSpan::Batch {
                range: sub_range,
                emitted_rows,
                byte_weight,
                payload,
            },
            byte_weight,
        );
    }

    /// Emits a batch covering the entire remaining `Range<u64>` owned by this guard.
    pub fn emit_batch(mut self, emitted_rows: u64, payload: T, byte_weight: usize) {
        let range = match std::mem::replace(&mut self.state, SpanGuardState::Committed) {
            SpanGuardState::Active(r) => r,
            SpanGuardState::Committed => return,
        };
        OrderBuffer::commit_span(
            &self.inner,
            OrderedSpan::Batch {
                range,
                emitted_rows,
                byte_weight,
                payload,
            },
            byte_weight,
        );
    }

    /// Explicitly marks the remaining range as `Empty(Range<u64>)` (equivalent to dropping the guard).
    pub fn emit_empty(mut self) {
        if let SpanGuardState::Active(range) =
            std::mem::replace(&mut self.state, SpanGuardState::Committed)
        {
            OrderBuffer::commit_span(&self.inner, OrderedSpan::Empty(range), 0);
        }
    }
}

impl<T> Drop for SpanGuard<T> {
    fn drop(&mut self) {
        if let SpanGuardState::Active(range) =
            std::mem::replace(&mut self.state, SpanGuardState::Committed)
        {
            OrderBuffer::commit_span(&self.inner, OrderedSpan::Empty(range), 0);
        }
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::{OrderBuffer, OrderedStep};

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
        assert_eq!(buf.row_limit().speculative_cutoff_row(), u64::MAX);

        // g1 (200..400) finishes with 20 rows, g2 (400..700) finishes with 15 rows.
        g1.emit_batch(20, "mid1", 512);
        g2.emit_batch(15, "mid2", 512);
        assert!(matches!(buf.pop_next(), OrderedStep::Blocked(_)));

        // g0 (0..200) is pruned in 0 I/O and simply dropped -> RAII SpanGuard emits Empty(0..200)!
        drop(g0);

        // Now [0..200) Empty + [200..400) (20 rows) + [400..700) (15 rows >= remaining 5) unlocks!
        match buf.pop_next() {
            OrderedStep::Batch {
                range,
                emitted_rows,
                row_limit_take,
                payload,
            } => {
                assert_eq!(range, 200..400);
                assert_eq!(emitted_rows, 20);
                assert_eq!(row_limit_take, 20);
                assert_eq!(payload, "mid1");
            }
            other => unreachable!("expected mid1, got {other:?}"),
        }

        match buf.pop_next() {
            OrderedStep::Batch {
                range,
                emitted_rows,
                row_limit_take,
                payload,
            } => {
                assert_eq!(range, 400..700);
                assert_eq!(emitted_rows, 15);
                assert_eq!(row_limit_take, 5); // Strict contiguous cap: 25 - 20 = 5!
                assert_eq!(payload, "mid2");
            }
            other => unreachable!("expected mid2, got {other:?}"),
        }

        // Limit strictly satisfied at row 700 -> Done, speculative_cutoff_row == 700, tail discarded!
        assert!(matches!(buf.pop_next(), OrderedStep::Done));
        assert_eq!(buf.row_limit().speculative_cutoff_row(), 700);
    }
}
