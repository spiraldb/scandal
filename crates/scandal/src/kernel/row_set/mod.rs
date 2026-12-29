//! Hybrid 6-variant adaptive row selection set (`0..N`) with $O(\log R)$ chunk masking.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use roaring::RoaringTreemap;
use smallvec::SmallVec;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::{AllOr, Mask};

// Enabled by scan tests only. Count sequential work, excluding binary searches.
#[cfg(feature = "row-set-work")]
thread_local! {
pub static SET_OPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
pub static RUN_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

macro_rules! walked {
    ($n:expr) => {
        #[cfg(feature = "row-set-work")]
        $crate::kernel::row_set::RUN_WORK.set($crate::kernel::row_set::RUN_WORK.get() + $n);
    };
}

mod bitmap;
mod combine;
mod deletion_vector;
mod positions;
mod projection;
mod rank;
pub use rank::RowRanks;
mod shift;
mod window;

pub use positions::SortedPositions;

/// Adaptive subset of ordinal row space `[0..N)`.
///
/// Chooses the representation best suited to local density and clustering without
/// pointer-chasing interval trees:
/// - `Empty`: zero rows selected.
/// - `Range`: single contiguous `[start..end)` interval (16 B).
/// - `Runs`: sorted, non-empty, disjoint, non-adjacent intervals (16 B/run).
/// - `Bitmap`: dense bitmask over `[base..base + mask.len())`.
/// - `Roaring`: 64K-block hybrid treemap (e.g., zero-copy Iceberg v3 Puffin DVs).
/// - `Indices`: sorted, strictly increasing `u64` point ordinals.
#[derive(Clone, Debug, Default)]
pub struct RowSet(RowSetRepr);

#[derive(Clone, Debug, Default)]
pub(crate) enum RowSetRepr {
    #[default]
    Empty,
    Range(Range<u64>),
    Runs(Runs),
    Bitmap {
        base: u64,
        mask: Mask,
    },
    Roaring(Arc<RoaringTreemap>),
    Indices(Arc<[u64]>),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Runs {
    ranges: Arc<[Range<u64>]>,
    rows: u64,
}

impl Runs {
    fn new(ranges: impl Into<Arc<[Range<u64>]>>) -> Self {
        let ranges = ranges.into();
        walked!(ranges.len());
        let rows = ranges.iter().map(|r| r.end - r.start).sum();
        Self { ranges, rows }
    }
}

impl std::ops::Deref for Runs {
    type Target = [Range<u64>];
    fn deref(&self) -> &Self::Target {
        &self.ranges
    }
}

impl PartialEq for RowSet {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        match (self, other) {
            (Self(RowSetRepr::Empty), Self(RowSetRepr::Empty)) => true,
            (Self(RowSetRepr::Range(a)), Self(RowSetRepr::Range(b))) => a == b,
            (Self(RowSetRepr::Runs(a)), Self(RowSetRepr::Runs(b))) => {
                Arc::ptr_eq(&a.ranges, &b.ranges) || a == b
            }
            (Self(RowSetRepr::Indices(a)), Self(RowSetRepr::Indices(b))) => {
                Arc::ptr_eq(a, b) || a == b
            }
            (Self(RowSetRepr::Roaring(a)), Self(RowSetRepr::Roaring(b))) => {
                Arc::ptr_eq(a, b) || a == b
            }
            (
                Self(RowSetRepr::Bitmap { base: b1, mask: m1 }),
                Self(RowSetRepr::Bitmap { base: b2, mask: m2 }),
            ) => Self::bitmap_eq(*b1, m1, *b2, m2),
            _ => self.to_runs_vec() == other.to_runs_vec(),
        }
    }
}

impl Eq for RowSet {}

impl RowSet {
    /// Approximate retained bytes, including shared backing storage once.
    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + match &self.0 {
                RowSetRepr::Empty | RowSetRepr::Range(_) => 0,
                RowSetRepr::Runs(runs) => size_of_val(&runs.ranges[..]),
                RowSetRepr::Bitmap { mask, .. } => mask.len().div_ceil(8),
                RowSetRepr::Roaring(bitmap) => bitmap.serialized_size(),
                RowSetRepr::Indices(indices) => size_of_val(&indices[..]),
            }
    }

    pub(crate) fn repr(&self) -> &RowSetRepr {
        &self.0
    }

    /// Whether a packed mask can be consumed directly without expanding runs.
    #[must_use]
    pub fn is_bitmap(&self) -> bool {
        matches!(self, Self(RowSetRepr::Bitmap { .. }))
    }

    /// Threshold below which point ordinals stay in `Indices` instead of `Bitmap`/`Roaring`.
    const SPARSE_INDEX_MAX: usize = 4096;
    /// Maximum span for creating a bitmap from sparse operands alone.
    const MAX_BITMAP_SPAN: u64 = 1 << 20;

    /// Do not explode an already packed selection into millions of runs
    /// just because it crosses the sparse-to-dense conversion threshold.
    /// Allow padding by at most the resident bitmap size across gaps.
    fn bitmap_span(mask: &Mask) -> u64 {
        if mask.all_false() || mask.all_true() {
            return Self::MAX_BITMAP_SPAN;
        }
        Self::MAX_BITMAP_SPAN.max((mask.len() as u64).saturating_mul(2))
    }

    /// Constructs an empty `RowSet`.
    #[must_use]
    pub const fn empty() -> Self {
        Self(RowSetRepr::Empty)
    }

    fn bitmap_eq(b1: u64, m1: &Mask, b2: u64, m2: &Mask) -> bool {
        let k = m1.true_count();
        if k == 0 {
            return true;
        }
        if b1 == b2 {
            if let (Mask::Values(v1), Mask::Values(v2)) = (m1, m2)
                && Arc::ptr_eq(v1, v2)
            {
                return true;
            }
            if m1.len() == m2.len() {
                return m1 == m2;
            }
        }
        if let (Mask::Values(v1), Mask::Values(v2)) = (m1, m2) {
            let (lo_base, lo_buf, hi_base, hi_buf) = if b1 <= b2 {
                (b1, v1.bit_buffer(), b2, v2.bit_buffer())
            } else {
                (b2, v2.bit_buffer(), b1, v1.bit_buffer())
            };
            let Ok(shift) = usize::try_from(hi_base - lo_base) else {
                return false;
            };
            if shift >= lo_buf.len() {
                return false;
            }
            let lo_tail = lo_buf.slice(shift..lo_buf.len());
            if lo_tail.true_count() != k {
                return false;
            }
            let common = lo_tail.len().min(hi_buf.len());
            return lo_tail.slice(0..common) == hi_buf.slice(0..common);
        }
        Self(RowSetRepr::Bitmap {
            base: b1,
            mask: m1.clone(),
        })
        .to_runs_vec()
            == Self(RowSetRepr::Bitmap {
                base: b2,
                mask: m2.clone(),
            })
            .to_runs_vec()
    }

    /// Constructs a contiguous `RowSet` over `range`, normalizing empty ranges to `Empty`.
    #[must_use]
    pub fn from_range(range: Range<u64>) -> Self {
        if range.start >= range.end {
            Self(RowSetRepr::Empty)
        } else {
            Self(RowSetRepr::Range(range))
        }
    }

    /// Constructs a `RowSet` from arbitrary intervals, sorting and coalescing overlaps/adjacencies.
    #[must_use]
    pub fn from_ranges<I: IntoIterator<Item = Range<u64>>>(iter: I) -> Self {
        let mut raw: Vec<Range<u64>> = iter.into_iter().filter(|r| r.start < r.end).collect();
        walked!(raw.len());
        if raw.is_empty() {
            return Self(RowSetRepr::Empty);
        }
        // Fast path: already sorted and non-adjacent (zero extra Vec allocation!).
        if raw.windows(2).all(|w| w[0].end < w[1].start) {
            return Self::from_normalized_runs(raw);
        }
        // Probes append a null run first even when nulls sort last.
        if raw[0].start > raw[1].start {
            raw.rotate_left(1);
        }
        if !raw.is_sorted_by_key(|r| r.start) {
            raw.sort_unstable_by_key(|r| r.start);
        }
        walked!(raw.len() - 1);
        let mut write = 0usize;
        for read in 1..raw.len() {
            if raw[read].start <= raw[write].end {
                raw[write].end = raw[write].end.max(raw[read].end);
            } else {
                write += 1;
                raw[write] = raw[read].clone();
            }
        }
        raw.truncate(write + 1);
        Self::from_normalized_runs(raw)
    }

    /// Build a selection from a mask at `base`. Only selected rows need to fit
    /// below `u64::MAX`, the largest representable exclusive end.
    pub fn from_mask(base: u64, mut mask: Mask) -> VortexResult<Self> {
        let capacity = u64::MAX - base;
        if mask.len() as u64 > capacity {
            if mask.last().is_some_and(|last| last as u64 >= capacity) {
                vortex_bail!("mask selects a row beyond the representable row domain");
            }
            mask = mask.slice(..capacity as usize);
        }
        Ok(Self::bounded_mask(base, mask))
    }

    // Internal set operations already have a representable half-open extent.
    fn bounded_mask(base: u64, mask: Mask) -> Self {
        debug_assert!(base.checked_add(mask.len() as u64).is_some());
        if mask.all_false() || mask.is_empty() {
            return Self(RowSetRepr::Empty);
        }
        if let (Some(first), Some(last)) = (mask.first(), mask.last())
            && mask.true_count() == last - first + 1
        {
            return Self(RowSetRepr::Range(
                base + first as u64..base + last as u64 + 1,
            ));
        }
        Self(RowSetRepr::Bitmap { base, mask })
    }

    /// Validate an owned deletion vector without copying its containers.
    pub fn from_roaring(treemap: RoaringTreemap) -> VortexResult<Self> {
        Self::from_shared_roaring(Arc::new(treemap))
    }

    /// Validate a shared deletion vector in place.
    pub fn from_shared_roaring(treemap: Arc<RoaringTreemap>) -> VortexResult<Self> {
        if treemap.max() == Some(u64::MAX) {
            vortex_bail!("row u64::MAX has no representable exclusive end");
        }
        Ok(Self::bounded_roaring(treemap))
    }

    fn bounded_roaring(treemap: impl Into<Arc<RoaringTreemap>>) -> Self {
        let treemap = treemap.into();
        if treemap.is_empty() {
            return Self(RowSetRepr::Empty);
        }
        if let (Some(min), Some(max)) = (treemap.min(), treemap.max())
            && max - min + 1 == treemap.len()
        {
            return Self(RowSetRepr::Range(min..max + 1));
        }
        Self(RowSetRepr::Roaring(treemap))
    }

    /// Sort and deduplicate arbitrary ordinals. Every selected row must have
    /// a representable exclusive end.
    pub fn from_indices(mut indices: Vec<u64>) -> VortexResult<Self> {
        indices.sort_unstable();
        indices.dedup();
        if indices.last() == Some(&u64::MAX) {
            vortex_bail!("row u64::MAX has no representable exclusive end");
        }
        Ok(Self::from_sorted_unique_indices(indices))
    }

    /// Preserve direct indexing for consumers that need positional access.
    pub(crate) fn indexed(indices: Arc<[u64]>) -> VortexResult<Self> {
        if indices.last() == Some(&u64::MAX) || !indices.windows(2).all(|w| w[0] < w[1]) {
            vortex_bail!("expected strictly increasing row indices below u64::MAX");
        }
        Ok(if indices.is_empty() {
            Self(RowSetRepr::Empty)
        } else {
            Self(RowSetRepr::Indices(indices))
        })
    }

    fn from_sorted_unique_indices(indices: Vec<u64>) -> Self {
        debug_assert!(indices.windows(2).all(|w| w[0] < w[1]));
        debug_assert_ne!(indices.last(), Some(&u64::MAX));
        let Some(&first) = indices.first() else {
            return Self(RowSetRepr::Empty);
        };
        let last = indices[indices.len() - 1];
        let count = u64::try_from(indices.len()).unwrap_or(u64::MAX);
        let span = last - first + 1;

        if span == count {
            return Self(RowSetRepr::Range(first..last + 1));
        }
        if indices.len() <= Self::SPARSE_INDEX_MAX && count * 16 < span {
            return Self(RowSetRepr::Indices(Arc::from(indices)));
        }
        if span <= Self::MAX_BITMAP_SPAN
            && let Ok(span_usize) = usize::try_from(span)
        {
            let mut bits = BitBufferMut::new_unset(span_usize);
            for &idx in &indices {
                if let Ok(rel) = usize::try_from(idx - first) {
                    bits.set(rel);
                }
            }
            return Self::bounded_mask(first, Mask::from_buffer(bits.freeze()));
        }
        let mut rb = RoaringTreemap::new();
        for idx in indices {
            rb.insert(idx);
        }
        Self(RowSetRepr::Roaring(Arc::new(rb)))
    }

    /// Returns `true` if zero rows are selected.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        matches!(self, Self(RowSetRepr::Empty))
    }

    /// Returns the exact cardinality of selected rows.
    #[must_use]
    #[inline]
    pub fn len(&self) -> u64 {
        match self {
            Self(RowSetRepr::Empty) => 0,
            Self(RowSetRepr::Range(r)) => r.end.saturating_sub(r.start),
            Self(RowSetRepr::Runs(runs)) => runs.rows,
            Self(RowSetRepr::Bitmap { mask, .. }) => {
                u64::try_from(mask.true_count()).unwrap_or(u64::MAX)
            }
            Self(RowSetRepr::Roaring(rb)) => rb.len(),
            Self(RowSetRepr::Indices(idx)) => u64::try_from(idx.len()).unwrap_or(u64::MAX),
        }
    }

    /// Only the enclosing layout's extent remains to be checked at binding.
    pub(crate) fn checked_row_count_within(&self, row_count: u64) -> Option<u64> {
        self.bounds()
            .is_none_or(|span| span.end <= row_count)
            .then(|| self.len())
    }

    /// Test containment without materializing a chunk mask or expanding sparse selections.
    pub(crate) fn covers_range(&self, span: Range<u64>) -> bool {
        if span.is_empty() {
            return true;
        }
        let len = span.end - span.start;
        match self {
            Self(RowSetRepr::Empty) => false,
            Self(RowSetRepr::Range(r)) => r.start <= span.start && span.end <= r.end,
            Self(RowSetRepr::Runs(runs)) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos)
                    .is_some_and(|r| r.start <= span.start && span.end <= r.end)
            }
            Self(RowSetRepr::Indices(idx)) => {
                let start = idx.partition_point(|&row| row < span.start);
                let count = idx[start..].partition_point(|&row| row < span.end);
                u64::try_from(count) == Ok(len)
            }
            Self(RowSetRepr::Roaring(rb)) => rb.range_cardinality(span) == len,
            Self(RowSetRepr::Bitmap { base, mask }) => {
                if span.start < *base {
                    return false;
                }
                let (Ok(start), Ok(end)) = (
                    usize::try_from(span.start - base),
                    usize::try_from(span.end - base),
                ) else {
                    return false;
                };
                if end > mask.len() {
                    return false;
                }
                match mask.bit_buffer() {
                    AllOr::All => true,
                    AllOr::None => false,
                    AllOr::Some(bits) => bits.slice(start..end).true_count() == end - start,
                }
            }
        }
    }

    /// Seek to the next selected ordinal without expanding runs or bitmaps.
    #[must_use]
    pub fn first_at_or_after(&self, row: u64) -> Option<u64> {
        match self {
            Self(RowSetRepr::Empty) => None,
            Self(RowSetRepr::Range(range)) => {
                (row < range.end && !range.is_empty()).then_some(row.max(range.start))
            }
            Self(RowSetRepr::Runs(runs)) => runs
                .get(runs.partition_point(|r| r.end <= row))
                .map(|r| row.max(r.start)),
            Self(RowSetRepr::Indices(indices)) => {
                indices.get(indices.partition_point(|&i| i < row)).copied()
            }
            Self(RowSetRepr::Bitmap { base, mask }) => {
                let offset = usize::try_from(row.saturating_sub(*base)).ok()?;
                if offset >= mask.len() {
                    return None;
                }
                let delta = match mask.bit_buffer() {
                    AllOr::None => return None,
                    AllOr::All => 0,
                    AllOr::Some(bits) => bits.slice(offset..mask.len()).set_indices().next()?,
                };
                base.checked_add(u64::try_from(offset + delta).ok()?)
            }
            Self(RowSetRepr::Roaring(bitmap)) => {
                let mut iter = bitmap.iter();
                iter.advance_to(row);
                iter.next()
            }
        }
    }

    /// Visit ordered candidate spans without turning dense selections into points.
    /// These spans are a cover. Consumers must still intersect each claim with
    /// the original selection. Fragmented windows may include unselected rows.
    pub(crate) fn try_visit_candidate_spans<E>(
        &self,
        mut visit: impl FnMut(Range<u64>) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self(RowSetRepr::Runs(runs)) => {
                for run in runs.iter() {
                    walked!(1);
                    visit(run.clone())?;
                }
            }
            Self(RowSetRepr::Indices(rows)) => {
                for &row in rows.iter() {
                    visit(row..row.saturating_add(1))?;
                }
            }
            Self(RowSetRepr::Roaring(rows)) => {
                for (hi, bitmap) in rows.bitmaps() {
                    let base = u64::from(hi) << 32;
                    let Some(last) = bitmap.max() else { continue };
                    let mut it = bitmap.iter();
                    let mut pending = SmallVec::<[Range<u64>; 32]>::new();
                    let mut window_end = 0;
                    while let Some(run) = it.next_range() {
                        let start = *run.start();
                        let end = *run.end();
                        // A checkerboard must not build a descriptor for every bit.
                        // A 4K-bit window costs as much as 32 pairs of u64s.
                        // Fold that many fragments into a single candidate span.
                        if pending.is_empty() || start > window_end {
                            for span in pending.drain(..) {
                                visit(span)?;
                            }
                            window_end = (start | 4095).min(last);
                        }
                        let lo = base | u64::from(start);
                        let hi = base | u64::from(end);
                        pending.push(lo..hi.saturating_add(1));
                        if pending.len() == 32 {
                            let through = window_end.max(end);
                            let hi = base | u64::from(through);
                            visit(pending[0].start..hi.saturating_add(1))?;
                            pending.clear();
                            if through == last {
                                break;
                            }
                            it.advance_to(through + 1);
                        }
                    }
                    for span in pending {
                        visit(span)?;
                    }
                }
            }
            Self(RowSetRepr::Bitmap { base, mask }) if self.needs_candidate_spans() => {
                Self::visit_bitmap_spans(*base, mask, visit)?;
            }
            Self(RowSetRepr::Empty)
            | Self(RowSetRepr::Range(_))
            | Self(RowSetRepr::Bitmap { .. }) => {
                if let Some(bounds) = self.bounds() {
                    visit(bounds)?;
                }
            }
        }
        Ok(())
    }

    /// Returns the bounding `[min..max + 1)` span if non-empty and representable as `Range<u64>`.
    #[must_use]
    pub fn bounds(&self) -> Option<Range<u64>> {
        match self {
            Self(RowSetRepr::Empty) => None,
            Self(RowSetRepr::Range(r)) => (r.start < r.end).then(|| r.clone()),
            Self(RowSetRepr::Runs(runs)) => {
                let first = runs.first()?;
                let last = runs.last()?;
                Some(first.start..last.end)
            }
            Self(RowSetRepr::Bitmap { base, mask }) => {
                let first = u64::try_from(mask.first()?).ok()?;
                let last = u64::try_from(mask.last()?).ok()?;
                Some(base + first..base + last + 1)
            }
            Self(RowSetRepr::Roaring(rb)) => {
                let min = rb.min()?;
                let max = rb.max()?;
                Some(min..max + 1)
            }
            Self(RowSetRepr::Indices(idx)) => {
                let &first = idx.first()?;
                let &last = idx.last()?;
                Some(first..last + 1)
            }
        }
    }

    /// Returns `true` iff `self` contains at least one row `r` with `span.start <= r < span.end`.
    ///
    /// Executes with zero heap allocations across all `RowSet` variants.
    #[must_use]
    pub fn overlaps_range(&self, span: Range<u64>) -> bool {
        if span.start >= span.end {
            return false;
        }
        match self {
            Self(RowSetRepr::Empty) => false,
            Self(RowSetRepr::Range(r)) => r.start < span.end && span.start < r.end,
            Self(RowSetRepr::Runs(runs)) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self(RowSetRepr::Bitmap { base, mask }) => {
                let end = base.saturating_add(mask.len() as u64);
                let lo = span.start.max(*base);
                let hi = span.end.min(end);
                if lo >= hi {
                    return false;
                }
                let Ok(rel_lo) = usize::try_from(lo - base) else {
                    return false;
                };
                let Ok(rel_hi) = usize::try_from(hi - base) else {
                    return false;
                };
                match mask.bit_buffer() {
                    AllOr::All => true,
                    AllOr::None => false,
                    AllOr::Some(bits) => bits
                        .as_view()
                        .slice(rel_lo..rel_hi)
                        .set_indices()
                        .next()
                        .is_some(),
                }
            }
            Self(RowSetRepr::Indices(idx)) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self(RowSetRepr::Roaring(rb)) => rb.range_cardinality(span) > 0,
        }
    }

    /// Returns `true` if `row` is present in this `RowSet`.
    #[must_use]
    pub fn contains(&self, row: u64) -> bool {
        match self {
            Self(RowSetRepr::Empty) => false,
            Self(RowSetRepr::Range(r)) => r.contains(&row),
            Self(RowSetRepr::Runs(runs)) => {
                let pos = runs.partition_point(|r| r.end <= row);
                pos < runs.len() && runs[pos].start <= row
            }
            Self(RowSetRepr::Bitmap { base, mask }) => {
                if row < *base {
                    return false;
                }
                let Ok(rel) = usize::try_from(row - *base) else {
                    return false;
                };
                rel < mask.len() && mask.value(rel)
            }
            Self(RowSetRepr::Roaring(rb)) => rb.contains(row),
            Self(RowSetRepr::Indices(idx)) => idx.binary_search(&row).is_ok(),
        }
    }

    /// Extracts a chunk-local `vortex_mask::Mask` of length `chunk.end - chunk.start`,
    /// returning `None` in $O(\log R)$ with zero allocation when the chunk is disjoint.
    #[must_use]
    pub fn slice_to_mask(&self, chunk: Range<u64>) -> Option<Mask> {
        if chunk.start >= chunk.end {
            return None;
        }
        let Ok(chunk_len) = usize::try_from(chunk.end - chunk.start) else {
            return None;
        };

        match self {
            Self(RowSetRepr::Empty) => None,
            Self(RowSetRepr::Range(r)) => {
                let lo = r.start.max(chunk.start);
                let hi = r.end.min(chunk.end);
                if lo >= hi {
                    return None;
                }
                if lo == chunk.start && hi == chunk.end {
                    return Some(Mask::new_true(chunk_len));
                }
                let rel_lo = usize::try_from(lo - chunk.start).ok()?;
                let rel_hi = usize::try_from(hi - chunk.start).ok()?;
                Some(Mask::from_slices(chunk_len, vec![(rel_lo, rel_hi)]))
            }
            Self(RowSetRepr::Runs(runs)) => {
                // Binary search in O(log R) for the first run with end > chunk.start.
                let start_idx = runs.partition_point(|r| r.end <= chunk.start);
                if start_idx >= runs.len() || runs[start_idx].start >= chunk.end {
                    return None;
                }
                let first = &runs[start_idx];
                if first.start <= chunk.start && first.end >= chunk.end {
                    return Some(Mask::new_true(chunk_len));
                }
                let end_idx =
                    start_idx + runs[start_idx..].partition_point(|r| r.start < chunk.end);
                let mut slices = Vec::with_capacity(end_idx - start_idx);
                walked!(end_idx - start_idx);
                for run in &runs[start_idx..end_idx] {
                    let lo = run.start.max(chunk.start);
                    let hi = run.end.min(chunk.end);
                    if let (Ok(s), Ok(e)) = (
                        usize::try_from(lo - chunk.start),
                        usize::try_from(hi - chunk.start),
                    ) && s < e
                    {
                        slices.push((s, e));
                    }
                }
                if slices.is_empty() {
                    None
                } else {
                    Some(Mask::from_slices(chunk_len, slices))
                }
            }
            Self(RowSetRepr::Bitmap { base, mask }) => {
                let mask_len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let bm_end = base.saturating_add(mask_len_u64);
                let lo = (*base).max(chunk.start);
                let hi = bm_end.min(chunk.end);
                if lo >= hi || mask.all_false() {
                    return None;
                }
                let src_lo = usize::try_from(lo - *base).ok()?;
                let src_hi = usize::try_from(hi - *base).ok()?;
                let sub = mask.slice(src_lo..src_hi);
                if sub.all_false() {
                    return None;
                }
                if lo == chunk.start && hi == chunk.end {
                    return Some(sub);
                }
                let prefix_len = usize::try_from(lo - chunk.start).ok()?;
                let suffix_len = usize::try_from(chunk.end - hi).ok()?;
                let mut builder = BitBufferMut::with_capacity(chunk_len);
                if prefix_len > 0 {
                    builder.append_n(false, prefix_len);
                }
                match sub.bit_buffer() {
                    AllOr::All => builder.append_n(true, sub.len()),
                    AllOr::None => return None,
                    AllOr::Some(bits) => builder.append_buffer(bits),
                }
                if suffix_len > 0 {
                    builder.append_n(false, suffix_len);
                }
                Some(Mask::from_buffer(builder.freeze()))
            }
            Self(RowSetRepr::Roaring(rb)) => Self::slice_roaring_to_mask(rb, chunk, chunk_len),
            Self(RowSetRepr::Indices(indices)) => {
                let start_idx = indices.partition_point(|&x| x < chunk.start);
                if start_idx >= indices.len() || indices[start_idx] >= chunk.end {
                    return None;
                }
                let end_idx = start_idx + indices[start_idx..].partition_point(|&x| x < chunk.end);
                let slice = &indices[start_idx..end_idx];
                if slice.len() == chunk_len {
                    return Some(Mask::new_true(chunk_len));
                }
                let mut rel = Vec::with_capacity(slice.len());
                for &idx in slice {
                    if let Ok(r) = usize::try_from(idx - chunk.start) {
                        rel.push(r);
                    }
                }
                Some(Mask::from_indices(chunk_len, rel))
            }
        }
    }

    /// Computes the set intersection `self ∩ other`.
    #[must_use]
    pub fn intersect(&self, other: &Self) -> Self {
        #[cfg(feature = "row-set-work")]
        SET_OPS.set(SET_OPS.get() + 1);
        if self.is_empty() || other.is_empty() {
            return Self(RowSetRepr::Empty);
        }
        // Disjoint bounding-box fast path.
        if let (Some(a), Some(b)) = (self.bounds(), other.bounds())
            && (a.end <= b.start || b.end <= a.start)
        {
            return Self(RowSetRepr::Empty);
        }

        match (self, other) {
            (Self(RowSetRepr::Range(a)), Self(RowSetRepr::Range(b))) => {
                Self::from_range(a.start.max(b.start)..a.end.min(b.end))
            }
            (Self(RowSetRepr::Range(r)), x) | (x, Self(RowSetRepr::Range(r))) => {
                x.intersect_range(r.clone())
            }
            (Self(RowSetRepr::Runs(a)), Self(RowSetRepr::Runs(b))) => {
                Self::from_normalized_runs(Self::intersect_runs(a, b))
            }
            (Self(RowSetRepr::Indices(a)), Self(RowSetRepr::Indices(b))) => {
                Self::intersect_indices_pair(a, b)
            }
            (Self(RowSetRepr::Indices(idx)), x) | (x, Self(RowSetRepr::Indices(idx))) => {
                x.filter_sorted_points(idx, true)
            }
            (
                Self(RowSetRepr::Bitmap { base: b1, mask: m1 }),
                Self(RowSetRepr::Bitmap { base: b2, mask: m2 }),
            ) => Self::intersect_bitmaps(*b1, m1, *b2, m2),
            (Self(RowSetRepr::Roaring(a)), Self(RowSetRepr::Roaring(b))) => {
                Self::bounded_roaring((**a).clone() & &**b)
            }
            (Self(RowSetRepr::Bitmap { base, mask }), x)
            | (x, Self(RowSetRepr::Bitmap { base, mask })) => {
                let len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let chunk = *base..base.saturating_add(len_u64);
                let Some(other_mask) = x.slice_to_mask(chunk) else {
                    return Self(RowSetRepr::Empty);
                };
                Self::bounded_mask(*base, mask & &other_mask)
            }
            (Self(RowSetRepr::Runs(runs)), Self(RowSetRepr::Roaring(rb)))
            | (Self(RowSetRepr::Roaring(rb)), Self(RowSetRepr::Runs(runs))) => {
                Self::intersect_runs_with_roaring(runs, rb)
            }
            (Self(RowSetRepr::Empty), _) | (_, Self(RowSetRepr::Empty)) => Self(RowSetRepr::Empty),
        }
    }

    /// Computes the set union `self ∪ other`.
    #[must_use]
    pub fn union(&self, other: &Self) -> Self {
        #[cfg(feature = "row-set-work")]
        SET_OPS.set(SET_OPS.get() + 1);
        if self.is_empty() {
            return other.clone();
        }
        if other.is_empty() {
            return self.clone();
        }

        match (self, other) {
            (Self(RowSetRepr::Range(a)), Self(RowSetRepr::Range(b))) => {
                if a.end < b.start {
                    Self(RowSetRepr::Runs(Runs::new([a.clone(), b.clone()])))
                } else if b.end < a.start {
                    Self(RowSetRepr::Runs(Runs::new([b.clone(), a.clone()])))
                } else {
                    Self(RowSetRepr::Range(a.start.min(b.start)..a.end.max(b.end)))
                }
            }
            (Self(RowSetRepr::Range(r)), Self(RowSetRepr::Runs(runs)))
            | (Self(RowSetRepr::Runs(runs)), Self(RowSetRepr::Range(r))) => {
                let mut combined = Vec::with_capacity(runs.len() + 1);
                walked!(runs.len());
                combined.extend_from_slice(runs);
                combined.push(r.clone());
                Self::from_ranges(combined)
            }
            (Self(RowSetRepr::Runs(a)), Self(RowSetRepr::Runs(b))) => {
                Self::from_normalized_runs(Self::union_runs(a, b))
            }
            (Self(RowSetRepr::Indices(a)), Self(RowSetRepr::Indices(b))) => {
                Self::union_indices_pair(a, b)
            }
            (
                Self(RowSetRepr::Bitmap { base: b1, mask: m1 }),
                Self(RowSetRepr::Bitmap { base: b2, mask: m2 }),
            ) => {
                if let Some(res) = Self::try_union_bitmaps(*b1, m1, *b2, m2) {
                    return res;
                }
                Self::bounded_roaring(&self.to_roaring() | &other.to_roaring())
            }
            (Self(RowSetRepr::Roaring(a)), Self(RowSetRepr::Roaring(b))) => {
                Self::bounded_roaring((**a).clone() | &**b)
            }
            (Self(RowSetRepr::Bitmap { mask, .. }), x)
            | (x, Self(RowSetRepr::Bitmap { mask, .. })) => {
                if let (Some(ba), Some(bb)) = (self.bounds(), other.bounds()) {
                    let lo = ba.start.min(bb.start);
                    let hi = ba.end.max(bb.end);
                    if let Self(RowSetRepr::Range(range)) = x
                        && range.start <= lo
                        && range.end >= hi
                    {
                        return x.clone();
                    }
                    if hi - lo <= Self::bitmap_span(mask)
                        && let (Some(ma), Some(mb)) =
                            (self.slice_to_mask(lo..hi), other.slice_to_mask(lo..hi))
                    {
                        return Self::bounded_mask(lo, &ma | &mb);
                    }
                }
                if x.is_run_like() {
                    return Self::from_normalized_runs(Self::union_runs(
                        &self.to_runs_vec(),
                        &other.to_runs_vec(),
                    ));
                }
                Self::bounded_roaring(&self.to_roaring() | &other.to_roaring())
            }
            (Self(RowSetRepr::Indices(_)), runs) | (runs, Self(RowSetRepr::Indices(_)))
                if runs.is_run_like() =>
            {
                Self::from_normalized_runs(Self::union_runs(
                    &self.to_runs_vec(),
                    &other.to_runs_vec(),
                ))
            }
            (Self(RowSetRepr::Roaring(points)), runs)
            | (runs, Self(RowSetRepr::Roaring(points)))
                if runs.is_run_like()
                    && points.len().saturating_mul(u64::BITS.into()) < runs.len() =>
            {
                // A few points must never turn a much larger contiguous
                // interval into a tree of 64K bitmap containers.
                Self::from_normalized_runs(Self::union_runs(
                    &self.to_runs_vec(),
                    &other.to_runs_vec(),
                ))
            }
            _ => Self::bounded_roaring(&self.to_roaring() | &other.to_roaring()),
        }
    }

    /// Computes the set difference `self \ other`.
    #[must_use]
    pub fn difference(&self, other: &Self) -> Self {
        #[cfg(feature = "row-set-work")]
        SET_OPS.set(SET_OPS.get() + 1);
        if self.is_empty() || other.is_empty() {
            return self.clone();
        }
        if let (Some(a), Some(b)) = (self.bounds(), other.bounds())
            && (a.end <= b.start || b.end <= a.start)
        {
            return self.clone();
        }

        match (self, other) {
            (Self(RowSetRepr::Range(a)), Self(RowSetRepr::Range(b))) => {
                if b.start <= a.start && b.end >= a.end {
                    Self(RowSetRepr::Empty)
                } else if b.start <= a.start {
                    Self(RowSetRepr::Range(b.end..a.end))
                } else if b.end >= a.end {
                    Self(RowSetRepr::Range(a.start..b.start))
                } else {
                    Self(RowSetRepr::Runs(Runs::new([
                        a.start..b.start,
                        b.end..a.end,
                    ])))
                }
            }
            (Self(RowSetRepr::Range(a)), Self(RowSetRepr::Runs(b))) => {
                Self::from_normalized_runs(Self::difference_runs(std::slice::from_ref(a), b))
            }
            (Self(RowSetRepr::Runs(a)), Self(RowSetRepr::Range(b))) => {
                Self::from_normalized_runs(Self::difference_runs(a, std::slice::from_ref(b)))
            }
            (Self(RowSetRepr::Runs(a)), Self(RowSetRepr::Runs(b))) => {
                Self::from_normalized_runs(Self::difference_runs(a, b))
            }
            (Self(RowSetRepr::Indices(a)), x) => x.filter_sorted_points(a, false),
            (Self(RowSetRepr::Bitmap { base, mask }), x) => {
                let len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let chunk = *base..base.saturating_add(len_u64);
                let Some(rhs_mask) = x.slice_to_mask(chunk) else {
                    return self.clone();
                };
                Self::bounded_mask(*base, mask.clone().bitand_not(&rhs_mask))
            }
            (Self(RowSetRepr::Range(r)), Self(RowSetRepr::Bitmap { base, mask })) => {
                if r.end - r.start <= Self::bitmap_span(mask) {
                    return match other.slice_to_mask(r.clone()) {
                        Some(rhs) => Self::bounded_mask(r.start, !&rhs),
                        None => self.clone(),
                    };
                }
                Self::subtract_bitmap(std::slice::from_ref(r), *base, mask)
            }
            (Self(RowSetRepr::Runs(runs)), Self(RowSetRepr::Bitmap { base, mask })) => {
                if let Some(span) = self.bounds()
                    && span.end - span.start <= Self::bitmap_span(mask)
                    && let (Some(lhs), Some(rhs)) = (
                        self.slice_to_mask(span.clone()),
                        other.slice_to_mask(span.clone()),
                    )
                {
                    return Self::bounded_mask(span.start, lhs.bitand_not(&rhs));
                }
                Self::subtract_bitmap(runs, *base, mask)
            }
            (Self(RowSetRepr::Range(r)), Self(RowSetRepr::Indices(idx))) => {
                let s = idx.partition_point(|&x| x < r.start);
                let e = s + idx[s..].partition_point(|&x| x < r.end);
                Self::difference_runs_with_sorted_points(std::slice::from_ref(r), &idx[s..e])
            }
            (Self(RowSetRepr::Runs(runs)), Self(RowSetRepr::Indices(idx))) => {
                Self::difference_runs_with_sorted_points(runs, idx)
            }
            (Self(RowSetRepr::Range(r)), Self(RowSetRepr::Roaring(rb))) => {
                Self::difference_runs_with_roaring(std::slice::from_ref(r), rb)
            }
            (Self(RowSetRepr::Runs(runs)), Self(RowSetRepr::Roaring(rb))) => {
                Self::difference_runs_with_roaring(runs, rb)
            }
            (Self(RowSetRepr::Roaring(a)), Self(RowSetRepr::Range(range))) => {
                let mut remaining = (**a).clone();
                remaining.remove_range(range.clone());
                Self::bounded_roaring(remaining)
            }
            (Self(RowSetRepr::Roaring(a)), Self(RowSetRepr::Runs(runs))) if runs.len() <= 8 => {
                let mut remaining = (**a).clone();
                for run in runs.iter() {
                    walked!(1);
                    remaining.remove_range(run.clone());
                }
                Self::bounded_roaring(remaining)
            }
            (Self(RowSetRepr::Roaring(_)), Self(RowSetRepr::Runs(runs))) => {
                // Subtract intervals from the actual selected runs. Expanding
                // even one gap to a Roaring treemap can dwarf the entire input.
                Self::from_normalized_runs(Self::difference_runs(&self.to_runs_vec(), runs))
            }
            (Self(RowSetRepr::Roaring(a)), Self(RowSetRepr::Roaring(b))) => {
                Self::bounded_roaring((**a).clone() - &**b)
            }
            _ => Self::bounded_roaring(&self.to_roaring() - &other.to_roaring()),
        }
    }

    /// Candidate spans can contain holes. Stream exact runs without caching
    /// a slice per set bit. Merge neighbours before testing whole-zone coverage,
    /// including across Roaring's high-word boundaries.
    pub fn visit_runs(&self, mut visit: impl FnMut(Range<u64>)) {
        let mut pending: Option<Range<u64>> = None;
        let mut push = |run: Range<u64>| {
            walked!(1);
            if run.is_empty() {
                return;
            }
            if let Some(last) = &mut pending
                && last.end == run.start
            {
                last.end = run.end;
            } else if let Some(last) = pending.replace(run) {
                visit(last);
            }
        };
        match self {
            Self(RowSetRepr::Empty) => {}
            Self(RowSetRepr::Range(run)) => push(run.clone()),
            Self(RowSetRepr::Runs(runs)) => runs.iter().cloned().for_each(push),
            Self(RowSetRepr::Indices(points)) => {
                for &row in points.iter() {
                    push(row..row.saturating_add(1));
                }
            }
            Self(RowSetRepr::Bitmap { base, mask }) => match mask.bit_buffer() {
                AllOr::None => {}
                AllOr::All => push(*base..base.saturating_add(mask.len() as u64)),
                AllOr::Some(bits) => {
                    for (start, end) in bits.set_slices() {
                        push(base.saturating_add(start as u64)..base.saturating_add(end as u64));
                    }
                }
            },
            Self(RowSetRepr::Roaring(rows)) => {
                for (high, bitmap) in rows.bitmaps() {
                    let base = u64::from(high) << 32;
                    let mut iter = bitmap.iter();
                    while let Some(run) = iter.next_range() {
                        let start = base | u64::from(*run.start());
                        let end = base | u64::from(*run.end());
                        push(start..end.saturating_add(1));
                    }
                }
            }
        }
        if let Some(last) = pending {
            visit(last);
        }
    }

    /// Materializes sorted, disjoint, non-adjacent intervals representing this `RowSet`.
    #[must_use]
    pub fn to_runs_vec(&self) -> Vec<Range<u64>> {
        if let Self(RowSetRepr::Runs(runs)) = self {
            walked!(runs.len());
            return runs.to_vec();
        }
        let mut runs = Vec::new();
        self.visit_runs(|run| runs.push(run));
        runs
    }

    fn filter_sorted_points(&self, points: &[u64], keep: bool) -> Self {
        let mut cursor = 0;
        let kept = points
            .iter()
            .copied()
            .filter(|&row| {
                let hit = match &self.0 {
                    RowSetRepr::Runs(runs) => {
                        cursor += runs[cursor..].partition_point(|r| r.end <= row);
                        runs.get(cursor).is_some_and(|r| r.start <= row)
                    }
                    RowSetRepr::Indices(ids) => {
                        cursor += ids[cursor..].partition_point(|&id| id < row);
                        ids.get(cursor) == Some(&row)
                    }
                    _ => self.contains(row),
                };
                hit == keep
            })
            .collect();
        Self::from_sorted_unique_indices(kept)
    }

    fn is_run_like(&self) -> bool {
        matches!(
            self,
            Self(RowSetRepr::Empty) | Self(RowSetRepr::Range(_)) | Self(RowSetRepr::Runs(_))
        )
    }

    fn from_normalized_runs(runs: Vec<Range<u64>>) -> Self {
        match runs.len() {
            0 => Self(RowSetRepr::Empty),
            1 => Self(RowSetRepr::Range(runs.into_iter().next().unwrap_or(0..0))),
            _ => Self(RowSetRepr::Runs(Runs::new(runs))),
        }
    }

    pub(crate) fn intersect_range(&self, range: Range<u64>) -> Self {
        if range.start >= range.end {
            return Self(RowSetRepr::Empty);
        }
        match self {
            Self(RowSetRepr::Empty) => Self(RowSetRepr::Empty),
            Self(RowSetRepr::Range(r)) => {
                Self::from_range(r.start.max(range.start)..r.end.min(range.end))
            }
            Self(RowSetRepr::Runs(runs)) => {
                let s = runs.partition_point(|r| r.end <= range.start);
                if s >= runs.len() || runs[s].start >= range.end {
                    return Self(RowSetRepr::Empty);
                }
                let e = s + runs[s..].partition_point(|r| r.start < range.end);
                let mut out = Vec::with_capacity(e - s);
                walked!(e - s);
                for r in &runs[s..e] {
                    let lo = r.start.max(range.start);
                    let hi = r.end.min(range.end);
                    if lo < hi {
                        out.push(lo..hi);
                    }
                }
                Self::from_normalized_runs(out)
            }
            Self(RowSetRepr::Bitmap { base, mask }) => {
                let len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let lo = (*base).max(range.start);
                let hi = base.saturating_add(len_u64).min(range.end);
                if lo >= hi {
                    return Self(RowSetRepr::Empty);
                }
                let Ok(s) = usize::try_from(lo - *base) else {
                    return Self(RowSetRepr::Empty);
                };
                let Ok(e) = usize::try_from(hi - *base) else {
                    return Self(RowSetRepr::Empty);
                };
                Self::bounded_mask(lo, mask.slice(s..e))
            }
            Self(RowSetRepr::Roaring(rb)) => {
                let last_incl = range.end - 1;
                let card = rb.range_cardinality(range.start..=last_incl);
                if card == 0 {
                    return Self(RowSetRepr::Empty);
                }
                if card == range.end - range.start {
                    return Self(RowSetRepr::Range(range));
                }
                if range.end - range.start <= Self::MAX_BITMAP_SPAN
                    && let Some(mask) = self.slice_to_mask(range.clone())
                {
                    return Self::bounded_mask(range.start, mask);
                }
                let mut sub = RoaringTreemap::new();
                let mut iter = rb.iter();
                iter.advance_to(range.start);
                for v in iter {
                    if v >= range.end {
                        break;
                    }
                    sub.insert(v);
                }
                Self::bounded_roaring(sub)
            }
            Self(RowSetRepr::Indices(idx)) => {
                let s = idx.partition_point(|&x| x < range.start);
                let e = s + idx[s..].partition_point(|&x| x < range.end);
                if s >= e {
                    Self(RowSetRepr::Empty)
                } else if s == 0 && e == idx.len() {
                    self.clone()
                } else {
                    Self::from_sorted_unique_indices(idx[s..e].to_vec())
                }
            }
        }
    }

    fn intersect_runs(a: &[Range<u64>], b: &[Range<u64>]) -> Vec<Range<u64>> {
        let mut out = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            walked!(1);
            let lo = a[i].start.max(b[j].start);
            let hi = a[i].end.min(b[j].end);
            if lo < hi {
                out.push(lo..hi);
            }
            if a[i].end < b[j].end {
                i += 1;
            } else {
                j += 1;
            }
        }
        out
    }

    fn union_runs(a: &[Range<u64>], b: &[Range<u64>]) -> Vec<Range<u64>> {
        let mut out: Vec<Range<u64>> = Vec::with_capacity(a.len() + b.len());
        let (mut i, mut j) = (0, 0);
        walked!(a.len() + b.len());
        let push_merge = |out: &mut Vec<Range<u64>>, r: Range<u64>| {
            if let Some(last) = out.last_mut()
                && r.start <= last.end
            {
                last.end = last.end.max(r.end);
            } else {
                out.push(r);
            }
        };
        while i < a.len() && j < b.len() {
            if a[i].start <= b[j].start {
                push_merge(&mut out, a[i].clone());
                i += 1;
            } else {
                push_merge(&mut out, b[j].clone());
                j += 1;
            }
        }
        for r in &a[i..] {
            push_merge(&mut out, r.clone());
        }
        for r in &b[j..] {
            push_merge(&mut out, r.clone());
        }
        out
    }

    fn difference_runs(a: &[Range<u64>], b: &[Range<u64>]) -> Vec<Range<u64>> {
        let mut out = Vec::with_capacity(a.len());
        let mut j = 0;
        walked!(a.len());
        for run in a {
            let mut cur = run.start;
            while j < b.len() && b[j].end <= cur {
                walked!(1);
                j += 1;
            }
            let mut k = j;
            while k < b.len() && b[k].start < run.end {
                walked!(1);
                if b[k].start > cur {
                    out.push(cur..b[k].start);
                }
                cur = cur.max(b[k].end);
                if cur >= run.end {
                    break;
                }
                k += 1;
            }
            if cur < run.end {
                out.push(cur..run.end);
            }
        }
        out
    }

    fn intersect_indices_pair(a: &[u64], b: &[u64]) -> Self {
        let mut out = Vec::with_capacity(a.len().min(b.len()));
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            match a[i].cmp(&b[j]) {
                Ordering::Less => i += 1,
                Ordering::Greater => j += 1,
                Ordering::Equal => {
                    out.push(a[i]);
                    i += 1;
                    j += 1;
                }
            }
        }
        Self::from_sorted_unique_indices(out)
    }

    fn union_indices_pair(a: &[u64], b: &[u64]) -> Self {
        let mut out = Vec::with_capacity(a.len() + b.len());
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            match a[i].cmp(&b[j]) {
                Ordering::Less => {
                    out.push(a[i]);
                    i += 1;
                }
                Ordering::Greater => {
                    out.push(b[j]);
                    j += 1;
                }
                Ordering::Equal => {
                    out.push(a[i]);
                    i += 1;
                    j += 1;
                }
            }
        }
        out.extend_from_slice(&a[i..]);
        out.extend_from_slice(&b[j..]);
        Self::from_sorted_unique_indices(out)
    }

    fn intersect_bitmaps(b1: u64, m1: &Mask, b2: u64, m2: &Mask) -> Self {
        let e1 = b1.saturating_add(u64::try_from(m1.len()).unwrap_or(0));
        let e2 = b2.saturating_add(u64::try_from(m2.len()).unwrap_or(0));
        let lo = b1.max(b2);
        let hi = e1.min(e2);
        if lo >= hi {
            return Self(RowSetRepr::Empty);
        }
        let (Ok(s1), Ok(t1), Ok(s2), Ok(t2)) = (
            usize::try_from(lo - b1),
            usize::try_from(hi - b1),
            usize::try_from(lo - b2),
            usize::try_from(hi - b2),
        ) else {
            return Self(RowSetRepr::Empty);
        };
        Self::bounded_mask(lo, &m1.slice(s1..t1) & &m2.slice(s2..t2))
    }

    fn try_union_bitmaps(b1: u64, m1: &Mask, b2: u64, m2: &Mask) -> Option<Self> {
        let e1 = b1.saturating_add(u64::try_from(m1.len()).ok()?);
        let e2 = b2.saturating_add(u64::try_from(m2.len()).ok()?);
        let lo = b1.min(b2);
        let hi = e1.max(e2);
        if b1 == b2 && m1.len() == m2.len() {
            return Some(Self::bounded_mask(b1, m1 | m2));
        }
        if hi - lo > Self::bitmap_span(m1).max(Self::bitmap_span(m2)) {
            return None;
        }
        let span = usize::try_from(hi - lo).ok()?;
        let mut words = BufferMut::<u64>::zeroed(span.div_ceil(64));
        for (base, mask) in [(b1, m1), (b2, m2)] {
            let offset = usize::try_from(base - lo).ok()?;
            let shift = offset % 64;
            let bits = mask.to_bit_buffer();
            for (idx, word) in bits
                .chunks()
                .iter_padded()
                .take(bits.len().div_ceil(64))
                .enumerate()
            {
                let pos = offset / 64 + idx;
                words[pos] |= word << shift;
                if shift != 0 && pos + 1 < words.len() {
                    words[pos + 1] |= word >> (64 - shift);
                }
            }
        }
        let bits = BitBuffer::new(words.freeze().into_byte_buffer(), span);
        Some(Self::bounded_mask(lo, Mask::from_buffer(bits)))
    }

    /// A fragmented result alone does not justify expanding the other
    /// operand into a treemap. Bound the bitmap payload by the space that
    /// would hold one u64 position per existing point.
    fn can_pack_runs(runs: &[Range<u64>], points: u64) -> bool {
        let rows = runs.iter().map(|run| run.end - run.start).sum::<u64>();
        rows <= points.saturating_mul(u64::BITS.into())
    }

    fn intersect_runs_with_roaring(runs: &[Range<u64>], rb: &RoaringTreemap) -> Self {
        let rb_len = rb.len();
        if rb_len == 0 || runs.is_empty() {
            return Self(RowSetRepr::Empty);
        }
        if rb_len <= Self::SPARSE_INDEX_MAX as u64 {
            let mut out = Vec::with_capacity(usize::try_from(rb_len).unwrap_or(0));
            let mut iter = rb.iter();
            let mut pending: Option<u64> = None;
            for run in runs {
                let mut next_val = match pending.take() {
                    Some(v) if v >= run.start => Some(v),
                    _ => {
                        iter.advance_to(run.start);
                        iter.next()
                    }
                };
                while let Some(v) = next_val {
                    if v >= run.end {
                        pending = Some(v);
                        break;
                    }
                    out.push(v);
                    next_val = iter.next();
                }
            }
            return Self::from_sorted_unique_indices(out);
        }

        let mut out_runs: Vec<Range<u64>> = Vec::new();
        let mut can_pack = None;
        let mut bitmaps = rb.bitmaps().peekable();
        for run in runs {
            if run.start >= run.end {
                continue;
            }
            let last_incl = run.end - 1;
            let start_hi = u32::try_from(run.start >> 32).unwrap_or(u32::MAX);
            let end_hi = u32::try_from(last_incl >> 32).unwrap_or(u32::MAX);
            while let Some(&(hi32, _)) = bitmaps.peek() {
                if hi32 < start_hi {
                    bitmaps.next();
                } else {
                    break;
                }
            }
            while let Some(&(hi32, bm)) = bitmaps.peek() {
                if hi32 > end_hi {
                    break;
                }
                let lo_start = if hi32 == start_hi {
                    u32::try_from(run.start & 0xFFFF_FFFF).unwrap_or(0)
                } else {
                    0
                };
                let lo_end = if hi32 == end_hi {
                    u32::try_from(last_incl & 0xFFFF_FFFF).unwrap_or(u32::MAX)
                } else {
                    u32::MAX
                };
                let base64 = u64::from(hi32) << 32;
                let mut it = bm.iter();
                it.advance_to(lo_start);
                while let Some(r32) = it.next_range() {
                    let rs = *r32.start();
                    if rs > lo_end {
                        break;
                    }
                    let s64 = (base64 | u64::from(rs.max(lo_start))).max(run.start);
                    let e64_incl = (base64 | u64::from((*r32.end()).min(lo_end))).min(last_incl);
                    let Some(e64) = e64_incl.checked_add(1) else {
                        continue;
                    };
                    if let Some(last) = out_runs.last_mut()
                        && last.end == s64
                    {
                        last.end = e64;
                    } else if out_runs.len() < 65_536
                        || !*can_pack.get_or_insert_with(|| Self::can_pack_runs(runs, rb.len()))
                    {
                        out_runs.push(s64..e64);
                    } else {
                        let mut runs_rb = RoaringTreemap::new();
                        for r in runs {
                            runs_rb.insert_range(r.clone());
                        }
                        return Self::bounded_roaring(runs_rb & rb);
                    }
                }
                if hi32 < end_hi {
                    bitmaps.next();
                } else {
                    break;
                }
            }
        }
        Self::from_normalized_runs(out_runs)
    }

    fn difference_runs_with_sorted_points(runs: &[Range<u64>], pts: &[u64]) -> Self {
        if pts.is_empty() {
            return Self::from_normalized_runs(runs.to_vec());
        }
        let mut out = Vec::with_capacity(runs.len() + pts.len());
        let mut j = 0usize;
        for run in runs {
            let mut cur = run.start;
            while j < pts.len() && pts[j] < cur {
                j += 1;
            }
            while j < pts.len() && pts[j] < run.end {
                let p = pts[j];
                if p > cur {
                    out.push(cur..p);
                }
                cur = p.saturating_add(1);
                j += 1;
                if cur >= run.end {
                    break;
                }
            }
            if cur < run.end {
                out.push(cur..run.end);
            }
        }
        Self::from_normalized_runs(out)
    }

    fn slice_roaring_to_mask(
        rb: &RoaringTreemap,
        chunk: Range<u64>,
        chunk_len: usize,
    ) -> Option<Mask> {
        let last_incl = chunk.end - 1;
        let start_hi = u32::try_from(chunk.start >> 32).unwrap_or(u32::MAX);
        let end_hi = u32::try_from(last_incl >> 32).unwrap_or(u32::MAX);

        let mut count = 0u64;
        let mut single_bm = None;
        for (hi32, bm) in rb.bitmaps() {
            if hi32 < start_hi {
                continue;
            }
            if hi32 > end_hi {
                break;
            }
            let lo_start = if hi32 == start_hi {
                u32::try_from(chunk.start & 0xFFFF_FFFF).unwrap_or(0)
            } else {
                0
            };
            let lo_end = if hi32 == end_hi {
                u32::try_from(last_incl & 0xFFFF_FFFF).unwrap_or(u32::MAX)
            } else {
                u32::MAX
            };
            let part_card = bm.range_cardinality(lo_start..=lo_end);
            if part_card > 0 && start_hi == end_hi {
                single_bm = Some((bm, lo_start, lo_end));
            }
            count += part_card;
        }

        if count == 0 {
            return None;
        }
        if count == chunk.end - chunk.start {
            return Some(Mask::new_true(chunk_len));
        }

        // Fast sparse point-index path (`<= 64` set bits).
        if count <= 64 {
            let cap = usize::try_from(count).unwrap_or(64);
            let mut indices = Vec::with_capacity(cap);
            if let Some((bm, lo_start, lo_end)) = single_bm {
                let mut it = bm.iter();
                it.advance_to(lo_start);
                for v in it {
                    if v > lo_end {
                        break;
                    }
                    if let Ok(rel) = usize::try_from(v - lo_start) {
                        indices.push(rel);
                    }
                }
            } else {
                let mut iter = rb.iter();
                iter.advance_to(chunk.start);
                for val in iter {
                    if val >= chunk.end {
                        break;
                    }
                    if let Ok(rel) = usize::try_from(val - chunk.start) {
                        indices.push(rel);
                    }
                }
            }
            return (!indices.is_empty()).then(|| Mask::from_indices(chunk_len, indices));
        }

        // Fast contiguous-run path: walk `RoaringBitmap::Iter::next_range()` in O(runs)!
        // If runs stay compact (`<= 128` intervals across the chunk), return `Mask::from_slices`
        // directly (caches slices on `MaskValues` and fills whole 64-bit words via `append_n`);
        // if runs fragment (e.g., alternating checkerboard bits), spill seamlessly into a
        // pre-zeroed `u64` word buffer using word-level bit masks!
        let max_slices = (chunk_len / 32).clamp(16, 256);
        let mut slices: Vec<(usize, usize)> = Vec::with_capacity(16);
        let mut spilled_words: Option<BufferMut<u64>> = None;

        let mut push_interval = |rel_s: usize, rel_e: usize| {
            if rel_s >= rel_e {
                return;
            }
            if let Some(ref mut words) = spilled_words {
                Self::set_word_bits(words.as_mut_slice(), rel_s, rel_e);
                return;
            }
            if let Some(last) = slices.last_mut()
                && last.1 == rel_s
            {
                last.1 = rel_e;
                return;
            }
            if slices.len() < max_slices {
                slices.push((rel_s, rel_e));
            } else {
                let mut words = BufferMut::<u64>::zeroed(chunk_len.div_ceil(64));
                let ws = words.as_mut_slice();
                for &(s, e) in &slices {
                    Self::set_word_bits(ws, s, e);
                }
                slices.clear();
                Self::set_word_bits(ws, rel_s, rel_e);
                spilled_words = Some(words);
            }
        };

        if let Some((bm, lo_start, lo_end)) = single_bm {
            let mut it = bm.iter();
            it.advance_to(lo_start);
            while let Some(r32) = it.next_range() {
                let rs = *r32.start();
                if rs > lo_end {
                    break;
                }
                let s = rs.max(lo_start);
                let e_incl = (*r32.end()).min(lo_end);
                if let (Ok(rel_s), Ok(rel_len)) = (
                    usize::try_from(s - lo_start),
                    usize::try_from(e_incl - s + 1),
                ) {
                    push_interval(rel_s, rel_s + rel_len);
                }
            }
        } else {
            for (hi32, bm) in rb.bitmaps() {
                if hi32 < start_hi {
                    continue;
                }
                if hi32 > end_hi {
                    break;
                }
                let lo_start = if hi32 == start_hi {
                    u32::try_from(chunk.start & 0xFFFF_FFFF).unwrap_or(0)
                } else {
                    0
                };
                let lo_end = if hi32 == end_hi {
                    u32::try_from(last_incl & 0xFFFF_FFFF).unwrap_or(u32::MAX)
                } else {
                    u32::MAX
                };
                let base64 = u64::from(hi32) << 32;
                let mut it = bm.iter();
                it.advance_to(lo_start);
                while let Some(r32) = it.next_range() {
                    let rs = *r32.start();
                    if rs > lo_end {
                        break;
                    }
                    let s64 = (base64 | u64::from(rs.max(lo_start))).max(chunk.start);
                    let e64_incl = (base64 | u64::from((*r32.end()).min(lo_end))).min(last_incl);
                    if let (Ok(rel_s), Ok(rel_e)) = (
                        usize::try_from(s64 - chunk.start),
                        usize::try_from(e64_incl - chunk.start + 1),
                    ) {
                        push_interval(rel_s, rel_e);
                    }
                }
            }
        }

        if let Some(words) = spilled_words {
            let mut bytes = words.into_byte_buffer();
            bytes.truncate(chunk_len.div_ceil(8));
            Some(Mask::from_buffer(BitBuffer::new(bytes.freeze(), chunk_len)))
        } else if slices.is_empty() {
            None
        } else {
            Some(Mask::from_slices(chunk_len, slices))
        }
    }

    #[inline]
    fn set_word_bits(words: &mut [u64], start_bit: usize, end_bit: usize) {
        let (sw, sr) = (start_bit / 64, start_bit % 64);
        let (ew, er) = (end_bit / 64, end_bit % 64);
        let low_mask = |n: usize| -> u64 { (1u64 << n) - 1 };
        if sw == ew {
            words[sw] |= low_mask(er) & !low_mask(sr);
            return;
        }
        words[sw] |= !low_mask(sr);
        words[sw + 1..ew].fill(u64::MAX);
        if er != 0 {
            words[ew] |= low_mask(er);
        }
    }

    fn difference_runs_with_roaring(runs: &[Range<u64>], rb: &RoaringTreemap) -> Self {
        let rb_len = rb.len();
        if rb_len == 0 || runs.is_empty() {
            return Self::from_normalized_runs(runs.to_vec());
        }
        if runs.len() == 1 {
            let r = &runs[0];
            let span = r.end.saturating_sub(r.start);
            if span == 0 {
                return Self(RowSetRepr::Empty);
            }
            if span <= Self::MAX_BITMAP_SPAN
                && let Ok(span_usize) = usize::try_from(span)
            {
                return match Self::slice_roaring_to_mask(rb, r.clone(), span_usize) {
                    None => Self(RowSetRepr::Range(r.clone())),
                    Some(rhs_mask) if rhs_mask.all_true() => Self(RowSetRepr::Empty),
                    Some(rhs_mask) => Self::bounded_mask(r.start, !&rhs_mask),
                };
            }
        }

        // O(runs) interval subtraction using `RoaringBitmap::Iter::next_range()` instead of
        // per-element `rb.iter()` or materializing a multi-million-row `RoaringTreemap`!
        let mut out: Vec<Range<u64>> = Vec::with_capacity(runs.len() + 16);
        let mut can_pack = None;
        let mut bitmaps = rb.bitmaps().peekable();
        for run in runs {
            if run.start >= run.end {
                continue;
            }
            let last_incl = run.end - 1;
            let start_hi = u32::try_from(run.start >> 32).unwrap_or(u32::MAX);
            let end_hi = u32::try_from(last_incl >> 32).unwrap_or(u32::MAX);
            let mut cur = run.start;
            let mut fragmented = false;

            while let Some(&(hi32, _)) = bitmaps.peek() {
                if hi32 < start_hi {
                    bitmaps.next();
                } else {
                    break;
                }
            }
            'parts: while let Some(&(hi32, bm)) = bitmaps.peek() {
                if hi32 > end_hi || cur >= run.end {
                    break;
                }
                let lo_start = if hi32 == start_hi {
                    u32::try_from(cur & 0xFFFF_FFFF).unwrap_or(0)
                } else {
                    0
                };
                let lo_end = if hi32 == end_hi {
                    u32::try_from(last_incl & 0xFFFF_FFFF).unwrap_or(u32::MAX)
                } else {
                    u32::MAX
                };
                let base64 = u64::from(hi32) << 32;
                let mut it = bm.iter();
                it.advance_to(lo_start);
                while let Some(r32) = it.next_range() {
                    let rs = *r32.start();
                    if rs > lo_end {
                        break;
                    }
                    let del_s = base64 | u64::from(rs);
                    let del_e_incl = (base64 | u64::from((*r32.end()).min(lo_end))).min(last_incl);
                    if del_s > cur {
                        if out.len() >= 65_536
                            && *can_pack.get_or_insert_with(|| Self::can_pack_runs(runs, rb.len()))
                        {
                            fragmented = true;
                            break 'parts;
                        }
                        out.push(cur..del_s);
                    }
                    let Some(next_cur) = del_e_incl.checked_add(1) else {
                        cur = run.end;
                        break 'parts;
                    };
                    cur = cur.max(next_cur);
                    if cur >= run.end {
                        break 'parts;
                    }
                }
                if hi32 < end_hi {
                    bitmaps.next();
                } else {
                    break;
                }
            }

            if fragmented {
                let mut runs_rb = RoaringTreemap::new();
                for r in runs {
                    runs_rb.insert_range(r.clone());
                }
                return Self::bounded_roaring(runs_rb - rb);
            }
            if cur < run.end {
                out.push(cur..run.end);
            }
        }
        Self::from_normalized_runs(out)
    }

    fn to_roaring(&self) -> RoaringTreemap {
        match self {
            Self(RowSetRepr::Empty) => RoaringTreemap::new(),
            Self(RowSetRepr::Range(r)) => {
                let mut rb = RoaringTreemap::new();
                rb.insert_range(r.clone());
                rb
            }
            Self(RowSetRepr::Runs(runs)) => {
                let mut rb = RoaringTreemap::new();
                for r in runs.iter() {
                    walked!(1);
                    rb.insert_range(r.clone());
                }
                rb
            }
            Self(RowSetRepr::Bitmap { .. }) => {
                let mut rb = RoaringTreemap::new();
                self.visit_runs(|run| {
                    rb.insert_range(run);
                });
                rb
            }
            Self(RowSetRepr::Roaring(rb)) => (**rb).clone(),
            Self(RowSetRepr::Indices(idx)) => {
                let mut rb = RoaringTreemap::new();
                for &i in idx.iter() {
                    rb.insert(i);
                }
                rb
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn make_variant(kind: u8, oracle: &BTreeSet<u64>, universe: u64) -> RowSet {
        match kind % 5 {
            0 => {
                let runs: Vec<Range<u64>> = oracle.iter().map(|&x| x..x + 1).collect();
                RowSet::from_ranges(runs)
            }
            1 => {
                let span = usize::try_from(universe).unwrap_or(0);
                let mut bits = BitBufferMut::new_unset(span);
                for &x in oracle {
                    if let Ok(idx) = usize::try_from(x)
                        && idx < span
                    {
                        bits.set(idx);
                    }
                }
                RowSet::from_mask(0, Mask::from_buffer(bits.freeze())).unwrap()
            }
            2 => {
                let mut rb = RoaringTreemap::new();
                for &x in oracle {
                    rb.insert(x);
                }
                RowSet::from_roaring(rb).unwrap()
            }
            3 => RowSet::indexed(oracle.iter().copied().collect()).unwrap(),
            _ => RowSet::from_indices(oracle.iter().copied().collect()).unwrap(),
        }
    }

    fn sample_oracle(universe: u64, permille_x10: u64, seed: u64) -> BTreeSet<u64> {
        if permille_x10 == 0 {
            return BTreeSet::new();
        }
        if permille_x10 >= 10_000 {
            return (0..universe).collect();
        }
        let mut s = seed ^ 0x9E37_79B9_7F4A_7C15;
        let mut out = BTreeSet::new();
        for row in 0..universe {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            if s % 10_000 < permille_x10 {
                out.insert(row);
            }
        }
        out
    }

    fn assert_matches_oracle(rs: &RowSet, oracle: &BTreeSet<u64>, universe: u64) {
        assert_eq!(rs.len(), u64::try_from(oracle.len()).unwrap_or(0));
        assert_eq!(rs.is_empty(), oracle.is_empty());
        let mut end = 0;
        let mut covered = 0;
        rs.try_visit_candidate_spans(|span| {
            assert!(end <= span.start && !span.is_empty() && span.end <= universe);
            end = span.end;
            covered += oracle.range(span).count();
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(covered, oracle.len());
        for chunk_start in (0..universe).step_by(257) {
            let chunk_end = (chunk_start + 257).min(universe);
            let mask = rs.slice_to_mask(chunk_start..chunk_end);
            let any_in_chunk = oracle.range(chunk_start..chunk_end).next().is_some();
            assert_eq!(mask.is_some(), any_in_chunk);
            if let Some(m) = mask {
                for r in chunk_start..chunk_end {
                    let rel = usize::try_from(r - chunk_start).unwrap_or(0);
                    assert_eq!(m.value(rel), oracle.contains(&r));
                }
            }
        }
    }

    #[test]
    fn differential_selectivities_and_variants() {
        // Selectivities: 0%, 0.1% (10/10_000), 50% (5_000/10_000), 99.9% (9_990/10_000), 100%
        let universe = 4_096u64;
        let rates = [0u64, 10, 5_000, 9_990, 10_000];
        bolero::check!()
            .with_type::<(u8, u8, u64, u64)>()
            .with_iterations(32)
            .for_each(|&(r_a, r_b, seed_a, seed_b)| {
                let oa = sample_oracle(universe, rates[usize::from(r_a) % 5], seed_a);
                let ob = sample_oracle(universe, rates[usize::from(r_b) % 5], seed_b);
                let expected_inter: BTreeSet<u64> = oa.intersection(&ob).copied().collect();
                let expected_union: BTreeSet<u64> = oa.union(&ob).copied().collect();
                let expected_diff: BTreeSet<u64> = oa.difference(&ob).copied().collect();

                for kind_a in 0..5u8 {
                    let kind_b = (kind_a + 2) % 5;
                    let rsa = make_variant(kind_a, &oa, universe);
                    let rsb = make_variant(kind_b, &ob, universe);

                    assert_matches_oracle(&rsa.intersect(&rsb), &expected_inter, universe);
                    assert_matches_oracle(&rsa.union(&rsb), &expected_union, universe);
                    assert_matches_oracle(&rsa.difference(&rsb), &expected_diff, universe);
                }
            });
    }

    #[test]
    fn fragmented_proofs_do_not_expand_the_space_between_hits() {
        let n = 1_u64 << 50;
        let count = 65_540_u64;
        let points = RowSet::from_roaring((0..count).map(|i| i * 2).collect()).unwrap();
        let domain = RowSet::from_ranges([0..n / 2, n / 2 + 1..n]);
        let residual = domain.difference(&points);
        assert_eq!(residual.len(), n - 1 - count);
        assert_eq!(domain.intersect(&points).len(), count);
        assert!(residual.contains(n - 1));
        assert!(!residual.contains(n / 2));
        assert!(!residual.contains(2 * (count - 1)));
    }

    #[test]
    fn roaring_high_64bit_boundary_and_checkerboard_spill() {
        // 1. Cross-2^32 partition boundary runs + gaps in `RoaringTreemap`.
        let boundary = 1u64 << 32;
        let mut rb = RoaringTreemap::new();
        rb.insert_range((boundary - 300)..(boundary - 100));
        rb.insert_range((boundary - 20)..(boundary + 205));
        rb.insert_range((boundary + 400)..(boundary + 900));
        let rs = RowSet::from_roaring(rb).unwrap();

        let chunk = (boundary - 350)..(boundary + 950);
        let mask = rs.slice_to_mask(chunk.clone());
        assert!(mask.is_some());
        if let Some(m) = mask {
            for r in chunk.clone() {
                let rel = usize::try_from(r - chunk.start).unwrap_or(0);
                let in_set = ((boundary - 300)..(boundary - 100)).contains(&r)
                    || ((boundary - 20)..(boundary + 205)).contains(&r)
                    || ((boundary + 400)..(boundary + 900)).contains(&r);
                assert_eq!(m.value(rel), in_set);
            }
        }
        let diff = RowSet::from_range(chunk.clone()).difference(&rs);
        assert_eq!(diff.len(), (chunk.end - chunk.start) - rs.len());

        // 2. Dense alternating checkerboard (>256 1-bit runs in an 8,192-row chunk) exercising
        //    the `spilled_words: BufferMut<u64>` word-mask fallback.
        let mut alt = RoaringTreemap::new();
        for r in (0..8_192u64).step_by(2) {
            alt.insert(r);
        }
        alt.insert(8_191);
        let alt_rs = RowSet::from_roaring(alt).unwrap();
        let mut spans = Vec::new();
        alt_rs
            .try_visit_candidate_spans(|span| {
                spans.push(span);
                Ok::<_, ()>(())
            })
            .unwrap();
        assert_eq!(spans, [0..4_096, 4_096..8_192]);
        let alt_mask = alt_rs.slice_to_mask(0..8_192);
        assert!(alt_mask.is_some());
        if let Some(m) = alt_mask {
            assert_eq!(m.true_count(), 4_097);
            for i in 0..8_192usize {
                assert_eq!(m.value(i), i % 2 == 0 || i == 8_191);
            }
        }
    }

    #[test]
    fn bitmap_and_roaring_partial_eq_handles_ptr_eq_shifted_base_and_trailing_zeros() {
        // 1. Same `Arc<MaskValues>` (`ptr_eq`) and distinct `Arc` with identical bits.
        let mut bits_a = vec![false; 256];
        bits_a[100] = true;
        bits_a[105] = true;
        bits_a[199] = true;
        let rs_a = RowSet::from_mask(1_000, Mask::from_iter(bits_a.clone())).unwrap();
        let rs_a_clone = rs_a.clone();
        let rs_a_fresh = RowSet::from_mask(1_000, Mask::from_iter(bits_a.clone())).unwrap();
        assert!(matches!(rs_a, RowSet(RowSetRepr::Bitmap { .. })));
        assert_eq!(rs_a, rs_a_clone);
        assert_eq!(rs_a, rs_a_fresh);

        // 2. Different `base` (`1_100` vs `1_000`) and different trailing zero words (`400` vs `256`)
        //    representing the exact same logical ordinals `{1100, 1105, 1199}`.
        let mut bits_shifted_padded = vec![false; 400];
        bits_shifted_padded[0] = true;
        bits_shifted_padded[5] = true;
        bits_shifted_padded[99] = true;
        let rs_shifted_padded =
            RowSet::from_mask(1_100, Mask::from_iter(bits_shifted_padded)).unwrap();
        assert!(matches!(
            rs_shifted_padded,
            RowSet(RowSetRepr::Bitmap { .. })
        ));
        assert_eq!(rs_a, rs_shifted_padded);
        assert_eq!(rs_shifted_padded, rs_a);

        // 3. Same `base`, different trailing zero words (`256` vs `384`).
        let mut bits_same_base_padded = bits_a;
        bits_same_base_padded.resize(384, false);
        let rs_same_base_padded =
            RowSet::from_mask(1_000, Mask::from_iter(bits_same_base_padded)).unwrap();
        assert_eq!(rs_a, rs_same_base_padded);
        assert_eq!(rs_same_base_padded, rs_a);

        // 4. Negative cases: same popcount (`3`), different bit positions or shifted base mismatch.
        let mut bits_diff = vec![false; 256];
        bits_diff[99] = true;
        bits_diff[105] = true;
        bits_diff[199] = true;
        let rs_diff = RowSet::from_mask(1_000, Mask::from_iter(bits_diff)).unwrap();
        assert_ne!(rs_a, rs_diff);
        let rs_wrong_base = RowSet::from_mask(
            1_101,
            Mask::from_iter([true, false, false, false, false, true, false, true]),
        )
        .unwrap();
        assert_ne!(rs_a, rs_wrong_base);

        // 5. Roaring `ptr_eq` and value equality.
        let mut rb1 = RoaringTreemap::new();
        rb1.insert(10);
        rb1.insert(100_000);
        let r1 = RowSet::from_roaring(rb1.clone()).unwrap();
        let r2 = r1.clone();
        let r3 = RowSet::from_roaring(rb1).unwrap();
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);
    }

    #[test]
    fn overlaps_range_differential_all_variants_and_boundaries() {
        let oracle = |rows: &[u64], span: Range<u64>| -> bool {
            span.start < span.end && rows.iter().any(|&r| span.start <= r && r < span.end)
        };

        let empty = RowSet::empty();
        assert!(!empty.overlaps_range(0..100));
        assert!(!empty.overlaps_range(10..10));
        #[expect(clippy::reversed_empty_ranges)]
        let rev_span = 20..10;
        assert!(!empty.overlaps_range(rev_span));

        let range_rs = RowSet::from_range(50..120);
        for (s, e) in [
            (0, 0),
            (60, 50),
            (0, 50),
            (49, 51),
            (50, 51),
            (119, 120),
            (120, 200),
            (0, 200),
        ] {
            assert_eq!(
                range_rs.overlaps_range(s..e),
                s < e && s < 120 && 50 < e,
                "range mismatch for {s}..{e}"
            );
        }

        let runs_rs = RowSet::from_ranges([10..20, 40..45, 100..200]);
        let runs_rows: Vec<u64> = (10..20).chain(40..45).chain(100..200).collect();
        for s in [0, 9, 10, 19, 20, 39, 40, 44, 45, 99, 100, 199, 200] {
            for len in [0, 1, 2, 15, 100] {
                let span = s..(s + len);
                assert_eq!(
                    runs_rs.overlaps_range(span.clone()),
                    oracle(&runs_rows, span.clone()),
                    "runs mismatch for {span:?}"
                );
            }
        }

        let idx_rows = vec![3, 17, 63, 64, 65, 127, 128, 500];
        let idx_rs = RowSet::from_indices(idx_rows.clone()).unwrap();
        for s in [
            0, 3, 4, 17, 62, 63, 64, 65, 66, 127, 128, 129, 499, 500, 501,
        ] {
            for len in [0, 1, 2, 64, 200] {
                let span = s..(s + len);
                assert_eq!(
                    idx_rs.overlaps_range(span.clone()),
                    oracle(&idx_rows, span.clone()),
                    "indices mismatch for {span:?}"
                );
            }
        }

        let mut rb = RoaringTreemap::new();
        for &r in &[
            0_u64,
            1,
            63,
            64,
            65,
            127,
            128,
            70_000,
            u64::from(u32::MAX) + 5,
        ] {
            rb.insert(r);
        }
        let rb_rows: Vec<u64> = rb.iter().collect();
        let rb_rs = RowSet::from_roaring(rb).unwrap();
        for span in [
            0..0,
            0..1,
            1..2,
            2..63,
            63..64,
            64..65,
            65..66,
            126..128,
            128..129,
            69_999..70_000,
            70_000..70_001,
            u64::from(u32::MAX)..(u64::from(u32::MAX) + 5),
            (u64::from(u32::MAX) + 5)..(u64::from(u32::MAX) + 6),
        ] {
            assert_eq!(
                rb_rs.overlaps_range(span.clone()),
                oracle(&rb_rows, span.clone()),
                "roaring mismatch for {span:?}"
            );
        }

        let n = 2048usize;
        let base = 1_000_u64;
        for selectivity_permille in [0usize, 1, 150, 500, 999, 1000] {
            let mut bits = vec![false; n];
            let mut rows = Vec::new();
            for (i, b) in bits.iter_mut().enumerate() {
                let set = match selectivity_permille {
                    0 => false,
                    1000 => true,
                    p => ((i * 131 + 17) % 1000) < p,
                };
                if set {
                    *b = true;
                    rows.push(base + i as u64);
                }
            }
            let bm_rs = RowSet::from_mask(base, Mask::from_iter(bits)).unwrap();
            let boundaries = [0_u64, 1, 7, 63, 64, 65, 127, 128, 512, 1024, 2047, 2048];
            for &b_lo in &boundaries {
                for &b_hi in &boundaries {
                    let span = (base + b_lo)..(base + b_hi);
                    assert_eq!(
                        bm_rs.overlaps_range(span.clone()),
                        oracle(&rows, span.clone()),
                        "bitmap mismatch sel={selectivity_permille} span={span:?}"
                    );
                }
            }
            assert!(!bm_rs.overlaps_range(0..base));
            assert!(!bm_rs.overlaps_range((base + n as u64)..(base + n as u64 + 100)));
        }
    }
}
