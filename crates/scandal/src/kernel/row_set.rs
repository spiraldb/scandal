//! Hybrid 6-variant adaptive row selection set (`0..N`) with $O(\log R)$ chunk masking.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use roaring::RoaringTreemap;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_mask::{AllOr, Mask};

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
pub enum RowSet {
    #[default]
    Empty,
    Range(Range<u64>),
    Runs(Arc<[Range<u64>]>),
    Bitmap {
        base: u64,
        mask: Mask,
    },
    Roaring(Arc<RoaringTreemap>),
    Indices(Arc<[u64]>),
}

impl PartialEq for RowSet {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        match (self, other) {
            (Self::Empty, Self::Empty) => true,
            (Self::Range(a), Self::Range(b)) => a == b,
            (Self::Runs(a), Self::Runs(b)) => a == b,
            (Self::Indices(a), Self::Indices(b)) => a == b,
            (Self::Roaring(a), Self::Roaring(b)) => Arc::ptr_eq(a, b) || a == b,
            (Self::Bitmap { base: b1, mask: m1 }, Self::Bitmap { base: b2, mask: m2 }) => {
                Self::bitmap_eq(*b1, m1, *b2, m2)
            }
            _ => self.to_runs_vec() == other.to_runs_vec(),
        }
    }
}

impl Eq for RowSet {}

impl RowSet {
    /// Threshold below which point ordinals stay in `Indices` instead of `Bitmap`/`Roaring`.
    const SPARSE_INDEX_MAX: usize = 4096;
    /// Maximum span (`hi - lo`) for materializing a single dense `Bitmap` during set algebra.
    const MAX_BITMAP_SPAN: u64 = 1 << 20;

    /// Constructs an empty `RowSet`.
    #[must_use]
    pub const fn empty() -> Self {
        Self::Empty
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
        Self::Bitmap {
            base: b1,
            mask: m1.clone(),
        }
        .to_runs_vec()
            == Self::Bitmap {
                base: b2,
                mask: m2.clone(),
            }
            .to_runs_vec()
    }

    /// Constructs a contiguous `RowSet` over `range`, normalizing empty ranges to `Empty`.
    #[must_use]
    pub fn from_range(range: Range<u64>) -> Self {
        if range.start >= range.end {
            Self::Empty
        } else {
            Self::Range(range)
        }
    }

    /// Constructs a `RowSet` from arbitrary intervals, sorting and coalescing overlaps/adjacencies.
    #[must_use]
    pub fn from_ranges<I: IntoIterator<Item = Range<u64>>>(iter: I) -> Self {
        let mut raw: Vec<Range<u64>> = iter.into_iter().filter(|r| r.start < r.end).collect();
        if raw.is_empty() {
            return Self::Empty;
        }
        // Fast path: already sorted and non-adjacent (zero extra Vec allocation!).
        if raw.windows(2).all(|w| w[0].end < w[1].start) {
            return Self::from_normalized_runs(raw);
        }
        raw.sort_unstable_by_key(|r| r.start);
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

    /// Constructs a `RowSet` from already sorted, non-empty, disjoint, non-adjacent runs.
    #[must_use]
    pub fn from_sorted_disjoint_runs(runs: Vec<Range<u64>>) -> Self {
        debug_assert!(runs.iter().all(|r| r.start < r.end));
        debug_assert!(runs.windows(2).all(|w| w[0].end < w[1].start));
        Self::from_normalized_runs(runs)
    }

    /// Constructs a `RowSet` from a chunk-local `vortex_mask::Mask` anchored at `base`.
    #[must_use]
    pub fn from_mask(base: u64, mask: Mask) -> Self {
        let mask_len = u64::try_from(mask.len()).unwrap_or(u64::MAX);
        if mask.all_false() || mask_len == 0 {
            return Self::Empty;
        }
        if mask.all_true() {
            return Self::Range(base..base.saturating_add(mask_len));
        }
        // Trim leading/trailing unset bits when the active span is tiny.
        if let (Some(first), Some(last)) = (mask.first(), mask.last()) {
            let first_u64 = u64::try_from(first).unwrap_or(0);
            let last_u64 = u64::try_from(last).unwrap_or(0);
            if mask.true_count() == (last - first + 1) {
                return Self::Range(base + first_u64..base + last_u64 + 1);
            }
        }
        Self::Bitmap { base, mask }
    }

    /// Constructs a `RowSet` from a `RoaringTreemap`.
    #[must_use]
    pub fn from_roaring(treemap: RoaringTreemap) -> Self {
        if treemap.is_empty() {
            return Self::Empty;
        }
        if let (Some(min), Some(max)) = (treemap.min(), treemap.max())
            && max - min + 1 == treemap.len()
            && max < u64::MAX
        {
            return Self::Range(min..max + 1);
        }
        Self::Roaring(Arc::new(treemap))
    }

    /// Constructs a `RowSet` from shared `Arc<RoaringTreemap>` (zero-copy DV handoff).
    #[must_use]
    pub fn from_shared_roaring(treemap: Arc<RoaringTreemap>) -> Self {
        if treemap.is_empty() {
            Self::Empty
        } else {
            Self::Roaring(treemap)
        }
    }

    /// Constructs a `RowSet` from arbitrary row indices, sorting and deduplicating.
    #[must_use]
    pub fn from_indices(mut indices: Vec<u64>) -> Self {
        if indices.is_empty() {
            return Self::Empty;
        }
        indices.sort_unstable();
        indices.dedup();
        Self::from_sorted_unique_indices(indices)
    }

    /// Constructs an adaptive `RowSet` from strictly increasing `u64` row ordinals.
    #[must_use]
    pub fn from_sorted_unique_indices(indices: Vec<u64>) -> Self {
        debug_assert!(indices.windows(2).all(|w| w[0] < w[1]));
        let Some(&first) = indices.first() else {
            return Self::Empty;
        };
        let last = indices[indices.len() - 1];
        let count = u64::try_from(indices.len()).unwrap_or(u64::MAX);
        let span = last.saturating_sub(first).saturating_add(1);

        if span == count && last < u64::MAX {
            return Self::Range(first..last + 1);
        }
        if indices.len() <= Self::SPARSE_INDEX_MAX && count * 16 < span {
            return Self::Indices(Arc::from(indices));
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
            return Self::from_mask(first, Mask::from_buffer(bits.freeze()));
        }
        let mut rb = RoaringTreemap::new();
        for idx in indices {
            rb.insert(idx);
        }
        Self::Roaring(Arc::new(rb))
    }

    /// Returns `true` if zero rows are selected.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Range(r) => r.start >= r.end,
            Self::Runs(runs) => runs.is_empty(),
            Self::Bitmap { mask, .. } => mask.all_false(),
            Self::Roaring(rb) => rb.is_empty(),
            Self::Indices(idx) => idx.is_empty(),
        }
    }

    /// Returns the exact cardinality of selected rows.
    #[must_use]
    #[inline]
    pub fn len(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Range(r) => r.end.saturating_sub(r.start),
            Self::Runs(runs) => runs.iter().map(|r| r.end - r.start).sum(),
            Self::Bitmap { mask, .. } => u64::try_from(mask.true_count()).unwrap_or(u64::MAX),
            Self::Roaring(rb) => rb.len(),
            Self::Indices(idx) => u64::try_from(idx.len()).unwrap_or(u64::MAX),
        }
    }

    /// Returns the bounding `[min..max + 1)` span if non-empty and representable as `Range<u64>`.
    #[must_use]
    pub fn bounds(&self) -> Option<Range<u64>> {
        match self {
            Self::Empty => None,
            Self::Range(r) => (r.start < r.end).then(|| r.clone()),
            Self::Runs(runs) => {
                let first = runs.first()?;
                let last = runs.last()?;
                Some(first.start..last.end)
            }
            Self::Bitmap { base, mask } => {
                let first = u64::try_from(mask.first()?).ok()?;
                let last = u64::try_from(mask.last()?).ok()?;
                Some(base.saturating_add(first)..base.saturating_add(last).saturating_add(1))
            }
            Self::Roaring(rb) => {
                let min = rb.min()?;
                let max = rb.max()?;
                Some(min..max.saturating_add(1))
            }
            Self::Indices(idx) => {
                let &first = idx.first()?;
                let &last = idx.last()?;
                Some(first..last.saturating_add(1))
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    /// Returns `true` if `row` is present in this `RowSet`.
    #[must_use]
    pub fn contains(&self, row: u64) -> bool {
        match self {
            Self::Empty => false,
            Self::Range(r) => r.contains(&row),
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= row);
                pos < runs.len() && runs[pos].start <= row
            }
            Self::Bitmap { base, mask } => {
                if row < *base {
                    return false;
                }
                let Ok(rel) = usize::try_from(row - *base) else {
                    return false;
                };
                rel < mask.len() && mask.value(rel)
            }
            Self::Roaring(rb) => rb.contains(row),
            Self::Indices(idx) => idx.binary_search(&row).is_ok(),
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
            Self::Empty => None,
            Self::Range(r) => {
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
            Self::Runs(runs) => {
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
            Self::Bitmap { base, mask } => {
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
            Self::Roaring(rb) => Self::slice_roaring_to_mask(rb, chunk, chunk_len),
            Self::Indices(indices) => {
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

    /// Returns `true` iff `self` contains at least one row `r` with `span.start <= r < span.end`.
    ///
    /// Executes with zero heap allocations across all `RowSet` variants.
    #[must_use]
    pub fn overlaps_range(&self, span: Range<u64>) -> bool {
        if span.start >= span.end {
            return false;
        }
        match self {
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    /// Computes the set intersection `self ∩ other`.
    #[must_use]
    pub fn intersect(&self, other: &Self) -> Self {
        if self.is_empty() || other.is_empty() {
            return Self::Empty;
        }
        // Disjoint bounding-box fast path.
        if let (Some(a), Some(b)) = (self.bounds(), other.bounds())
            && (a.end <= b.start || b.end <= a.start)
        {
            return Self::Empty;
        }

        match (self, other) {
            (Self::Range(a), Self::Range(b)) => {
                Self::from_range(a.start.max(b.start)..a.end.min(b.end))
            }
            (Self::Range(r), x) | (x, Self::Range(r)) => x.intersect_range(r.clone()),
            (Self::Runs(a), Self::Runs(b)) => {
                Self::from_normalized_runs(Self::intersect_runs(a, b))
            }
            (Self::Indices(a), Self::Indices(b)) => Self::intersect_indices_pair(a, b),
            (Self::Indices(idx), x) | (x, Self::Indices(idx)) => {
                let kept: Vec<u64> = idx.iter().copied().filter(|&r| x.contains(r)).collect();
                Self::from_sorted_unique_indices(kept)
            }
            (Self::Bitmap { base: b1, mask: m1 }, Self::Bitmap { base: b2, mask: m2 }) => {
                Self::intersect_bitmaps(*b1, m1, *b2, m2)
            }
            (Self::Roaring(a), Self::Roaring(b)) => Self::from_roaring((**a).clone() & &**b),
            (Self::Bitmap { base, mask }, x) | (x, Self::Bitmap { base, mask }) => {
                let len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let chunk = *base..base.saturating_add(len_u64);
                let Some(other_mask) = x.slice_to_mask(chunk) else {
                    return Self::Empty;
                };
                Self::from_mask(*base, mask & &other_mask)
            }
            (Self::Runs(runs), Self::Roaring(rb)) | (Self::Roaring(rb), Self::Runs(runs)) => {
                Self::intersect_runs_with_roaring(runs, rb)
            }
            (Self::Empty, _) | (_, Self::Empty) => Self::Empty,
        }
    }

    /// Computes the set union `self ∪ other`.
    #[must_use]
    pub fn union(&self, other: &Self) -> Self {
        if self.is_empty() {
            return other.clone();
        }
        if other.is_empty() {
            return self.clone();
        }

        match (self, other) {
            (Self::Range(a), Self::Range(b)) => {
                if a.end < b.start {
                    Self::Runs(Arc::from([a.clone(), b.clone()]))
                } else if b.end < a.start {
                    Self::Runs(Arc::from([b.clone(), a.clone()]))
                } else {
                    Self::Range(a.start.min(b.start)..a.end.max(b.end))
                }
            }
            (Self::Range(r), Self::Runs(runs)) | (Self::Runs(runs), Self::Range(r)) => {
                let mut combined = Vec::with_capacity(runs.len() + 1);
                combined.extend_from_slice(runs);
                combined.push(r.clone());
                Self::from_ranges(combined)
            }
            (Self::Runs(a), Self::Runs(b)) => Self::from_normalized_runs(Self::union_runs(a, b)),
            (Self::Indices(a), Self::Indices(b)) => Self::union_indices_pair(a, b),
            (Self::Bitmap { base: b1, mask: m1 }, Self::Bitmap { base: b2, mask: m2 }) => {
                if let Some(res) = Self::try_union_bitmaps(*b1, m1, *b2, m2) {
                    return res;
                }
                Self::from_roaring(&self.to_roaring() | &other.to_roaring())
            }
            (Self::Roaring(a), Self::Roaring(b)) => Self::from_roaring((**a).clone() | &**b),
            _ => {
                if let (Some(ba), Some(bb)) = (self.bounds(), other.bounds()) {
                    let lo = ba.start.min(bb.start);
                    let hi = ba.end.max(bb.end);
                    let span = hi.saturating_sub(lo);
                    if span <= Self::MAX_BITMAP_SPAN
                        && matches!(
                            (self, other),
                            (Self::Bitmap { .. }, _) | (_, Self::Bitmap { .. })
                        )
                        && let (Some(ma), Some(mb)) =
                            (self.slice_to_mask(lo..hi), other.slice_to_mask(lo..hi))
                    {
                        return Self::from_mask(lo, &ma | &mb);
                    }
                }
                if self.is_run_like() && other.is_run_like() {
                    return Self::from_normalized_runs(Self::union_runs(
                        &self.to_runs_vec(),
                        &other.to_runs_vec(),
                    ));
                }
                Self::from_roaring(&self.to_roaring() | &other.to_roaring())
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    /// Computes the set difference `self \ other`.
    #[must_use]
    pub fn difference(&self, other: &Self) -> Self {
        if self.is_empty() || other.is_empty() {
            return self.clone();
        }
        if let (Some(a), Some(b)) = (self.bounds(), other.bounds())
            && (a.end <= b.start || b.end <= a.start)
        {
            return self.clone();
        }

        match (self, other) {
            (Self::Range(a), Self::Range(b)) => {
                if b.start <= a.start && b.end >= a.end {
                    Self::Empty
                } else if b.start <= a.start {
                    Self::Range(b.end..a.end)
                } else if b.end >= a.end {
                    Self::Range(a.start..b.start)
                } else {
                    Self::Runs(Arc::from([a.start..b.start, b.end..a.end]))
                }
            }
            (Self::Range(a), Self::Runs(b)) => {
                Self::from_normalized_runs(Self::difference_runs(std::slice::from_ref(a), b))
            }
            (Self::Runs(a), Self::Range(b)) => {
                Self::from_normalized_runs(Self::difference_runs(a, std::slice::from_ref(b)))
            }
            (Self::Runs(a), Self::Runs(b)) => {
                Self::from_normalized_runs(Self::difference_runs(a, b))
            }
            (Self::Indices(a), x) => {
                let kept: Vec<u64> = a.iter().copied().filter(|&r| !x.contains(r)).collect();
                Self::from_sorted_unique_indices(kept)
            }
            (Self::Bitmap { base, mask }, x) => {
                let len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let chunk = *base..base.saturating_add(len_u64);
                let Some(rhs_mask) = x.slice_to_mask(chunk) else {
                    return self.clone();
                };
                Self::from_mask(*base, mask.clone().bitand_not(&rhs_mask))
            }
            (Self::Range(r), Self::Bitmap { base, mask }) => {
                if r.end - r.start <= Self::MAX_BITMAP_SPAN
                    && let Some(rhs_mask) = (Self::Bitmap {
                        base: *base,
                        mask: mask.clone(),
                    })
                    .slice_to_mask(r.clone())
                {
                    return Self::from_mask(r.start, !&rhs_mask);
                }
                Self::from_roaring(&self.to_roaring() - &other.to_roaring())
            }
            (Self::Range(r), Self::Indices(idx)) => {
                let s = idx.partition_point(|&x| x < r.start);
                let e = s + idx[s..].partition_point(|&x| x < r.end);
                Self::difference_runs_with_sorted_points(std::slice::from_ref(r), &idx[s..e])
            }
            (Self::Runs(runs), Self::Indices(idx)) => {
                Self::difference_runs_with_sorted_points(runs, idx)
            }
            (Self::Range(r), Self::Roaring(rb)) => {
                Self::difference_runs_with_roaring(std::slice::from_ref(r), rb)
            }
            (Self::Runs(runs), Self::Roaring(rb)) => Self::difference_runs_with_roaring(runs, rb),
            (Self::Roaring(a), Self::Roaring(b)) => Self::from_roaring((**a).clone() - &**b),
            _ => Self::from_roaring(&self.to_roaring() - &other.to_roaring()),
        }
    }

    /// Materializes sorted, disjoint, non-adjacent intervals representing this `RowSet`.
    #[must_use]
    pub fn to_runs_vec(&self) -> Vec<Range<u64>> {
        match self {
            Self::Empty => Vec::new(),
            Self::Range(r) => {
                if r.start < r.end {
                    vec![r.clone()]
                } else {
                    Vec::new()
                }
            }
            Self::Runs(runs) => runs.to_vec(),
            Self::Bitmap { base, mask } => match mask.slices() {
                AllOr::All => {
                    let len = u64::try_from(mask.len()).unwrap_or(0);
                    if len > 0 {
                        std::iter::once(*base..*base + len).collect()
                    } else {
                        Vec::new()
                    }
                }
                AllOr::None => Vec::new(),
                AllOr::Some(slices) => slices
                    .iter()
                    .map(|&(s, e)| {
                        let s64 = u64::try_from(s).unwrap_or(0);
                        let e64 = u64::try_from(e).unwrap_or(0);
                        *base + s64..*base + e64
                    })
                    .collect(),
            },
            Self::Roaring(rb) => {
                let mut runs: Vec<Range<u64>> = Vec::new();
                for (hi32, bm) in rb.bitmaps() {
                    let base64 = u64::from(hi32) << 32;
                    let mut it = bm.iter();
                    while let Some(r32) = it.next_range() {
                        let s = base64 | u64::from(*r32.start());
                        let e_incl = base64 | u64::from(*r32.end());
                        let Some(e) = e_incl.checked_add(1) else {
                            continue;
                        };
                        if let Some(last) = runs.last_mut()
                            && last.end == s
                        {
                            last.end = e;
                        } else {
                            runs.push(s..e);
                        }
                    }
                }
                runs
            }
            Self::Indices(idx) => {
                let mut runs: Vec<Range<u64>> = Vec::new();
                for &val in idx.iter() {
                    if let Some(last) = runs.last_mut()
                        && last.end == val
                        && val < u64::MAX
                    {
                        last.end = val + 1;
                    } else if val < u64::MAX {
                        runs.push(val..val + 1);
                    }
                }
                runs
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    fn is_run_like(&self) -> bool {
        matches!(self, Self::Empty | Self::Range(_) | Self::Runs(_))
    }

    fn from_normalized_runs(runs: Vec<Range<u64>>) -> Self {
        match runs.len() {
            0 => Self::Empty,
            1 => Self::Range(runs.into_iter().next().unwrap_or(0..0)),
            _ => Self::Runs(Arc::from(runs)),
        }
    }

    fn intersect_range(&self, range: Range<u64>) -> Self {
        if range.start >= range.end {
            return Self::Empty;
        }
        match self {
            Self::Empty => Self::Empty,
            Self::Range(r) => Self::from_range(r.start.max(range.start)..r.end.min(range.end)),
            Self::Runs(runs) => {
                let s = runs.partition_point(|r| r.end <= range.start);
                if s >= runs.len() || runs[s].start >= range.end {
                    return Self::Empty;
                }
                let e = s + runs[s..].partition_point(|r| r.start < range.end);
                let mut out = Vec::with_capacity(e - s);
                for r in &runs[s..e] {
                    let lo = r.start.max(range.start);
                    let hi = r.end.min(range.end);
                    if lo < hi {
                        out.push(lo..hi);
                    }
                }
                Self::from_normalized_runs(out)
            }
            Self::Bitmap { base, mask } => {
                let len_u64 = u64::try_from(mask.len()).unwrap_or(0);
                let lo = (*base).max(range.start);
                let hi = base.saturating_add(len_u64).min(range.end);
                if lo >= hi {
                    return Self::Empty;
                }
                let Ok(s) = usize::try_from(lo - *base) else {
                    return Self::Empty;
                };
                let Ok(e) = usize::try_from(hi - *base) else {
                    return Self::Empty;
                };
                Self::from_mask(lo, mask.slice(s..e))
            }
            Self::Roaring(rb) => {
                let last_incl = range.end - 1;
                let card = rb.range_cardinality(range.start..=last_incl);
                if card == 0 {
                    return Self::Empty;
                }
                if card == range.end - range.start {
                    return Self::Range(range);
                }
                if range.end - range.start <= Self::MAX_BITMAP_SPAN
                    && let Some(mask) = self.slice_to_mask(range.clone())
                {
                    return Self::from_mask(range.start, mask);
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
                Self::from_roaring(sub)
            }
            Self::Indices(idx) => {
                let s = idx.partition_point(|&x| x < range.start);
                let e = s + idx[s..].partition_point(|&x| x < range.end);
                if s >= e {
                    Self::Empty
                } else {
                    Self::from_sorted_unique_indices(idx[s..e].to_vec())
                }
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    fn intersect_runs(a: &[Range<u64>], b: &[Range<u64>]) -> Vec<Range<u64>> {
        let mut out = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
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
        for run in a {
            let mut cur = run.start;
            while j < b.len() && b[j].end <= cur {
                j += 1;
            }
            let mut k = j;
            while k < b.len() && b[k].start < run.end {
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
            return Self::Empty;
        }
        let (Ok(s1), Ok(t1), Ok(s2), Ok(t2)) = (
            usize::try_from(lo - b1),
            usize::try_from(hi - b1),
            usize::try_from(lo - b2),
            usize::try_from(hi - b2),
        ) else {
            return Self::Empty;
        };
        Self::from_mask(lo, &m1.slice(s1..t1) & &m2.slice(s2..t2))
    }

    fn try_union_bitmaps(b1: u64, m1: &Mask, b2: u64, m2: &Mask) -> Option<Self> {
        let e1 = b1.saturating_add(u64::try_from(m1.len()).ok()?);
        let e2 = b2.saturating_add(u64::try_from(m2.len()).ok()?);
        let lo = b1.min(b2);
        let hi = e1.max(e2);
        if hi - lo > Self::MAX_BITMAP_SPAN {
            return None;
        }
        if b1 == b2 && m1.len() == m2.len() {
            return Some(Self::from_mask(b1, m1 | m2));
        }
        let span = usize::try_from(hi - lo).ok()?;
        let pad = |base: u64, end: u64, mask: &Mask| -> Option<BitBuffer> {
            let pre = usize::try_from(base - lo).ok()?;
            let suf = usize::try_from(hi - end).ok()?;
            let mut buf = BitBufferMut::with_capacity(span);
            if pre > 0 {
                buf.append_n(false, pre);
            }
            match mask.bit_buffer() {
                AllOr::All => buf.append_n(true, mask.len()),
                AllOr::None => buf.append_n(false, mask.len()),
                AllOr::Some(b) => buf.append_buffer(b),
            }
            if suf > 0 {
                buf.append_n(false, suf);
            }
            Some(buf.freeze())
        };
        let lhs = pad(b1, e1, m1)?;
        let rhs = pad(b2, e2, m2)?;
        Some(Self::from_mask(lo, Mask::from_buffer(&lhs | &rhs)))
    }

    fn intersect_runs_with_roaring(runs: &[Range<u64>], rb: &RoaringTreemap) -> Self {
        let rb_len = rb.len();
        if rb_len == 0 || runs.is_empty() {
            return Self::Empty;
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
        for run in runs {
            if run.start >= run.end {
                continue;
            }
            let last_incl = run.end - 1;
            let start_hi = u32::try_from(run.start >> 32).unwrap_or(u32::MAX);
            let end_hi = u32::try_from(last_incl >> 32).unwrap_or(u32::MAX);
            for (hi32, bm) in rb.bitmaps() {
                if hi32 < start_hi {
                    continue;
                }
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
                    } else if out_runs.len() < 65_536 {
                        out_runs.push(s64..e64);
                    } else {
                        let mut runs_rb = RoaringTreemap::new();
                        for r in runs {
                            runs_rb.insert_range(r.clone());
                        }
                        return Self::from_roaring(runs_rb & rb);
                    }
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
                return Self::Empty;
            }
            if span <= Self::MAX_BITMAP_SPAN
                && let Ok(span_usize) = usize::try_from(span)
            {
                return match Self::slice_roaring_to_mask(rb, r.clone(), span_usize) {
                    None => Self::Range(r.clone()),
                    Some(rhs_mask) if rhs_mask.all_true() => Self::Empty,
                    Some(rhs_mask) => Self::from_mask(r.start, !&rhs_mask),
                };
            }
        }

        // O(runs) interval subtraction using `RoaringBitmap::Iter::next_range()` instead of
        // per-element `rb.iter()` or materializing a multi-million-row `RoaringTreemap`!
        let mut out: Vec<Range<u64>> = Vec::with_capacity(runs.len() + 16);
        for run in runs {
            if run.start >= run.end {
                continue;
            }
            let last_incl = run.end - 1;
            let start_hi = u32::try_from(run.start >> 32).unwrap_or(u32::MAX);
            let end_hi = u32::try_from(last_incl >> 32).unwrap_or(u32::MAX);
            let mut cur = run.start;
            let mut fragmented = false;

            'parts: for (hi32, bm) in rb.bitmaps() {
                if hi32 < start_hi {
                    continue;
                }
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
                        if out.len() >= 65_536 {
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
            }

            if fragmented {
                let mut runs_rb = RoaringTreemap::new();
                for r in runs {
                    runs_rb.insert_range(r.clone());
                }
                return Self::from_roaring(runs_rb - rb);
            }
            if cur < run.end {
                out.push(cur..run.end);
            }
        }
        Self::from_normalized_runs(out)
    }

    fn to_roaring(&self) -> RoaringTreemap {
        match self {
            Self::Empty => RoaringTreemap::new(),
            Self::Range(r) => {
                let mut rb = RoaringTreemap::new();
                rb.insert_range(r.clone());
                rb
            }
            Self::Runs(runs) => {
                let mut rb = RoaringTreemap::new();
                for r in runs.iter() {
                    rb.insert_range(r.clone());
                }
                rb
            }
            Self::Bitmap { base, mask } => {
                let mut rb = RoaringTreemap::new();
                match mask.slices() {
                    AllOr::All => {
                        let len = u64::try_from(mask.len()).unwrap_or(0);
                        rb.insert_range(*base..*base + len);
                    }
                    AllOr::None => {}
                    AllOr::Some(slices) => {
                        for &(s, e) in slices {
                            let s64 = u64::try_from(s).unwrap_or(0);
                            let e64 = u64::try_from(e).unwrap_or(0);
                            rb.insert_range(*base + s64..*base + e64);
                        }
                    }
                }
                rb
            }
            Self::Roaring(rb) => (**rb).clone(),
            Self::Indices(idx) => {
                let mut rb = RoaringTreemap::new();
                for &i in idx.iter() {
                    rb.insert(i);
                }
                rb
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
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
                RowSet::from_mask(0, Mask::from_buffer(bits.freeze()))
            }
            2 => {
                let mut rb = RoaringTreemap::new();
                for &x in oracle {
                    rb.insert(x);
                }
                RowSet::from_roaring(rb)
            }
            3 => RowSet::Indices(Arc::from(oracle.iter().copied().collect::<Vec<_>>())),
            _ => RowSet::from_sorted_unique_indices(oracle.iter().copied().collect()),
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

    /// Returns `true` iff `self` contains at least one row `r` with `span.start <= r < span.end`.
    ///
    /// Executes with zero heap allocations across all `RowSet` variants.
    #[must_use]
    pub fn overlaps_range(&self, span: Range<u64>) -> bool {
        if span.start >= span.end {
            return false;
        }
        match self {
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    #[test]
    fn differential_selectivities_and_variants() {
        // Selectivities: 0%, 0.1% (10/10_000), 50% (5_000/10_000), 99.9% (9_990/10_000), 100%
        let universe = 4_096u64;
        let rates = [0u64, 10, 5_000, 9_990, 10_000];
        for (i, &r_a) in rates.iter().enumerate() {
            for (j, &r_b) in rates.iter().enumerate() {
                let oa = sample_oracle(universe, r_a, (i as u64 + 1) * 17);
                let ob = sample_oracle(universe, r_b, (j as u64 + 1) * 31);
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    #[test]
    fn roaring_high_64bit_boundary_and_checkerboard_spill() {
        // 1. Cross-2^32 partition boundary runs + gaps in `RoaringTreemap`.
        let boundary = 1u64 << 32;
        let mut rb = RoaringTreemap::new();
        rb.insert_range((boundary - 300)..(boundary - 100));
        rb.insert_range((boundary - 20)..(boundary + 205));
        rb.insert_range((boundary + 400)..(boundary + 900));
        let rs = RowSet::from_roaring(rb);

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
        let alt_rs = RowSet::from_roaring(alt);
        let alt_mask = alt_rs.slice_to_mask(0..8_192);
        assert!(alt_mask.is_some());
        if let Some(m) = alt_mask {
            assert_eq!(m.true_count(), 4_097);
            for i in 0..8_192usize {
                assert_eq!(m.value(i), i % 2 == 0 || i == 8_191);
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
            Self::Empty => false,
            Self::Range(r) => r.start < span.end && span.start < r.end,
            Self::Runs(runs) => {
                let pos = runs.partition_point(|r| r.end <= span.start);
                runs.get(pos).is_some_and(|r| r.start < span.end)
            }
            Self::Bitmap { base, mask } => {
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
                    AllOr::Some(bits) => bits.slice(rel_lo..rel_hi).true_count() > 0,
                }
            }
            Self::Indices(idx) => {
                let pos = idx.partition_point(|&v| v < span.start);
                idx.get(pos).is_some_and(|&v| v < span.end)
            }
            Self::Roaring(rb) => rb.range_cardinality(span) > 0,
        }
    }

    #[test]
    fn bitmap_and_roaring_partial_eq_handles_ptr_eq_shifted_base_and_trailing_zeros() {
        // 1. Same `Arc<MaskValues>` (`ptr_eq`) and distinct `Arc` with identical bits.
        let mut bits_a = vec![false; 256];
        bits_a[100] = true;
        bits_a[105] = true;
        bits_a[199] = true;
        let rs_a = RowSet::from_mask(1_000, Mask::from_iter(bits_a.clone()));
        let rs_a_clone = rs_a.clone();
        let rs_a_fresh = RowSet::from_mask(1_000, Mask::from_iter(bits_a.clone()));
        assert!(matches!(rs_a, RowSet::Bitmap { .. }));
        assert_eq!(rs_a, rs_a_clone);
        assert_eq!(rs_a, rs_a_fresh);

        // 2. Different `base` (`1_100` vs `1_000`) and different trailing zero words (`400` vs `256`)
        //    representing the exact same logical ordinals `{1100, 1105, 1199}`.
        let mut bits_shifted_padded = vec![false; 400];
        bits_shifted_padded[0] = true;
        bits_shifted_padded[5] = true;
        bits_shifted_padded[99] = true;
        let rs_shifted_padded = RowSet::from_mask(1_100, Mask::from_iter(bits_shifted_padded));
        assert!(matches!(rs_shifted_padded, RowSet::Bitmap { .. }));
        assert_eq!(rs_a, rs_shifted_padded);
        assert_eq!(rs_shifted_padded, rs_a);

        // 3. Same `base`, different trailing zero words (`256` vs `384`).
        let mut bits_same_base_padded = bits_a;
        bits_same_base_padded.resize(384, false);
        let rs_same_base_padded = RowSet::from_mask(1_000, Mask::from_iter(bits_same_base_padded));
        assert_eq!(rs_a, rs_same_base_padded);
        assert_eq!(rs_same_base_padded, rs_a);

        // 4. Negative cases: same popcount (`3`), different bit positions or shifted base mismatch.
        let mut bits_diff = vec![false; 256];
        bits_diff[99] = true;
        bits_diff[105] = true;
        bits_diff[199] = true;
        let rs_diff = RowSet::from_mask(1_000, Mask::from_iter(bits_diff));
        assert_ne!(rs_a, rs_diff);
        let rs_wrong_base = RowSet::from_mask(
            1_101,
            Mask::from_iter([true, false, false, false, false, true, false, true]),
        );
        assert_ne!(rs_a, rs_wrong_base);

        // 5. Roaring `ptr_eq` and value equality.
        let mut rb1 = RoaringTreemap::new();
        rb1.insert(10);
        rb1.insert(100_000);
        let r1 = RowSet::from_roaring(rb1.clone());
        let r2 = r1.clone();
        let r3 = RowSet::from_roaring(rb1);
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);
    }

    #[test]
    fn overlaps_range_differential_all_variants_and_boundaries() {
        let oracle = |rows: &[u64], span: Range<u64>| -> bool {
            span.start < span.end && rows.iter().any(|&r| span.start <= r && r < span.end)
        };

        // Empty
        let empty = RowSet::empty();
        assert!(!empty.overlaps_range(0..100));
        assert!(!empty.overlaps_range(10..10));
        assert!(!empty.overlaps_range(20..10));

        // Range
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

        // Runs
        let runs_rs = RowSet::from_runs(vec![10..20, 40..45, 100..200]);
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

        // Indices
        let idx_rows = vec![3, 17, 63, 64, 65, 127, 128, 500];
        let idx_rs = RowSet::from_sorted_indices(idx_rows.clone());
        for s in [0, 3, 4, 17, 62, 63, 64, 65, 66, 127, 128, 129, 499, 500, 501] {
            for len in [0, 1, 2, 64, 200] {
                let span = s..(s + len);
                assert_eq!(
                    idx_rs.overlaps_range(span.clone()),
                    oracle(&idx_rows, span.clone()),
                    "indices mismatch for {span:?}"
                );
            }
        }

        // Roaring
        let mut rb = RoaringTreemap::new();
        for &r in &[0_u64, 1, 63, 64, 65, 127, 128, 70_000, u64::from(u32::MAX) + 5] {
            rb.insert(r);
        }
        let rb_rows: Vec<u64> = rb.iter().collect();
        let rb_rs = RowSet::from_roaring(rb);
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

        // Bitmap across selectivities (0%, 0.1%, 15%, 50%, 99.9%, 100%), non-zero offset,
        // and unaligned bit boundaries (0, 1, 7, 63, 64, 65, 127, 128).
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
            let bm_rs = RowSet::Bitmap {
                base,
                mask: Mask::from_iter(bits),
            };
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
            // Out-of-bounds spans before base and after base + n
            assert!(!bm_rs.overlaps_range(0..base));
            assert!(!bm_rs.overlaps_range((base + n as u64)..(base + n as u64 + 100)));
        }
    }
}
