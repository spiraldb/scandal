//! Format-agnostic exact row-index, lazy footer loader, and per-file manifest statistics hooks
//! for [`ScandalExec`](crate::ScandalExec), [`ScandalAggExec`](crate::ScandalAggExec),
//! [`ScandalDateTruncAggExec`](crate::ScandalDateTruncAggExec), and
//! [`ScandalWaveTopKExec`](crate::rules::ScandalWaveTopKExec).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use datafusion::common::Result as DFResult;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::plan::FieldId;

use crate::provider::CachedFileMetadata;

/// Exact row-level secondary index provider (e.g. a column-scoped compact token postings
/// sidecar) attached to a [`ScandalExec`](crate::ScandalExec).
///
/// When attached, the text predicate(s) covered by this provider have already been stripped from
/// `ScandalExec::pushed_predicates`, so:
/// - `COUNT(*)` (`ScandalAggExec`) and single-bucket `date_trunc` (`ScandalDateTruncAggExec`)
///   can answer directly via [`Self::eval_counts`] without opening any data file footers;
/// - Wave-based `ORDER BY ... LIMIT K` and unordered `LIMIT K` evaluate only the 1–2 files
///   actually probed in each wave rather than all files in the table.
pub trait ExactRowIndexProvider: Send + Sync + fmt::Debug + 'static {
    /// Total number of files in the scan (matches `storage.num_files()`).
    fn num_files(&self) -> usize;

    /// Exact surviving row counts for each file index in `file_indices` (in the same order).
    fn eval_counts<'a>(
        &'a self,
        file_indices: &'a [usize],
    ) -> BoxFuture<'a, DFResult<Vec<u64>>>;

    /// Exact sorted, disjoint surviving row ranges `start..end` for each file index in
    /// `file_indices` (in the same order).
    fn eval_runs<'a>(
        &'a self,
        file_indices: &'a [usize],
    ) -> BoxFuture<'a, DFResult<Vec<Vec<Range<u64>>>>>;
}

/// On-demand file metadata / footer loader (e.g. logically-renamed Vortex footers with
/// selective `ZonedV2` zone-segment prefetching) so scans that need only 0 or 1–2 files do not
/// eagerly download footers for every surviving file in the table.
pub trait LazyFooterLoader: Send + Sync + fmt::Debug + 'static {
    /// Load (or reuse cached) [`CachedFileMetadata`] for the exact `file_indices` requested,
    /// pre-fetching `ZonedV2` segments for `needed_zone_cols`.
    fn load_files<'a>(
        &'a self,
        file_indices: &'a [usize],
        needed_zone_cols: &'a [FieldId],
    ) -> BoxFuture<'a, DFResult<Vec<CachedFileMetadata>>>;
}

/// Exact per-file `[min, max]` integer/timestamp bounds already known from the table manifest
/// with zero file-footer I/O.
#[derive(Clone, Debug, Default)]
pub struct FileManifestBounds {
    /// One map per file in `storage` order: `FieldId -> (min_i64, max_i64)` (non-null exact
    /// bounds; timestamps encoded in their Arrow `TimeUnit` native `i64` units).
    pub per_file_i64: Arc<[FxHashMap<FieldId, (i64, i64)>]>,
    /// Per-file exact physical row count (from manifest).
    pub per_file_rows: Arc<[u64]>,
}

impl FileManifestBounds {
    /// Subsets manifest bounds to the selected file indices.
    #[must_use]
    pub fn subset(&self, indices: &[usize]) -> Self {
        let per_file_i64: Vec<_> = indices
            .iter()
            .map(|&i| self.per_file_i64.get(i).cloned().unwrap_or_default())
            .collect();
        let per_file_rows: Vec<_> = indices
            .iter()
            .map(|&i| self.per_file_rows.get(i).copied().unwrap_or(0))
            .collect();
        Self {
            per_file_i64: Arc::from(per_file_i64),
            per_file_rows: Arc::from(per_file_rows),
        }
    }
}

/// Remaps file indices for a subsetted [`ExactRowIndexProvider`].
#[derive(Debug)]
pub(crate) struct SubsetExactRowIndex {
    inner: Arc<dyn ExactRowIndexProvider>,
    orig_indices: Arc<[usize]>,
}

impl SubsetExactRowIndex {
    pub(crate) fn new(inner: Arc<dyn ExactRowIndexProvider>, orig_indices: Vec<usize>) -> Self {
        Self {
            inner,
            orig_indices: Arc::from(orig_indices),
        }
    }
}

impl ExactRowIndexProvider for SubsetExactRowIndex {
    fn num_files(&self) -> usize {
        self.orig_indices.len()
    }

    fn eval_counts<'a>(
        &'a self,
        file_indices: &'a [usize],
    ) -> BoxFuture<'a, DFResult<Vec<u64>>> {
        let mapped: Vec<usize> = file_indices
            .iter()
            .filter_map(|&i| self.orig_indices.get(i).copied())
            .collect();
        Box::pin(async move { self.inner.eval_counts(&mapped).await })
    }

    fn eval_runs<'a>(
        &'a self,
        file_indices: &'a [usize],
    ) -> BoxFuture<'a, DFResult<Vec<Vec<Range<u64>>>>> {
        let mapped: Vec<usize> = file_indices
            .iter()
            .filter_map(|&i| self.orig_indices.get(i).copied())
            .collect();
        Box::pin(async move { self.inner.eval_runs(&mapped).await })
    }
}

/// Remaps file indices for a subsetted [`LazyFooterLoader`].
#[derive(Debug)]
pub(crate) struct SubsetLazyFooterLoader {
    inner: Arc<dyn LazyFooterLoader>,
    orig_indices: Arc<[usize]>,
}

impl SubsetLazyFooterLoader {
    pub(crate) fn new(inner: Arc<dyn LazyFooterLoader>, orig_indices: Vec<usize>) -> Self {
        Self {
            inner,
            orig_indices: Arc::from(orig_indices),
        }
    }
}

impl LazyFooterLoader for SubsetLazyFooterLoader {
    fn load_files<'a>(
        &'a self,
        file_indices: &'a [usize],
        needed_zone_cols: &'a [FieldId],
    ) -> BoxFuture<'a, DFResult<Vec<CachedFileMetadata>>> {
        let mapped: Vec<usize> = file_indices
            .iter()
            .filter_map(|&i| self.orig_indices.get(i).copied())
            .collect();
        Box::pin(async move { self.inner.load_files(&mapped, needed_zone_cols).await })
    }
}

/// Truncate sorted disjoint `ranges` to keep at most `limit` total rows from the start.
#[must_use]
pub fn truncate_ranges_to_limit(ranges: &[Range<u64>], limit: usize) -> Vec<Range<u64>> {
    let mut rem = limit as u64;
    let mut out = Vec::new();
    for r in ranges {
        if rem == 0 {
            break;
        }
        let len = r.end.saturating_sub(r.start);
        if len == 0 {
            continue;
        }
        let take = len.min(rem);
        out.push(r.start..r.start + take);
        rem -= take;
    }
    out
}

/// Intersect two sorted disjoint range slices.
#[must_use]
pub fn intersect_range_slices(a: &[Range<u64>], b: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        let s = a[i].start.max(b[j].start);
        let e = a[i].end.min(b[j].end);
        if s < e {
            out.push(s..e);
        }
        if a[i].end <= b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}
