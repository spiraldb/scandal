//! The active part of an overlap is one key page per participating source.
//! A source may retain an unread suffix across many refills of its peers.

use std::collections::BTreeMap;
use std::ops::Range;

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use super::cluster::MergeRunCursor;
use super::key::MergeKey;
use super::page::{KeyPage, PagePrefix};
use crate::kernel::prefix::safe_prefix;
use crate::kernel::{DuplicateKeyPolicy, SortOrder};
use crate::plan::ordered::OrderedWindow;

const PARTITIONS_PER_PAGE: usize = 64;
const TARGET_RESIDENT_ROWS: usize = 512 * 1024;

#[derive(Debug)]
pub(super) struct Overlap<K> {
    /// Unopened physical rows in this connected component.
    tails: Vec<(usize, Range<u64>)>,
    source_limit: usize,
    pages: Vec<Option<KeyPage<K>>>,
}

impl<K: MergeKey> Overlap<K> {
    pub fn new(ranges: BTreeMap<usize, Range<u64>>) -> Self {
        // Divide only among participating sources. Adding unrelated
        // disjoint files should not change the size of these pages.
        let active = ranges.len().max(1);
        Self {
            source_limit: (TARGET_RESIDENT_ROWS / active).max(1),
            pages: (0..ranges.len()).map(|_| None).collect(),
            tails: ranges.into_iter().collect(),
        }
    }

    pub fn refill(
        &mut self,
        runs: &[MergeRunCursor<K>],
        page_rows: usize,
    ) -> VortexResult<Vec<Option<OrderedWindow>>> {
        // The recipe reserves the high bit for combined groups.
        vortex_ensure!(
            self.tails.len() <= i32::MAX as usize,
            "too many sources for a merge recipe"
        );
        let page_rows = page_rows.min(self.source_limit);
        let mut windows = Vec::with_capacity(self.tails.len());
        for ((source, tail), page) in self.tails.iter_mut().zip(&self.pages) {
            if page.is_some() || tail.is_empty() {
                windows.push(None);
                continue;
            }
            let end = tail.end.min(tail.start.saturating_add(page_rows as u64));
            let window =
                OrderedWindow::bind(&runs[*source].plan, tail.start..end, PARTITIONS_PER_PAGE)?;
            vortex_ensure!(
                window.through > tail.start && window.through <= end,
                "ordered source failed to advance"
            );
            tail.start = window.through;
            windows.push((!window.rows.is_empty()).then_some(window));
        }
        Ok(windows)
    }

    pub fn install(&mut self, source: usize, page: KeyPage<K>) {
        debug_assert!(self.pages[source].is_none());
        self.pages[source] = Some(page);
    }

    pub fn has_page(&self, source: usize) -> bool {
        self.pages[source].is_some()
    }

    pub fn buffered_rows(&self) -> usize {
        self.pages.iter().flatten().map(KeyPage::row_count).sum()
    }

    pub fn exhausted(&self) -> bool {
        self.pages.iter().all(Option::is_none) && self.tails.iter().all(|(_, tail)| tail.is_empty())
    }

    /// An empty page with more physical rows is a dependency, not EOF.
    /// Return control so a long deleted prefix cannot monopolize a turn.
    pub fn needs_refill(&self) -> bool {
        self.pages
            .iter()
            .zip(&self.tails)
            .any(|(page, (_, tail))| page.is_none() && !tail.is_empty())
    }

    pub fn take_prefix(
        &mut self,
        duplicate_key_policy: DuplicateKeyPolicy,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Option<PagePrefix<K>>>> {
        let mut encoded = None;
        let mut counts = Vec::with_capacity(self.pages.len());
        let mut has_tail = Vec::with_capacity(self.pages.len());
        for (page, (_, tail)) in self.pages.iter().zip(&self.tails) {
            if let Some(page) = page {
                if encoded
                    .replace(page.is_encoded())
                    .is_some_and(|v| v != page.is_encoded())
                {
                    vortex_bail!("merge key extraction mixed scalar and row encodings");
                }
                counts.push(page.remaining());
            } else {
                counts.push(0);
            }
            has_tail.push(!tail.is_empty());
        }
        let cuts = safe_prefix(
            &counts,
            &has_tail,
            duplicate_key_policy,
            |(a, i), (b, j)| match (&self.pages[a], &self.pages[b]) {
                (Some(left), Some(right)) => left.compare(i, right, j, order),
                _ => unreachable!("prefix comparisons reference live rows"),
            },
        );
        let mut prefixes = Vec::with_capacity(cuts.len());
        for (page, count) in self.pages.iter_mut().zip(cuts) {
            if count == 0 {
                prefixes.push(None);
            } else if let Some(keys) = page {
                prefixes.push(Some(keys.take(count, ctx)?));
                if keys.remaining() == 0 {
                    *page = None;
                }
            } else {
                vortex_bail!("merge cut without a key page");
            }
        }
        Ok(prefixes)
    }
}
