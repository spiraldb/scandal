//! Page-aligned cuts for independently seekable groups.

use std::ops::Range;

use scandal::kernel::ZoneGallop;
use scandal::kernel::morsel::DEFAULT_WORKERS;

#[cfg(test)]
mod tests;

const BYTE_BUDGET: u64 = 8 * 1024 * 1024;

/// Allowed subdivision of a group after required key zones have been resolved.
#[derive(Clone, Copy, Debug, Default)]
pub enum PageTarget {
    /// Balance surviving rows and projected bytes across workers.
    #[default]
    Adaptive,
    /// Preserve runs without further subdivision.
    Whole,
    /// Aim for this many values, subject to page boundaries and fanout.
    Values(u64),
}

/// One demanded column. A missing index contributes bytes but supplies no cuts.
pub struct PageColumn<'a, T> {
    /// Bytes decoded if all pages are needed.
    pub decoded: u64,
    /// Encoded payload size.
    pub encoded: u64,
    /// Values including nested elements.
    pub values: u64,
    /// Validated page starts. An empty index precludes splitting the group.
    pub starts: Option<&'a [T]>,
}

/// Projected decoding cost of one group, available before the index is loaded.
#[derive(Clone, Copy, Debug)]
pub struct PageCost {
    rows: u64,
    bytes: u64,
    fanout: u64,
}

impl PageCost {
    /// Begin with the group's physical parent row count.
    #[must_use]
    pub fn new(rows: u64) -> Self {
        Self {
            rows,
            bytes: 0,
            fanout: 1,
        }
    }

    /// Include one projected column, even when it cannot supply page starts.
    pub fn include(&mut self, decoded: u64, values: u64) {
        self.bytes = self.bytes.saturating_add(decoded);
        self.fanout = self.fanout.max(values / self.rows.max(1));
    }

    fn fits(self) -> bool {
        self.bytes <= BYTE_BUDGET && self.fanout == 1
    }
}

/// Shared by offset acquisition and subsequent window planning.
#[derive(Clone, Copy, Debug)]
pub struct PageMorsels {
    /// Concurrency available to the scan.
    pub workers: usize,
    /// How to size independent windows.
    pub target: PageTarget,
}

impl Default for PageMorsels {
    fn default() -> Self {
        Self {
            workers: DEFAULT_WORKERS,
            target: PageTarget::Adaptive,
        }
    }
}

impl PageMorsels {
    fn enough_groups(self, groups: usize) -> bool {
        groups >= self.workers.clamp(16, 64)
    }

    /// Whether unfiltered groups need optional cuts. Inspect costs lazily when
    /// the group count alone cannot establish the need for finer parallelism.
    pub fn needs_offsets(self, groups: usize, mut costs: impl Iterator<Item = PageCost>) -> bool {
        match self.target {
            PageTarget::Whole | PageTarget::Values(0) => false,
            PageTarget::Values(_) => true,
            PageTarget::Adaptive => !self.enough_groups(groups) || costs.any(|cost| !cost.fits()),
        }
    }

    /// Choose the most expensive demanded multi-page column as the anchor,
    /// then cut only inside live runs. No legal anchor means no new cuts.
    #[must_use]
    pub fn windows<'a, T: 'a>(
        self,
        runs: Vec<Range<u64>>,
        rows: u64,
        groups: usize,
        surviving_rows: u64,
        columns: impl Iterator<Item = PageColumn<'a, T>>,
        start: impl Fn(&T) -> u64,
    ) -> Vec<Range<u64>> {
        if matches!(self.target, PageTarget::Whole | PageTarget::Values(0)) {
            return runs;
        }
        let mut anchor = None;
        let mut cost = PageCost::new(rows);
        for col in columns {
            cost.include(col.decoded, col.values);
            if let Some(pages) = col.starts {
                if pages.is_empty() {
                    return runs;
                }
                let weight = col.decoded.max(col.encoded);
                if pages.len() > 1 && anchor.is_none_or(|(best, _)| weight > best) {
                    anchor = Some((weight, pages));
                }
            }
        }
        let Some((_, pages)) = anchor else {
            return runs;
        };
        let PageCost { bytes, fanout, .. } = cost;
        let min_rows = (65_536 / fanout).clamp(1, 256);
        let target = if let PageTarget::Values(n) = self.target {
            (n / fanout).max(min_rows)
        } else {
            let enough = self.enough_groups(groups) && fanout == 1;
            if self.enough_groups(groups) && cost.fits() {
                return runs;
            }
            let workers = u64::try_from(self.workers.max(1)).unwrap_or(u64::MAX);
            let row_target = ((surviving_rows / workers.saturating_mul(4)).clamp(16_384, 131_072)
                / fanout)
                .max(min_rows);
            if bytes <= BYTE_BUDGET {
                row_target
            } else {
                let byte_target = (rows / bytes.div_ceil(BYTE_BUDGET)).max(min_rows);
                if enough {
                    byte_target
                } else {
                    row_target.min(byte_target)
                }
            }
        };
        Self::split_runs(runs, pages, target, start)
    }

    /// Walk sorted live runs and page starts, skipping pruned gaps by galloping.
    #[must_use]
    pub fn split_runs<T>(
        base_runs: Vec<Range<u64>>,
        pages: &[T],
        effective_target: u64,
        start: impl Fn(&T) -> u64,
    ) -> Vec<Range<u64>> {
        if base_runs
            .iter()
            .all(|r| r.end.saturating_sub(r.start) <= effective_target)
        {
            return base_runs;
        }
        let mut windows = Vec::with_capacity(base_runs.len());
        let mut first = 0;
        for run in base_runs {
            if run.end.saturating_sub(run.start) <= effective_target {
                windows.push(run);
                continue;
            }
            let mut cur_start = run.start;
            // Each internal page start is the preceding page's end.
            // Skip pruned gaps without scanning the whole index per run.
            first = ZoneGallop::partition_point_from(first, pages.len(), |i| {
                start(&pages[i]) <= run.start
            });
            for page in &pages[first..] {
                let cut = start(page);
                if cut >= run.end {
                    break;
                }
                if cut - cur_start >= effective_target {
                    windows.push(cur_start..cut);
                    cur_start = cut;
                }
            }
            if cur_start < run.end {
                windows.push(cur_start..run.end);
            }
        }
        windows
    }
}
