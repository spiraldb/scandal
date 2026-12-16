//! Refine surviving windows without crossing pruned gaps.
use std::ops::Range;

use super::ChunkSplits;

const SELECTIVE_ROWS: u64 = 65_536;

impl ChunkSplits {
    /// Ordered key cuts are file-relative. Other scans can skip layout
    /// discovery when the survivors already fit a small batch.
    pub fn pruned<E>(
        windows: Vec<Range<u64>>,
        rows: u64,
        key_rows: Option<u64>,
        natural: bool,
        target: Option<u64>,
        chunks: impl FnOnce(Option<u64>) -> Result<Vec<Range<u64>>, E>,
    ) -> Result<Vec<Range<u64>>, E> {
        if let Some(key) = key_rows {
            return Ok(Self::uniform(windows, key, true));
        }
        if !natural && rows <= SELECTIVE_ROWS {
            return Ok(windows);
        }
        let chunks = chunks(if natural { None } else { target })?;
        Ok(Self::intersect(&windows, &chunks))
    }

    /// Fixed-size slices relative to each run, for layouts without a chunk map.
    #[must_use]
    pub fn fixed(windows: Vec<Range<u64>>, rows: u64, target: Option<u64>) -> Vec<Range<u64>> {
        if rows <= SELECTIVE_ROWS {
            return windows;
        }
        Self::uniform(windows, target.unwrap_or(0), false)
    }

    fn uniform(windows: Vec<Range<u64>>, target: u64, aligned: bool) -> Vec<Range<u64>> {
        if target == 0 {
            return windows;
        }
        let mut out = Vec::new();
        for win in windows {
            let mut pos = win.start;
            while pos < win.end {
                let step = if aligned {
                    target - pos % target
                } else {
                    target
                };
                let next = pos.saturating_add(step).min(win.end);
                out.push(pos..next);
                pos = next;
            }
        }
        out
    }

    fn intersect(windows: &[Range<u64>], chunks: &[Range<u64>]) -> Vec<Range<u64>> {
        let mut out = Vec::with_capacity(chunks.len());
        for win in windows {
            if win.start >= win.end {
                continue;
            }
            let mut idx = chunks.partition_point(|c| c.end <= win.start);
            while let Some(chunk) = chunks.get(idx) {
                if chunk.start >= win.end {
                    break;
                }
                let lo = win.start.max(chunk.start);
                let hi = win.end.min(chunk.end);
                if lo < hi {
                    out.push(lo..hi);
                }
                idx += 1;
            }
        }
        out
    }
}
