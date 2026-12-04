//! `Chunking` boundary planner: `Aligned { max_rows }` and `Unaligned { target_rows }`.

use std::ops::Range;

use crate::plan::Chunking;

/// Computes output batch slices `[start..end)` within `0..total_rows` according to `Chunking`.
#[derive(Debug, Default)]
pub struct ChunkPlanner;

impl ChunkPlanner {
    /// Computes chunk boundaries for `total_rows` given per-column chunk cuts and `chunking`.
    ///
    /// - `Chunking::Aligned { max_rows }`: takes the local union of `col_cuts` and sub-slices
    ///   any span exceeding `max_rows` (e.g. giant `RunEnd` runs) before canonicalization.
    /// - `Chunking::Unaligned { target_rows }`: emits fixed `target_rows` slices.
    #[must_use]
    pub fn plan_ranges(
        total_rows: usize,
        col_cuts: &[&[usize]],
        chunking: Chunking,
    ) -> Vec<Range<usize>> {
        if total_rows == 0 {
            return Vec::new();
        }
        match chunking {
            Chunking::Unaligned { target_rows } => {
                let step = target_rows.max(1);
                (0..total_rows)
                    .step_by(step)
                    .map(|start| start..(start + step).min(total_rows))
                    .collect()
            }
            Chunking::Aligned { max_rows } => {
                let cap = max_rows.max(1);
                let mut cuts =
                    Vec::with_capacity(col_cuts.iter().map(|c| c.len()).sum::<usize>() + 2);
                cuts.push(0);
                cuts.push(total_rows);
                for col in col_cuts {
                    for &cut in *col {
                        if cut > 0 && cut < total_rows {
                            cuts.push(cut);
                        }
                    }
                }
                cuts.sort_unstable();
                cuts.dedup();

                let mut out = Vec::new();
                for win in cuts.windows(2) {
                    let mut start = win[0];
                    let end = win[1];
                    while start < end {
                        let next = (start + cap).min(end);
                        out.push(start..next);
                        start = next;
                    }
                }
                out
            }
        }
    }
}
