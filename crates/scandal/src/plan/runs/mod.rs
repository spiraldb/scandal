//! Splitting a plan into runs of consecutive rows at its top-level child boundaries, so several
//! workers can each walk one run.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{Plan, PlanSequence, ScanQuery};

/// One run of a split plan: the plan of its rows and their range in the original plan.
pub type PlanRun = (Arc<Plan>, Range<u64>);

impl Plan {
    /// Keep partial child reads fallible until the consumer materializes them.
    pub(crate) fn sequence_window(inner: &Arc<dyn PlanSequence>, rows: Range<u64>) -> Arc<Self> {
        if rows.is_empty() {
            return Arc::new(Self::Empty {
                dtype: inner.dtype().clone(),
            });
        }
        let start = inner.child_index_at_row(rows.start).unwrap_or(inner.len());
        let end = inner
            .child_index_at_row(rows.end - 1)
            .map_or(inner.len(), |i| i + 1);
        Arc::new(Self::Sequence(Arc::new(SequenceSlice {
            inner: Arc::clone(inner),
            children: start..end,
            rows,
        })))
    }

    /// Splits the plan into at most `parts` runs over consecutive rows, cut at the boundaries of
    /// its top-level children and balanced by `weight`, the cost of a child's row range.
    ///
    /// A `Concat`'s children are grouped, a `Sequence` is sliced without materializing any child,
    /// and an `Indexed` root is split through its data: its evidence describes the whole plan, so
    /// the runs carry none. Any other plan is a single run.
    pub fn split_runs(
        self: &Arc<Self>,
        parts: usize,
        weight: impl Fn(Range<u64>) -> u64,
    ) -> Vec<PlanRun> {
        let whole = || vec![(Arc::clone(self), 0..self.row_count())];
        let data = match self.as_ref() {
            Self::Indexed { data, .. } => data,
            _ => self,
        };
        let children = match data.as_ref() {
            Self::Concat { children, .. } => children.len(),
            Self::Sequence(seq) => seq.len(),
            _ => return whole(),
        };
        if parts <= 1 || children <= 1 {
            return whole();
        }
        let child_rows: Vec<Range<u64>> = match data.as_ref() {
            Self::Concat { children, .. } => children
                .iter()
                .scan(0_u64, |start, child| {
                    let range = *start..*start + child.row_count();
                    *start = range.end;
                    Some(range)
                })
                .collect(),
            Self::Sequence(seq) => (0..children).map(|idx| seq.child_row_range(idx)).collect(),
            _ => return whole(),
        };
        let groups = balanced_groups(
            child_rows.iter().map(|rows| weight(rows.clone())).collect(),
            parts,
        );
        groups
            .into_iter()
            .map(|group| {
                let rows = child_rows[group.start].start..child_rows[group.end - 1].end;
                let run = match data.as_ref() {
                    Self::Concat {
                        children, dtype, ..
                    } => match &children[group.clone()] {
                        [only] => Arc::clone(only),
                        some => Arc::new(Self::Concat {
                            row_count: rows.end - rows.start,
                            dtype: dtype.clone(),
                            children: some.to_vec(),
                        }),
                    },
                    Self::Sequence(seq) => Arc::new(Self::Sequence(Arc::new(SequenceSlice {
                        inner: Arc::clone(seq),
                        children: group,
                        rows: rows.clone(),
                    }))),
                    _ => Arc::clone(data),
                };
                (run, rows)
            })
            .collect()
    }
}

/// Consecutive index ranges over `weights`, at most `parts` of them and none empty, each closing
/// once its cumulative weight reaches its even share of the total.
fn balanced_groups(weights: Vec<u64>, parts: usize) -> Vec<Range<usize>> {
    let total: u128 = weights.iter().map(|&w| u128::from(w)).sum();
    let parts = parts.min(weights.len()).max(1);
    let mut groups = Vec::with_capacity(parts);
    let (mut start, mut seen) = (0_usize, 0_u128);
    for (idx, &w) in weights.iter().enumerate() {
        seen += u128::from(w);
        let remaining_children = weights.len() - idx - 1;
        let remaining_parts = parts - groups.len() - 1;
        let share = total * (groups.len() as u128 + 1) / parts as u128;
        let must_close = remaining_children == remaining_parts;
        if remaining_parts > 0 && (seen >= share || must_close) {
            groups.push(start..idx + 1);
            start = idx + 1;
        }
    }
    if start < weights.len() {
        groups.push(start..weights.len());
    }
    groups
}

/// A contiguous range of another sequence's children, rebased to start at row 0.
#[derive(Debug)]
struct SequenceSlice {
    inner: Arc<dyn PlanSequence>,
    children: Range<usize>,
    rows: Range<u64>,
}

impl PlanSequence for SequenceSlice {
    fn len(&self) -> usize {
        self.children.len()
    }

    fn row_count(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let range = self.inner.child_row_range(self.children.start + idx);
        range.start.saturating_sub(self.rows.start)..range.end.min(self.rows.end) - self.rows.start
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let index = self.children.start + idx;
        let range = self.inner.child_row_range(index);
        let child = self.inner.materialize(index, query)?;
        if self.rows.start <= range.start && self.rows.end >= range.end {
            return Ok(child);
        }
        let start = self.rows.start.saturating_sub(range.start);
        let end = self.rows.end.min(range.end) - range.start;
        Ok(crate::split::WindowedPlan::slice(&child, start..end))
    }
}

#[cfg(test)]
mod tests;
