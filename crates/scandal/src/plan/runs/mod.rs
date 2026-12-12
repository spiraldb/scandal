//! Splitting a plan into runs of consecutive rows at its top-level child boundaries, so several
//! workers can each walk one run.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{Plan, PlanSequence, RowSpan, ScanQuery};
use crate::kernel::partitions::balanced_groups;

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
        let start = inner
            .child_index_at_row(rows.start)
            .unwrap_or(inner.region_count());
        let end = inner
            .child_index_at_row(rows.end - 1)
            .map_or(inner.region_count(), |i| i + 1);
        Arc::new(Self::Sequence(Arc::new(SequenceSlice {
            inner: Arc::clone(inner),
            children: start..end,
            span: RowSpan::new(rows),
        })))
    }

    /// Splits the plan into at most `parts` runs over consecutive rows, cut at the boundaries of
    /// its top-level children. Balance by the number of rows in the supplied
    /// sorted disjoint candidate ranges, or by all rows if no ranges are known.
    /// Candidates affect scheduling only. Runs always partition the full input.
    ///
    /// A `Concat`'s children are grouped, a `Sequence` is sliced without materializing any child,
    /// and an `Indexed` root is split through its data: its evidence describes the whole plan, so
    /// the runs carry none. Any other plan is a single run.
    pub fn split_runs(
        self: &Arc<Self>,
        parts: usize,
        candidates: Option<&[Range<u64>]>,
    ) -> Vec<PlanRun> {
        let whole = || vec![(Arc::clone(self), 0..self.row_count())];
        let data = match self.as_ref() {
            Self::Indexed { data, .. } => data,
            _ => self,
        };
        let children = match data.as_ref() {
            Self::Concat(children) => children.len(),
            Self::Sequence(seq) => seq.region_count(),
            _ => return whole(),
        };
        if parts <= 1 || children <= 1 {
            return whole();
        }
        let ranges = |i| match data.as_ref() {
            Self::Concat(children) => children.scheduling_range(i),
            Self::Sequence(seq) => seq.child_row_range(i),
            _ => 0..0,
        };
        let groups = balanced_groups(children, parts, data.row_count(), candidates, |i| {
            ranges(i).end
        });
        groups
            .into_iter()
            .map(|group| {
                let rows = ranges(group.start).start..ranges(group.end - 1).end;
                let run = match data.as_ref() {
                    Self::Concat(children) => match &children[group.clone()] {
                        [only] => Arc::clone(only),
                        some => Self::concat(children.dtype().clone(), some.to_vec()),
                    },
                    Self::Sequence(seq) => Arc::new(Self::Sequence(Arc::new(SequenceSlice {
                        inner: Arc::clone(seq),
                        children: group,
                        span: RowSpan::new(rows.clone()),
                    }))),
                    _ => Arc::clone(data),
                };
                (run, rows)
            })
            .collect()
    }
}

/// A contiguous range of another sequence's children, rebased to start at row 0.
#[derive(Debug)]
struct SequenceSlice {
    inner: Arc<dyn PlanSequence>,
    children: Range<usize>,
    span: RowSpan,
}

impl PlanSequence for SequenceSlice {
    fn may_open_files(&self) -> bool {
        self.inner.may_open_files()
    }

    fn region_count(&self) -> usize {
        self.children.len()
    }

    fn row_count(&self) -> u64 {
        self.span.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let range = self.inner.child_row_range(self.children.start + idx);
        self.span.to_local(range)
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let index = self.children.start + idx;
        let range = self.inner.child_row_range(index);
        let child = self.inner.materialize(index, query)?;
        let span = RowSpan::new(range);
        let local = span.to_local(self.span.rows());
        if local == (0..span.row_count()) {
            return Ok(child);
        }
        Ok(crate::split::WindowedPlan::slice(&child, local))
    }
}

#[cfg(test)]
mod tests;
