//! Splitting a plan into runs of consecutive rows at its top-level child boundaries, so several
//! workers can each walk one run.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{PartitionSource, Plan, RowSequence, RowSpan, ScanQuery};
use crate::kernel::partitions::balanced_groups;

/// One run of a split plan: the plan of its rows and their range in the original plan.
pub type PlanRun = (Arc<Plan>, Range<u64>);

impl Plan {
    /// Keep partial child reads fallible until the consumer materializes them.
    pub(crate) fn sequence_window(inner: &Arc<dyn PartitionSource>, rows: Range<u64>) -> Arc<Self> {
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
        Self::from_partition_source(Arc::new(SequenceSlice {
            inner: RowSequence::OnDemand(Arc::clone(inner)),
            children: start..end,
            span: RowSpan::new(rows),
        }))
    }

    /// Splits the plan into at most `parts` runs over consecutive rows, cut at the boundaries of
    /// its top-level children. Balance by the number of rows in the supplied
    /// sorted disjoint candidate ranges, or by all rows if no ranges are known.
    /// Candidates affect scheduling only. Runs always partition the full input.
    ///
    /// Stored descriptors are grouped, on-demand sources are sliced without opening any child,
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
        let Self::RowSequence(sequence) = data.as_ref() else {
            return whole();
        };
        let children = sequence.region_count();
        if parts <= 1 || children <= 1 {
            return whole();
        }
        let ranges = |i| sequence.scheduling_range(i);
        let groups = balanced_groups(children, parts, data.row_count(), candidates, |i| {
            ranges(i).end
        });
        groups
            .into_iter()
            .map(|group| {
                let rows = ranges(group.start).start..ranges(group.end - 1).end;
                let run = match sequence {
                    RowSequence::Stored(children) => match &children[group.clone()] {
                        [only] => Arc::clone(only),
                        some => Self::from_partitions(children.dtype().clone(), some.to_vec()),
                    },
                    RowSequence::OnDemand(seq) => {
                        Self::from_partition_source(Arc::new(SequenceSlice {
                            inner: RowSequence::OnDemand(Arc::clone(seq)),
                            children: group,
                            span: RowSpan::new(rows.clone()),
                        }))
                    }
                };
                (run, rows)
            })
            .collect()
    }
}

/// A contiguous range of another sequence's children, rebased to start at row 0.
#[derive(Debug)]
struct SequenceSlice {
    inner: RowSequence,
    children: Range<usize>,
    span: RowSpan,
}

impl PartitionSource for SequenceSlice {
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
        let range = self.inner.scheduling_range(self.children.start + idx);
        self.span.to_local(range)
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let index = self.children.start + idx;
        let range = self.inner.scheduling_range(index);
        let child = self.inner.materialize(index, query)?;
        let span = RowSpan::new(range);
        let local = span.to_local(self.span.rows());
        if local == (0..span.row_count()) {
            return Ok(child);
        }
        crate::split::WindowedPlan::slice(&child, local)
    }
}

#[cfg(test)]
mod tests;
