//! Splitting a plan into runs of consecutive rows at its top-level child boundaries, so several
//! workers can each walk one run.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_err};

use super::{PartitionRowIndex, PartitionSequence, PartitionSource, Plan, RowSpan};
use crate::format::SubtreeDemand;
use crate::kernel::partitions::balanced_groups;

/// One run of a split plan: the plan of its rows and their range in the original plan.
pub type PlanRun = (Arc<Plan>, Range<u64>);

impl Plan {
    /// Keep partial child reads fallible until the consumer materializes them.
    pub(crate) fn sequence_window(
        sequence: &Arc<dyn PartitionSource>,
        rows: Range<u64>,
    ) -> VortexResult<Arc<Self>> {
        if rows.is_empty() {
            return Ok(Arc::new(Self::Empty {
                dtype: sequence.dtype().clone(),
            }));
        }
        let sequence = PartitionSequence::OnDemand(Arc::clone(sequence));
        let locate = |row| {
            sequence
                .partition_index_at_row(row)
                .ok_or_else(|| vortex_err!("no partition covers physical row {row}"))
        };
        let start = locate(rows.start)?;
        let end = locate(rows.end - 1)?;
        Ok(Self::from_partition_source(Arc::new(SequenceSlice {
            sequence,
            children: start..end + 1,
            span: RowSpan::new(rows),
        })))
    }

    /// Splits the plan into at most `parts` runs over consecutive rows, cut at the boundaries of
    /// its top-level children. Balance by the number of rows in the supplied
    /// sorted disjoint candidate ranges, or by all rows if no ranges are known.
    /// Candidates affect scheduling only. Runs always partition the full input.
    ///
    /// Group stored descriptors and slice on-demand sources without opening any child.
    /// Splitting a sequence drops root `Zoned`, `Indexed` and `WithFileMetadata` wrappers
    /// because they describe the whole input. Other plans stay intact. Expand directories
    /// with unknown physical boundaries before requesting runs.
    pub fn split_runs(
        self: &Arc<Self>,
        parts: usize,
        candidates: Option<&[Range<u64>]>,
    ) -> VortexResult<Vec<PlanRun>> {
        let total = self
            .row_domain()
            .exact_rows()
            .ok_or_else(|| vortex_err!("splitting runs requires exact physical positions"))?;
        let whole = || Ok(vec![(Arc::clone(self), 0..total)]);
        let mut data = self;
        while let Self::Zoned { data: child, .. }
        | Self::Indexed { data: child, .. }
        | Self::WithFileMetadata { data: child, .. } = data.as_ref()
        {
            data = child;
        }
        let Self::Concat(sequence) = data.as_ref() else {
            return whole();
        };
        let children = sequence.partition_count();
        if parts <= 1 || children <= 1 {
            return whole();
        }
        let groups = balanced_groups(children, parts, total, candidates, |i| {
            sequence.estimated_parent_row_range(i).end
        });
        groups
            .into_iter()
            .map(|group| {
                let rows = sequence
                    .partition_span(group.start)?
                    .parent_row_range()
                    .start
                    ..sequence
                        .partition_span(group.end - 1)?
                        .parent_row_range()
                        .end;
                let run = match sequence {
                    PartitionSequence::Stored(children) => match &children[group.clone()] {
                        [only] => Arc::clone(only),
                        some => Self::from_partitions(children.dtype().clone(), some.to_vec()),
                    },
                    PartitionSequence::OnDemand(seq) => {
                        Self::from_partition_source(Arc::new(SequenceSlice {
                            sequence: PartitionSequence::OnDemand(Arc::clone(seq)),
                            children: group,
                            span: RowSpan::new(rows.clone()),
                        }))
                    }
                };
                Ok((run, rows))
            })
            .collect()
    }
}

/// A contiguous range of another sequence's children, rebased to start at row 0.
#[derive(Debug)]
struct SequenceSlice {
    sequence: PartitionSequence,
    children: Range<usize>,
    span: RowSpan,
}

impl PartitionSource for SequenceSlice {
    fn is_chunk_sequence(&self) -> bool {
        matches!(&self.sequence, PartitionSequence::OnDemand(source) if source.is_chunk_sequence())
    }

    fn may_need_expansion_permit(&self) -> bool {
        self.sequence.may_need_expansion_permit()
    }

    fn partition_count(&self) -> usize {
        self.children.len()
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        self.sequence
            .domain()
            .exact_rows()
            .map(|_| self as &dyn PartitionRowIndex)
    }

    fn dtype(&self) -> &DType {
        self.sequence.dtype()
    }

    fn partition_plan(
        &self,
        idx: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        let index = self.children.start + idx;
        let span = self.sequence.partition_span(index)?;
        let child = self.sequence.partition_plan(index, demand)?;
        let local = span.range_to_local(self.span.parent_row_range());
        if local == (0..span.row_count()) {
            return Ok(child);
        }
        crate::split::WindowedPlan::slice(&child, local)
    }
}

impl PartitionRowIndex for SequenceSlice {
    fn row_count(&self) -> u64 {
        self.span.row_count()
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        let range = self
            .sequence
            .estimated_parent_row_range(self.children.start + idx);
        self.span.range_to_local(range)
    }
}

#[cfg(test)]
mod tests;
