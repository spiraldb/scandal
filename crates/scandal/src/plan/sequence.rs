//! A horizontal layout has one physical coordinate system. Storage of
//! descriptors, resolution of file metadata and traversal order are independent.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{PartitionList, PartitionSource, Plan, RowDomain, RowSet, RowSpan};
use crate::format::SubtreeDemand;

/// Consecutive physical row partitions. Both representations may contain
/// lazy children. Use the sequence methods for position-dependent work.
#[derive(Clone, Debug)]
pub enum PartitionSequence {
    /// The parent already holds the child descriptors.
    Stored(PartitionList),
    /// The format supplies each child descriptor on demand.
    OnDemand(Arc<dyn PartitionSource>),
}

impl Plan {
    /// Describe a sequence without constructing any of its children.
    #[must_use]
    pub fn from_partition_source(source: Arc<dyn PartitionSource>) -> Arc<Self> {
        Arc::new(Self::Concat(PartitionSequence::OnDemand(source)))
    }
}

impl PartitionSequence {
    #[must_use]
    pub fn partition_count(&self) -> usize {
        match self {
            Self::Stored(children) => children.partition_count(),
            Self::OnDemand(source) => source.partition_count(),
        }
    }

    #[must_use]
    pub fn domain(&self) -> RowDomain {
        match self {
            Self::Stored(children) => children.domain(),
            Self::OnDemand(source) => source
                .row_index()
                .filter(|p| p.partition_count() == source.partition_count())
                .map_or(RowDomain::Estimated(0), |index| {
                    RowDomain::Exact(index.row_count())
                }),
        }
    }

    /// Estimate for costing. Use [Self::partition_span] for addresses.
    #[must_use]
    pub fn estimated_physical_rows(&self) -> u64 {
        self.domain().estimated_rows()
    }

    #[must_use]
    pub fn dtype(&self) -> &DType {
        match self {
            Self::Stored(children) => children.dtype(),
            Self::OnDemand(source) => source.dtype(),
        }
    }

    /// Whether visiting this sequence may require independent capacity, including through nested runs.
    #[must_use]
    pub fn may_need_expansion_permit(&self) -> bool {
        match self {
            Self::Stored(children) => children.may_need_expansion_permit(),
            Self::OnDemand(source) => source.may_need_expansion_permit(),
        }
    }

    /// Scheduling can use estimates even before a file's footer arrives.
    pub(crate) fn estimated_parent_row_range(&self, index: usize) -> Range<u64> {
        match self {
            Self::Stored(children) => children.estimated_parent_row_range(index),
            Self::OnDemand(source) => source
                .row_index()
                .filter(|positions| index < positions.partition_count())
                .map_or(0..0, |positions| positions.partition_row_range(index)),
        }
    }

    /// The physical span survives pruning, even if the resolved child is empty.
    pub fn partition_span(&self, index: usize) -> VortexResult<RowSpan> {
        self.known_span(index)?
            .ok_or_else(|| vortex_err!("physical partition boundaries are still unknown"))
    }

    pub(crate) fn known_span(&self, index: usize) -> VortexResult<Option<RowSpan>> {
        if index >= self.partition_count() {
            vortex_bail!("partition {index} is outside the sequence");
        }
        let (total, range, positions) = match self {
            Self::Stored(children) => {
                let Some(total) = children.domain().exact_rows() else {
                    return Ok(None);
                };
                (total, children.estimated_parent_row_range(index), None)
            }
            Self::OnDemand(source) => {
                let Some(positions) = source.row_index() else {
                    return Ok(None);
                };
                if source.partition_count() != positions.partition_count() {
                    vortex_bail!("partition count does not match its position index");
                }
                (
                    positions.row_count(),
                    positions.partition_row_range(index),
                    Some(positions),
                )
            }
        };
        if range.start > range.end
            || range.end > total
            || (index == 0 && range.start != 0)
            || (index + 1 == self.partition_count() && range.end != total)
        {
            vortex_bail!("invalid span {range:?} for partition {index} of {total} rows");
        }
        // Stored ends are built together. A format supplies independent
        // ranges, so check both seams without enumerating other partitions.
        if let Some(source) = positions
            && ((index > 0 && source.partition_row_range(index - 1).end != range.start)
                || (index + 1 < source.partition_count()
                    && source.partition_row_range(index + 1).start != range.end))
        {
            vortex_bail!("non-contiguous span {range:?} at partition {index}");
        }
        Ok(Some(RowSpan::new(range)))
    }

    /// Find a partition by its physical position without opening any children.
    #[must_use]
    pub fn partition_index_at_row(&self, row: u64) -> Option<usize> {
        match self {
            Self::Stored(children) => children.locate(row).map(|(index, _)| index),
            Self::OnDemand(source) => source
                .row_index()
                .filter(|p| p.partition_count() == source.partition_count())?
                .partition_index_at_row(row),
        }
    }

    /// Resolve a child for positional work. An unopened directory cannot
    /// supply child-local offsets until its internal boundaries are known.
    pub fn partition_plan(
        &self,
        index: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        if self.domain().exact_rows().is_none() {
            vortex_bail!("positional materialization requires exact partition boundaries");
        }
        let child = self.discover(index, demand)?;
        if !child.has_exact_physical_rows() {
            vortex_bail!("partition {index} still has an unknown physical extent");
        }
        Ok(child)
    }

    /// Discovery can continue through a directory of unopened files.
    /// Pruning can remove a whole partition, but a nonempty child must retain
    /// its declared coordinates. Partial selection belongs in a row mask.
    pub(crate) fn discover(
        &self,
        index: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        Ok(self.discover_with_span(index, demand)?.0)
    }

    /// Keep an index's original placement even when discovery returns an
    /// empty child. A stored child already carries its own physical extent.
    pub(crate) fn discover_with_span(
        &self,
        index: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<(Arc<Plan>, Option<RowSpan>)> {
        let span = self.known_span(index)?;
        Ok((self.discover_at(index, span, demand)?, span))
    }

    /// The caller validated the seams before applying physical proofs.
    pub(crate) fn discover_at(
        &self,
        index: usize,
        span: Option<RowSpan>,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        match self {
            Self::Stored(children) => children
                .get(index)
                .cloned()
                .ok_or_else(|| vortex_err!("partition {index} is outside the sequence")),
            Self::OnDemand(source) => {
                let child = source.partition_plan(index, demand)?;
                if child.dtype() != source.dtype() {
                    vortex_bail!(
                        "partition {index} has type {}, expected {}",
                        child.dtype(),
                        source.dtype()
                    );
                }
                if let Some(span) = span
                    && let RowDomain::Exact(count) = child.row_domain()
                    && count != 0
                    && count != span.row_count()
                {
                    vortex_bail!(
                        "partition {index} declares {} rows but resolved to {:?}",
                        span.row_count(),
                        child.row_domain()
                    );
                }
                Ok(child)
            }
        }
    }

    /// A format can accelerate lookup, but a single false hit would
    /// silently remove selected rows before a worker can claim them.
    pub(crate) fn locate(&self, row: u64) -> VortexResult<(usize, RowSpan)> {
        let index = self
            .partition_index_at_row(row)
            .ok_or_else(|| vortex_err!("no partition covers physical row {row}"))?;
        let span = self.partition_span(index)?;
        if !span.parent_row_range().contains(&row) {
            vortex_bail!("invalid partition lookup for physical row {row}");
        }
        Ok((index, span))
    }

    /// Iterate only partitions touched by a selection, in physical order.
    /// Advance directly for contiguous work. Seek across sparse gaps without
    /// visiting descriptors between the hits. No child is opened here.
    pub fn selected<'a>(
        &'a self,
        rows: &'a RowSet,
    ) -> impl Iterator<Item = VortexResult<SelectedPartition<'a>>> {
        let mut next = rows.first_at_or_after(0);
        let mut adjacent = 0;
        std::iter::from_fn(move || {
            let row = next.take()?;
            let result = self.select_partition(rows, row, adjacent);
            if let Ok(part) = &result {
                adjacent = part.index + 1;
                next = rows.first_at_or_after(part.parent_row_span.parent_row_range().end);
            }
            Some(result)
        })
    }

    fn select_partition<'a>(
        &'a self,
        rows: &RowSet,
        row: u64,
        adjacent: usize,
    ) -> VortexResult<SelectedPartition<'a>> {
        let (index, span) = if adjacent < self.partition_count()
            && let span = self.partition_span(adjacent)?
            && span.parent_row_range().contains(&row)
        {
            (adjacent, span)
        } else {
            let (index, span) = self.locate(row)?;
            if index < adjacent {
                vortex_bail!("invalid partition lookup for physical row {row}");
            }
            (index, span)
        };
        Ok(SelectedPartition {
            parent: self,
            index,
            parent_row_span: span,
            local_rows: span.selection_to_local(rows),
        })
    }
}

/// A selection tied to its original physical partition. Resolving the plan is
/// separate so costing and scheduling can stop at any descriptor.
#[derive(Debug)]
pub struct SelectedPartition<'a> {
    parent: &'a PartitionSequence,
    pub(crate) index: usize,
    pub(crate) parent_row_span: RowSpan,
    /// Child-local ordinals, before applying child-local deletes.
    pub(crate) local_rows: RowSet,
}

impl SelectedPartition<'_> {
    /// Physical ordinal within the sequence.
    #[must_use]
    pub const fn index(&self) -> usize {
        self.index
    }

    /// Parent coordinates before pruning and deletes.
    #[must_use]
    pub const fn parent_row_span(&self) -> RowSpan {
        self.parent_row_span
    }

    /// Rows to read in child-local coordinates.
    #[must_use]
    pub const fn local_rows(&self) -> &RowSet {
        &self.local_rows
    }

    pub fn partition_plan(&self, demand: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.parent.partition_plan(self.index, demand)
    }
}
