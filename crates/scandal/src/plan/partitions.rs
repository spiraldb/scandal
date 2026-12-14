//! Horizontal partitions. Only an exact concatenation has addressable child boundaries.

use std::ops::{Deref, Range};
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::{ExpansionScope, PartitionSequence, Plan, RowDomain};

/// An immutable list of physical children. The extent and boundaries are derived together,
/// so a caller cannot accidentally report an empty parent for a nonempty child.
#[derive(Clone, Debug)]
pub struct PartitionList(Arc<Partitions>);

#[derive(Debug)]
struct Partitions {
    dtype: DType,
    children: Box<[Arc<Plan>]>,
    domain: RowDomain,
    physical_row_ends: Box<[u64]>,
    /// Both files and manifests need a slot before descent. A manifest
    /// returns its provisional slot when publishing independent children.
    may_need_expansion_permit_mask: Mask,
    may_require_nested_stage: bool,
    has_lazy_nodes: bool,
    restartable: bool,
    preserves_physical_rows: bool,
}

impl Plan {
    /// Reuse requires a closed proof over the graph. Concrete leaves, callbacks
    /// and execution-bound wrappers cannot be moved to a fresh scheduler.
    pub(crate) fn is_restartable(&self) -> bool {
        match self {
            Self::Empty { .. } => true,
            Self::Lazy(node) => node.is_reusable_metadata(),
            Self::Concat(PartitionSequence::Stored(parts)) => parts.0.restartable,
            Self::Concat(PartitionSequence::OnDemand(source)) => source.is_reusable_metadata(),
            _ => false,
        }
    }

    /// Conservative descriptor summary, without inspecting any field table.
    fn may_require_nested_stage(&self) -> bool {
        match self {
            Self::Leaf(_) | Self::Empty { .. } => false,
            Self::WithFileMetadata { data, .. }
            | Self::Selected { data, .. }
            | Self::Deleted { data, .. }
            | Self::Zoned { data, .. }
            | Self::Indexed { data, .. } => data.may_require_nested_stage(),
            Self::Concat(seq) => seq.may_require_nested_stage(),
            Self::Dict { codes, values, .. } => {
                codes.may_require_nested_stage() || values.may_require_nested_stage()
            }
            Self::Lazy(_) | Self::Struct { .. } | Self::Nested(_) | Self::List { .. } => true,
        }
    }

    /// Masks and evidence leave the physical boundary unchanged.
    pub(crate) fn expansion_scope(&self) -> Option<ExpansionScope> {
        match self {
            Self::Lazy(node) => Some(node.expansion_scope()),
            Self::WithFileMetadata { data, .. }
            | Self::Selected { data, .. }
            | Self::Deleted { data, .. }
            | Self::Zoned { data, .. }
            | Self::Indexed { data, .. } => data.expansion_scope(),
            _ => None,
        }
    }

    /// An opaque directory needs capacity until it publishes its children.
    /// A resident directory can immediately admit its files independently.
    pub(crate) fn needs_expansion_permit(&self) -> bool {
        self.expansion_scope()
            .is_some_and(ExpansionScope::needs_expansion_permit)
    }

    fn may_need_expansion_permit(&self) -> bool {
        match self {
            Self::Concat(seq) => seq.may_need_expansion_permit(),
            Self::WithFileMetadata { data, .. }
            | Self::Selected { data, .. }
            | Self::Deleted { data, .. }
            | Self::Zoned { data, .. }
            | Self::Indexed { data, .. } => data.may_need_expansion_permit(),
            Self::Lazy(node) => node.expansion_scope().needs_expansion_permit(),
            _ => false,
        }
    }

    /// Concatenate like-typed partitions in physical order. Keep singleton boundaries
    /// (a host may address a file by ordinal). An empty input has the supplied type.
    pub fn try_from_partitions(dtype: DType, children: Vec<Arc<Self>>) -> VortexResult<Arc<Self>> {
        if children.is_empty() {
            return Ok(Arc::new(Self::Empty { dtype }));
        }
        let mut rows = 0_u64;
        let mut physical_row_ends = Vec::with_capacity(children.len());
        let may_need_expansion_permit_mask = Mask::from_iter(
            children
                .iter()
                .map(|child| child.may_need_expansion_permit()),
        );
        let mut may_require_nested_stage = false;
        let mut has_lazy_nodes = false;
        let mut restartable = true;
        let mut preserves_physical_rows = true;
        let mut exact = true;
        for (i, child) in children.iter().enumerate() {
            if child.dtype() != &dtype {
                vortex_bail!("partition {i} has type {}, expected {dtype}", child.dtype());
            }
            let domain = child.row_domain();
            rows = rows
                .checked_add(domain.estimated_rows())
                .ok_or_else(|| vortex_err!("partition {i} exceeds the u64 row domain"))?;
            exact &= domain.exact_rows().is_some();
            physical_row_ends.push(rows);
            may_require_nested_stage |= child.may_require_nested_stage();
            has_lazy_nodes |= child.has_lazy_nodes();
            restartable &= child.is_restartable();
            preserves_physical_rows &= child.preserves_physical_rows() && child.dtype() == &dtype;
        }
        let list = PartitionList(Arc::new(Partitions {
            may_need_expansion_permit_mask,
            may_require_nested_stage,
            has_lazy_nodes,
            restartable,
            preserves_physical_rows,
            dtype,
            children: children.into_boxed_slice(),
            domain: if exact {
                RowDomain::Exact(rows)
            } else {
                RowDomain::Estimated(rows)
            },
            physical_row_ends: physical_row_ends.into_boxed_slice(),
        }));
        Ok(Arc::new(Self::Concat(PartitionSequence::Stored(list))))
    }

    /// Reassemble partitions with an established schema and extent. Use
    /// [`Self::try_from_partitions`] when constructing a layout from external metadata.
    ///
    /// # Panics
    /// If a child has a different type or the combined extent overflows.
    #[must_use]
    #[track_caller]
    #[allow(clippy::expect_used)]
    pub fn from_partitions(dtype: DType, children: Vec<Arc<Self>>) -> Arc<Self> {
        Self::try_from_partitions(dtype, children).expect("inconsistent physical partitions")
    }
}

impl PartitionSequence {
    pub(crate) fn may_require_nested_stage(&self) -> bool {
        match self {
            Self::Stored(children) => children.0.may_require_nested_stage,
            Self::OnDemand(_) => true,
        }
    }
}

impl PartitionList {
    #[must_use]
    pub fn partition_count(&self) -> usize {
        self.0.children.len()
    }

    #[must_use]
    pub fn dtype(&self) -> &DType {
        &self.0.dtype
    }

    #[must_use]
    pub fn domain(&self) -> RowDomain {
        self.0.domain
    }

    /// Exclusive physical ends, including repeated ends for empty partitions.
    #[must_use]
    pub fn physical_row_ends(&self) -> Option<&[u64]> {
        self.domain()
            .exact_rows()
            .map(|_| self.0.physical_row_ends.as_ref())
    }

    pub(super) fn preserves_physical_rows(&self) -> bool {
        self.0.preserves_physical_rows
    }

    pub(super) fn has_lazy_nodes(&self) -> bool {
        self.0.has_lazy_nodes
    }

    pub(crate) fn partitions_that_may_need_expansion_permits(&self) -> usize {
        self.0.may_need_expansion_permit_mask.true_count()
    }

    pub(crate) fn needs_expansion_permit(&self, index: usize) -> bool {
        self.0.may_need_expansion_permit_mask.value(index)
    }

    pub(super) fn may_need_expansion_permit(&self) -> bool {
        self.partitions_that_may_need_expansion_permits() != 0
    }

    /// Scheduling offsets may be estimated. Only `physical_row_ends` and `locate`
    /// expose addresses to consumers that depend on physical positions.
    pub(crate) fn estimated_parent_row_range(&self, index: usize) -> Range<u64> {
        let start = if index == 0 {
            0
        } else {
            self.0.physical_row_ends[index - 1]
        };
        start..self.0.physical_row_ends[index]
    }

    /// Find the partition containing a physical ordinal. Empty partitions own no rows.
    #[must_use]
    pub fn locate(&self, row: u64) -> Option<(usize, Range<u64>)> {
        let physical_row_ends = self.physical_row_ends()?;
        let index = physical_row_ends.partition_point(|&end| end <= row);
        physical_row_ends.get(index)?;
        Some((index, self.estimated_parent_row_range(index)))
    }
}

impl Deref for PartitionList {
    type Target = [Arc<Plan>];

    fn deref(&self) -> &Self::Target {
        &self.0.children
    }
}

impl<'a> IntoIterator for &'a PartitionList {
    type Item = &'a Arc<Plan>;
    type IntoIter = std::slice::Iter<'a, Arc<Plan>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
