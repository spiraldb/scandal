//! Horizontal partitions. Only an exact concatenation has addressable child boundaries.

use std::ops::{Deref, Range};
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Plan, RowDomain, RowSequence};

/// An immutable list of physical children. The extent and boundaries are derived together,
/// so a caller cannot accidentally report an empty parent for a nonempty child.
#[derive(Clone, Debug)]
pub struct PartitionList(Arc<Partitions>);

#[derive(Debug)]
struct Partitions {
    dtype: DType,
    children: Box<[Arc<Plan>]>,
    domain: RowDomain,
    ends: Box<[u64]>,
    /// Direct file visits determine which children need a grant at claim time.
    files: usize,
    /// A manifest must release its grant even when files are several runs below it.
    may_open_files: bool,
    may_require_nested_stage: bool,
    has_lazy_nodes: bool,
    preserves_physical_rows: bool,
}

impl Plan {
    /// Conservative descriptor summary, without inspecting any field table.
    fn may_require_nested_stage(&self) -> bool {
        match self {
            Self::Leaf(_) | Self::Empty { .. } => false,
            Self::Deleted { data, .. } | Self::Indexed { data, .. } => {
                data.may_require_nested_stage()
            }
            Self::RowSequence(seq) => seq.may_require_nested_stage(),
            Self::Dict { codes, values, .. } => {
                codes.may_require_nested_stage() || values.may_require_nested_stage()
            }
            Self::Lazy(_) | Self::Struct { .. } | Self::Nested(_) | Self::List { .. } => true,
        }
    }

    pub(crate) fn is_unopened_file(&self) -> bool {
        match self {
            Self::Lazy(node) => node.is_unopened_file(),
            Self::Deleted { data, .. } | Self::Indexed { data, .. } => data.is_unopened_file(),
            _ => false,
        }
    }

    fn may_open_descendant_files(&self) -> bool {
        match self {
            Self::RowSequence(seq) => seq.may_open_files(),
            Self::Deleted { data, .. } | Self::Indexed { data, .. } => {
                data.may_open_descendant_files()
            }
            Self::Lazy(node) => node
                .file_layout()
                .is_some_and(|files| files.is_unopened_file() || files.may_open_descendant_files()),
            _ => false,
        }
    }

    /// Concatenate like-typed partitions in physical order. Keep singleton boundaries
    /// (a host may address a file by ordinal). An empty input has the supplied type.
    pub fn try_from_partitions(dtype: DType, children: Vec<Arc<Self>>) -> VortexResult<Arc<Self>> {
        for (i, child) in children.iter().enumerate() {
            if child.dtype() != &dtype {
                vortex_bail!("partition {i} has type {}, expected {dtype}", child.dtype());
            }
        }
        Self::try_partitions_for_rebinding(dtype, children)
    }

    /// A table resolving each file against its own schema explicitly opts out of
    /// homogeneous typing. Ordinal validation remains mandatory.
    pub(crate) fn try_partitions_for_rebinding(
        dtype: DType,
        children: Vec<Arc<Self>>,
    ) -> VortexResult<Arc<Self>> {
        if children.is_empty() {
            return Ok(Arc::new(Self::Empty { dtype }));
        }
        let mut rows = 0_u64;
        let mut ends = Vec::with_capacity(children.len());
        let mut files = 0;
        let mut may_open_files = false;
        let mut may_require_nested_stage = false;
        let mut has_lazy_nodes = false;
        let mut preserves_physical_rows = true;
        let mut exact = true;
        for (i, child) in children.iter().enumerate() {
            let domain = child.row_domain();
            rows = rows
                .checked_add(domain.estimate())
                .ok_or_else(|| vortex_err!("partition {i} exceeds the u64 row domain"))?;
            exact &= domain.exact_count().is_some();
            ends.push(rows);
            files += usize::from(child.is_unopened_file());
            may_open_files = may_open_files || files != 0 || child.may_open_descendant_files();
            may_require_nested_stage |= child.may_require_nested_stage();
            has_lazy_nodes |= child.has_lazy_nodes();
            preserves_physical_rows &= child.preserves_physical_rows() && child.dtype() == &dtype;
        }
        let list = PartitionList(Arc::new(Partitions {
            files,
            may_open_files,
            may_require_nested_stage,
            has_lazy_nodes,
            preserves_physical_rows,
            dtype,
            children: children.into_boxed_slice(),
            domain: if exact {
                RowDomain::Exact(rows)
            } else {
                RowDomain::Estimated(rows)
            },
            ends: ends.into_boxed_slice(),
        }));
        Ok(Arc::new(Self::RowSequence(RowSequence::Stored(list))))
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

impl RowSequence {
    pub(crate) fn may_require_nested_stage(&self) -> bool {
        match self {
            Self::Stored(children) => children.0.may_require_nested_stage,
            Self::OnDemand(_) => true,
        }
    }
}

impl PartitionList {
    #[must_use]
    pub fn region_count(&self) -> usize {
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
    pub fn ends(&self) -> Option<&[u64]> {
        self.domain().exact_count().map(|_| self.0.ends.as_ref())
    }

    pub(super) fn preserves_physical_rows(&self) -> bool {
        self.0.preserves_physical_rows
    }

    pub(super) fn has_lazy_nodes(&self) -> bool {
        self.0.has_lazy_nodes
    }

    pub(crate) fn unopened_files(&self) -> usize {
        self.0.files
    }

    pub(super) fn may_open_files(&self) -> bool {
        self.0.may_open_files
    }

    /// Scheduling offsets may be estimated. Only `ends` and `locate`
    /// expose addresses to consumers that depend on physical positions.
    pub(crate) fn scheduling_range(&self, index: usize) -> Range<u64> {
        let start = if index == 0 {
            0
        } else {
            self.0.ends[index - 1]
        };
        start..self.0.ends[index]
    }

    /// Find the partition containing a physical ordinal. Empty partitions own no rows.
    #[must_use]
    pub fn locate(&self, row: u64) -> Option<(usize, Range<u64>)> {
        let ends = self.ends()?;
        let index = ends.partition_point(|&end| end <= row);
        ends.get(index)?;
        Some((index, self.scheduling_range(index)))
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
