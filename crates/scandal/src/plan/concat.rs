//! Horizontal partitions. Only an exact concatenation has addressable child boundaries.

use std::ops::{Deref, Range};
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Plan, RowDomain};

/// An immutable list of physical children. The extent and boundaries are derived together,
/// so a caller cannot accidentally report an empty parent for a nonempty child.
#[derive(Clone, Debug)]
pub struct Concat(Arc<Partitions>);

#[derive(Debug)]
struct Partitions {
    dtype: DType,
    children: Box<[Arc<Plan>]>,
    domain: RowDomain,
    ends: Box<[u64]>,
    files: usize,
}

impl Plan {
    pub(crate) fn is_unopened_file(&self) -> bool {
        match self {
            Self::Lazy(node) => node.file_layout().is_none(),
            Self::Deleted { data, .. } | Self::Indexed { data, .. } => data.is_unopened_file(),
            _ => false,
        }
    }

    /// Concatenate like-typed partitions in physical order. Keep singleton boundaries
    /// (a host may address a file by ordinal). An empty input has the supplied type.
    pub fn try_concat(dtype: DType, children: Vec<Arc<Self>>) -> VortexResult<Arc<Self>> {
        for (i, child) in children.iter().enumerate() {
            if child.dtype() != &dtype {
                vortex_bail!("partition {i} has type {}, expected {dtype}", child.dtype());
            }
        }
        Self::try_concat_for_rebinding(dtype, children)
    }

    /// A table resolving each file against its own schema explicitly opts out of
    /// homogeneous typing. Ordinal validation remains mandatory.
    pub(crate) fn try_concat_for_rebinding(
        dtype: DType,
        children: Vec<Arc<Self>>,
    ) -> VortexResult<Arc<Self>> {
        if children.is_empty() {
            return Ok(Arc::new(Self::Empty { dtype }));
        }
        let mut rows = 0_u64;
        let mut ends = Vec::with_capacity(children.len());
        let mut files = 0;
        let mut exact = true;
        for (i, child) in children.iter().enumerate() {
            let domain = child.row_domain();
            rows = rows
                .checked_add(domain.estimate())
                .ok_or_else(|| vortex_err!("partition {i} exceeds the u64 row domain"))?;
            exact &= domain.exact_count().is_some();
            ends.push(rows);
            files += usize::from(child.is_unopened_file());
        }
        Ok(Arc::new(Self::Concat(Concat(Arc::new(Partitions {
            files,
            dtype,
            children: children.into_boxed_slice(),
            domain: if exact {
                RowDomain::Exact(rows)
            } else {
                RowDomain::Estimated(rows)
            },
            ends: ends.into_boxed_slice(),
        })))))
    }

    /// Reassemble partitions with an established schema and extent. Use
    /// [`Self::try_concat`] when constructing a layout from external metadata.
    ///
    /// # Panics
    /// If a child has a different type or the combined extent overflows.
    #[must_use]
    #[track_caller]
    #[allow(clippy::expect_used)]
    pub fn concat(dtype: DType, children: Vec<Arc<Self>>) -> Arc<Self> {
        Self::try_concat(dtype, children).expect("inconsistent physical partitions")
    }
}

impl Concat {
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

    pub(crate) fn unopened_files(&self) -> usize {
        self.0.files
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
        let end = *ends.get(index)?;
        Some((index, (end - self[index].row_count())..end))
    }
}

impl Deref for Concat {
    type Target = [Arc<Plan>];

    fn deref(&self) -> &Self::Target {
        &self.0.children
    }
}

impl<'a> IntoIterator for &'a Concat {
    type Item = &'a Arc<Plan>;
    type IntoIter = std::slice::Iter<'a, Arc<Plan>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
