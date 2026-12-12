//! A physical snapshot shared across scans.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::plan::{LazyNode, Plan};

/// Ordered files in a snapshot, built by [`super::Directory::into_layout`].
///
/// The root contains only opened metadata and descriptors for deferred opens. An unopened
/// file stays unopened here even after a scan expands it. The host can cache the resulting
/// metadata for a later snapshot. No expansion, scheduler registration or callback belongs
/// to this tree. Clones share the root.
#[derive(Clone, Debug)]
pub struct Layout {
    root: Arc<Plan>,
    file_count: usize,
}

impl Layout {
    pub(super) fn from_files(
        dtype: DType,
        files: impl ExactSizeIterator<Item = Arc<dyn LazyNode>>,
    ) -> VortexResult<Self> {
        let file_count = files.len();
        let mut rows = 0_u64;
        let mut children = Vec::with_capacity(file_count);
        for file in files {
            if !file.is_reusable_metadata() {
                vortex_bail!("layout requires reusable metadata, found an execution-bound node");
            }
            rows = rows
                .checked_add(file.row_count())
                .ok_or_else(|| vortex_err!("layout row count exceeds u64"))?;
            children.push(Arc::new(Plan::Lazy(file)));
        }
        Ok(Self {
            file_count,
            root: Self::root_for(dtype, children, rows),
        })
    }

    /// The legacy directory path also uses this shape, but can bind a host callback to
    /// individual files. Only the metadata-only path above produces a layout.
    pub(super) fn file_root(
        dtype: DType,
        files: impl Iterator<Item = Arc<dyn LazyNode>>,
    ) -> Arc<Plan> {
        let children: Vec<_> = files.map(|file| Arc::new(Plan::Lazy(file))).collect();
        let rows = children.iter().map(|child| child.row_count()).sum();
        Self::root_for(dtype, children, rows)
    }

    fn root_for(dtype: DType, mut children: Vec<Arc<Plan>>, rows: u64) -> Arc<Plan> {
        match children.len() {
            0 => Arc::new(Plan::Empty { dtype }),
            1 => children.remove(0),
            _ => Arc::new(Plan::Concat {
                row_count: rows,
                dtype,
                children,
            }),
        }
    }

    /// Input type exposed by the snapshot.
    #[must_use]
    pub fn dtype(&self) -> &DType {
        self.root.dtype()
    }

    /// Number of files, including empty files and those whose extent is still unknown.
    #[must_use]
    pub const fn file_count(&self) -> usize {
        self.file_count
    }

    /// Shared physical descriptors for metadata questions and query planning.
    #[must_use]
    pub const fn root(&self) -> &Arc<Plan> {
        &self.root
    }
}
