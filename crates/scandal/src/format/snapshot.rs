//! A physical snapshot shared across scans.

use std::sync::Arc;

use vortex_array::dtype::DType;

use crate::plan::Plan;

/// Ordered files in a snapshot, built by [`super::Directory::into_snapshot`].
///
/// The root contains only opened metadata and descriptors for deferred opens. An unopened
/// file stays unopened here even after a scan expands it. The host can cache the resulting
/// metadata for a later snapshot. No expansion, scheduler registration or callback belongs
/// to this tree. Clones share the root.
#[derive(Clone, Debug)]
pub struct DirectorySnapshot {
    root: Arc<Plan>,
    file_count: usize,
}

impl DirectorySnapshot {
    pub(super) const fn from_directory(root: Arc<Plan>, file_count: usize) -> Self {
        Self { root, file_count }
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

    /// Shared physical descriptors for metadata questions and request planning.
    #[must_use]
    pub const fn root(&self) -> &Arc<Plan> {
        &self.root
    }
}
