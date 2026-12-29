//! Objects found while reading. A node says what the objects are called that spans number, so
//! that a plan read from a manifest brings the files it names.
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Children, Plan, Shape};

/// An object as a scheduler knows it: what it is called, and which of its revisions is read. The
/// same name and nonempty revision identify the same bytes in any scan. An empty revision
/// identifies only this handle in this scan.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Object {
    pub name: Vec<u8>,
    pub revision: Vec<u8>,
}

impl Plan {
    pub(crate) fn has_objects(&self) -> bool {
        !self.objects.is_empty() || self.child_objects()
    }

    pub(crate) fn child_objects(&self) -> bool {
        match &self.shape {
            Shape::Concat {
                children: Children::Resident(parts),
                ..
            } => parts.iter().any(|p| p.has_objects()),
            Shape::Deletes { child, .. } => child.has_objects(),
            _ => false,
        }
    }

    /// List the object numbers used by this directory or file and its descendants.
    /// A file can shadow directory numbers. Cells bind where they are held.
    /// Column and row-group recipes must use their file's numbering.
    ///
    /// ```compile_fail,E0599
    /// use scandal_next::plan::ColumnPlan;
    /// fn relist(column: ColumnPlan) {
    ///     let _ = column.with_objects([]);
    /// }
    /// ```
    #[track_caller]
    pub fn with_objects(
        mut self,
        objects: impl IntoIterator<Item = (u32, Object)>,
    ) -> VortexResult<Self> {
        let mut objects: Vec<_> = objects.into_iter().collect();
        objects.sort_by_key(|(number, _)| *number);
        vortex_ensure!(
            objects.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "a number names two objects at {}",
            self.origin
        );
        self.objects = objects.into();
        Ok(self)
    }

    /// A table names its files by path and assigns consecutive object numbers
    /// starting at zero. Hosts use the resulting order for reads and revisions.
    pub fn table_paths(&self) -> VortexResult<Vec<String>> {
        self.objects()
            .iter()
            .enumerate()
            .map(|(index, (number, object))| {
                vortex_ensure!(
                    index == *number as usize,
                    "non-contiguous table object {number}"
                );
                String::from_utf8(object.name.clone())
                    .map_err(|e| vortex_err!("invalid table object path: {e}"))
            })
            .collect()
    }

    /// The objects this node lists, in the order of their numbers.
    pub fn objects(&self) -> &Arc<[(u32, Object)]> {
        &self.objects
    }
}
