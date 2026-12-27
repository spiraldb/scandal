//! Objects found while reading. A node says what the objects are called that spans number, so
//! that a plan read from a manifest brings the files it names.
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_ensure};

use super::Plan;

/// An object as a scheduler knows it: what it is called, and which of its revisions is read. The
/// same name and revision are the same bytes, in any scan.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Object {
    pub name: Vec<u8>,
    pub revision: Vec<u8>,
}

impl<const R: bool> Plan<R> {
    /// Says what objects some numbers are. A span with one of these numbers is bytes of that
    /// object, if it is of this node's own work, of a cell this node holds, or of a node below.
    /// The nearest node that lists a number says what it is, so a plan read from a manifest may
    /// number its files as it likes. A number that no node lists is one of the objects the scan
    /// was opened with.
    ///
    /// A cell's spans are numbered where the cell is declared: at the node that holds it, and
    /// otherwise at the first node that needs it.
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

    /// The objects this node lists, in the order of their numbers.
    pub fn objects(&self) -> &Arc<[(u32, Object)]> {
        &self.objects
    }
}
