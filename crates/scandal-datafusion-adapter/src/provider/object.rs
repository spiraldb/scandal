//! Physical object identity and conditional reads must agree on the revision.
use std::sync::Arc;

use object_store::ObjectMeta;
use object_store::path::Path as ObjectPath;
use scandal::io::{ObjectIdentity, ObjectRevision};
use scandal_tokio::object_store_driver::object_revision;

/// Object-store snapshot registered with [`super::ScandalTableProvider`]. The cache
/// identity and conditional GETs are derived from the same immutable revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScandalObjectEntry {
    path: ObjectPath,
    size: Option<u64>,
    revision: ObjectRevision,
}

impl ScandalObjectEntry {
    /// Creates an entry with an unknown size.
    #[must_use]
    pub fn new(path: impl Into<ObjectPath>) -> Self {
        Self {
            path: path.into(),
            size: None,
            revision: ObjectRevision::Unversioned,
        }
    }

    /// Creates an entry with a known byte size.
    #[must_use]
    pub fn with_size(path: impl Into<ObjectPath>, size: u64) -> Self {
        Self {
            size: Some(size),
            ..Self::new(path)
        }
    }

    /// Assert that the path is immutable for this opaque cache token. This
    /// replaces any metadata conditions. The token is never sent to the store.
    /// An empty token leaves the path unpinned.
    #[must_use]
    pub fn with_immutable_token(mut self, token: impl Into<Arc<str>>) -> Self {
        self.revision = ObjectRevision::immutable(token);
        self
    }

    /// Capture the length and conditional read parameters from a listing or HEAD.
    #[must_use]
    pub fn from_object_meta(meta: &ObjectMeta) -> Self {
        Self::new(meta.location.clone()).with_metadata(meta)
    }

    pub(super) fn with_metadata(mut self, meta: &ObjectMeta) -> Self {
        self.size = Some(meta.size);
        if !self.revision.is_pinned() {
            self.revision = object_revision(meta);
        }
        self
    }

    /// Object path inside the backing store.
    #[must_use]
    pub fn path(&self) -> &ObjectPath {
        &self.path
    }

    /// Known object length in bytes, if available.
    #[must_use]
    pub fn size(&self) -> Option<u64> {
        self.size
    }

    /// Store validators, an explicit immutability assertion, or an unpinned path.
    #[must_use]
    pub fn revision(&self) -> &ObjectRevision {
        &self.revision
    }

    /// Identity before applying the backing store's namespace.
    #[must_use]
    pub fn object_identity(&self) -> ObjectIdentity {
        ObjectIdentity::named(self.path.as_ref()).with_revision(self.revision.clone())
    }
}

impl From<ObjectMeta> for ScandalObjectEntry {
    fn from(meta: ObjectMeta) -> Self {
        Self::from_object_meta(&meta)
    }
}

impl From<&ObjectMeta> for ScandalObjectEntry {
    fn from(meta: &ObjectMeta) -> Self {
        Self::from_object_meta(meta)
    }
}

impl From<ObjectPath> for ScandalObjectEntry {
    fn from(path: ObjectPath) -> Self {
        Self::new(path)
    }
}

impl From<(ObjectPath, u64)> for ScandalObjectEntry {
    fn from((path, size): (ObjectPath, u64)) -> Self {
        Self::with_size(path, size)
    }
}

impl From<&str> for ScandalObjectEntry {
    fn from(path: &str) -> Self {
        Self::new(ObjectPath::from(path))
    }
}

impl From<String> for ScandalObjectEntry {
    fn from(path: String) -> Self {
        Self::new(ObjectPath::from(path))
    }
}
