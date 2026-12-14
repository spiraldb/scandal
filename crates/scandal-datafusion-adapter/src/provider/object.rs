//! Physical object identity and conditional reads must agree on the revision.
use std::sync::Arc;

use object_store::ObjectMeta;
use object_store::path::Path as ObjectPath;
use scandal::io::ObjectIdentity;
use scandal_tokio::object_store_driver::ObjectRevision;

/// Object-store snapshot registered with [`super::ScandalTableProvider`]. The cache
/// identity and conditional GETs are derived from the same immutable revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScandalObjectEntry {
    path: ObjectPath,
    size: Option<u64>,
    version: EntryVersion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum EntryVersion {
    Unversioned,
    Asserted(Arc<str>),
    Metadata(Arc<ObjectRevision>),
}

impl ScandalObjectEntry {
    /// Creates an entry with an unknown size.
    #[must_use]
    pub fn new(path: impl Into<ObjectPath>) -> Self {
        Self {
            path: path.into(),
            size: None,
            version: EntryVersion::Unversioned,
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
    #[must_use]
    pub fn with_version(mut self, version: impl Into<Arc<str>>) -> Self {
        let token = version.into();
        self.version = if token.is_empty() {
            EntryVersion::Unversioned
        } else {
            EntryVersion::Asserted(token)
        };
        self
    }

    /// Capture the length and conditional read parameters from a listing or HEAD.
    #[must_use]
    pub fn from_object_meta(meta: &ObjectMeta) -> Self {
        Self::new(meta.location.clone()).with_metadata(meta)
    }

    pub(super) fn with_metadata(mut self, meta: &ObjectMeta) -> Self {
        self.size = Some(meta.size);
        if !matches!(self.version, EntryVersion::Asserted(_)) {
            self.version = match ObjectRevision::from_meta(meta) {
                Some(revision) => EntryVersion::Metadata(Arc::new(revision)),
                None => EntryVersion::Unversioned,
            };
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

    /// Cache token derived from the backend revision or asserted by the caller.
    #[must_use]
    pub fn version(&self) -> Option<Arc<str>> {
        match &self.version {
            EntryVersion::Unversioned => None,
            EntryVersion::Asserted(token) => Some(Arc::clone(token)),
            EntryVersion::Metadata(revision) => Some(revision.cache_token()),
        }
    }

    pub fn is_versioned(&self) -> bool {
        !matches!(self.version, EntryVersion::Unversioned)
    }

    pub(super) fn revision(&self) -> Option<Arc<ObjectRevision>> {
        match &self.version {
            EntryVersion::Metadata(revision) => Some(Arc::clone(revision)),
            EntryVersion::Unversioned | EntryVersion::Asserted(_) => None,
        }
    }

    /// Identity before applying the backing store's namespace.
    #[must_use]
    pub fn object_identity(&self) -> ObjectIdentity {
        let mut identity = ObjectIdentity::named(self.path.as_ref());
        identity.version = self.version();
        // A caller's opaque token must not alias a conditional store route.
        if matches!(self.version, EntryVersion::Metadata(_)) {
            identity.scope = Arc::from(&b"object-meta"[..]);
        }
        identity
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
