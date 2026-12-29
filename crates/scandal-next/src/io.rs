use std::sync::Arc;

/// The revision a read must address. This also determines whether the object
/// can participate in a cache shared by independently opened snapshots.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum ObjectRevision {
    /// No freshness guarantee. Isolate the registration to its snapshot.
    #[default]
    Unversioned,
    /// Every read must address or verify the supplied storage validators.
    Validated(Arc<ObjectValidators>),
}

/// Backend read conditions. At least one is present. Neither field is a
/// substitute for the other and both participate in cache identity.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ObjectValidators {
    etag: Option<Box<str>>,
    version: Option<Box<str>>,
}

impl ObjectValidators {
    /// Exact entity tag, including any quotes required by the store.
    pub fn etag(&self) -> Option<&str> {
        self.etag.as_deref()
    }

    /// Backend version selector, such as an object generation.
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

}

impl ObjectRevision {
    /// Supply a strong entity tag, a backend version or both. Preserve the
    /// original bytes. Weak tags and wildcards cannot pin an exact representation.
    #[must_use]
    pub fn validated(etag: Option<&str>, version: Option<&str>) -> Option<Self> {
        let etag = etag.filter(|tag| {
            !tag.trim().is_empty() && tag.trim() != "*" && !tag.trim_start().starts_with("W/")
        });
        let version = version.filter(|version| !version.is_empty());
        (etag.is_some() || version.is_some()).then(|| {
            Self::Validated(Arc::new(ObjectValidators {
                etag: etag.map(Into::into),
                version: version.map(Into::into),
            }))
        })
    }

    pub const fn is_pinned(&self) -> bool {
        !matches!(self, Self::Unversioned)
    }

    pub fn validators(&self) -> Option<&ObjectValidators> {
        match self {
            Self::Validated(conditions) => Some(conditions),
            Self::Unversioned => None,
        }
    }

}
