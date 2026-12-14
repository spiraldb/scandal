//! Storage object descriptors (`ObjectId`, `ObjectIdentity`, `ObjectSpec`) (`PR #12594`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::kernel::ObjectLatencyProfile;

use super::types::CoalesceConfig;

/// Compact scheduler-assigned 32-bit object identifier.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId(pub u32);

/// The revision a read must address. This also determines whether the object
/// can participate in a cache shared by independently opened snapshots.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum ObjectRevision {
    /// No freshness guarantee. Isolate the registration to its snapshot.
    #[default]
    Unversioned,
    /// The host guarantees that the same scoped token always names the same bytes.
    /// It is opaque to storage drivers.
    Immutable(ImmutableToken),
    /// Every read must address or verify the supplied storage validators.
    Validated(Arc<ObjectValidators>),
}

/// Nonempty host assertion constructed with [`ObjectRevision::immutable`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ImmutableToken(Arc<str>);

impl AsRef<str> for ImmutableToken {
    fn as_ref(&self) -> &str {
        &self.0
    }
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

    /// Every requested condition must be confirmed by the response.
    pub fn matches(&self, etag: Option<&str>, version: Option<&str>) -> bool {
        (self.etag.is_none() || self.etag() == etag)
            && (self.version.is_none() || self.version() == version)
    }
}

impl ObjectRevision {
    /// An empty assertion confers no identity across opens.
    #[must_use]
    pub fn immutable(token: impl Into<Arc<str>>) -> Self {
        let token = token.into();
        if token.is_empty() {
            Self::Unversioned
        } else {
            Self::Immutable(ImmutableToken(token))
        }
    }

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
            Self::Unversioned | Self::Immutable(_) => None,
        }
    }

    pub fn immutable_token(&self) -> Option<&str> {
        match self {
            Self::Immutable(token) => Some(token.as_ref()),
            Self::Unversioned | Self::Validated(_) => None,
        }
    }
}

/// Logical identity of a registered storage object. The host supplies the scope
/// needed to keep distinct stores or snapshots from sharing data.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectIdentity {
    pub location: Arc<str>,
    pub revision: ObjectRevision,
    /// Opaque host-defined bytes. Every byte participates in identity and cache keys.
    pub scope: Arc<[u8]>,
}

static NEXT_UNIQUE_OBJECT_SEQ: AtomicU64 = AtomicU64::new(1);

impl ObjectIdentity {
    /// Constructs an unversioned identity for a URI or path.
    #[must_use]
    pub fn named(location: impl Into<Arc<str>>) -> Self {
        Self {
            location: location.into(),
            revision: ObjectRevision::Unversioned,
            scope: Arc::from([]),
        }
    }

    /// Assert that the host provides immutable bytes for this token.
    #[must_use]
    pub fn immutable(location: impl Into<Arc<str>>, token: impl Into<Arc<str>>) -> Self {
        Self::named(location).with_revision(ObjectRevision::immutable(token))
    }

    /// Select a revision without changing the storage namespace.
    #[must_use]
    pub fn with_revision(mut self, revision: ObjectRevision) -> Self {
        self.revision = revision;
        self
    }

    /// Constructs a guaranteed-unique anonymous `ObjectIdentity` (e.g., host-owned file handle).
    #[must_use]
    pub fn unique(kind: &str) -> Self {
        let seq = NEXT_UNIQUE_OBJECT_SEQ.fetch_add(1, Ordering::Relaxed);
        Self {
            location: Arc::from(kind),
            revision: ObjectRevision::Unversioned,
            scope: Arc::from(seq.to_le_bytes().as_slice()),
        }
    }
}

/// Declarative specification of a storage object registered in `IoScheduler` (`DESIGN.md` §4.1).
///
/// Purely sans-IO: carries no open file descriptors or async runtime handles (`open: None` style
/// host-dispatched architecture), allowing deterministic tests and zero-syscall scheduling.
#[derive(Clone, Debug)]
pub struct ObjectSpec {
    /// Optional lookup hint into the snapshot's host descriptors. Never
    /// part of object identity. A binding must check the full identity
    /// before using a hint, including on a cache hit.
    pub binding_ordinal: Option<usize>,
    pub identity: ObjectIdentity,
    /// Maximum concurrent `PhysicalRead`s targeting this single object.
    pub concurrency: usize,
    /// Optional coalescing window (`None` disables coalescing for this object).
    pub coalesce: Option<CoalesceConfig>,
    /// Known byte length of the object, if already discovered (enables `Suffix` -> `Range` lowering).
    pub object_len_bytes: Option<u64>,
    /// Optional scheduling override, independent of storage identity and backend defaults.
    pub latency_override: Option<ObjectLatencyProfile>,
}

impl ObjectSpec {
    /// Creates an `ObjectSpec` with explicit concurrency, coalescing config, and optional length.
    #[must_use]
    pub const fn new(
        identity: ObjectIdentity,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
        object_len_bytes: Option<u64>,
    ) -> Self {
        Self {
            identity,
            concurrency,
            coalesce,
            object_len_bytes,
            latency_override: None,
            binding_ordinal: None,
        }
    }

    /// Associate this descriptor with a host snapshot entry without
    /// retaining a file handle, driver or runtime in the layout.
    #[must_use]
    pub const fn with_binding_ordinal(mut self, ordinal: usize) -> Self {
        self.binding_ordinal = Some(ordinal);
        self
    }

    /// Preset for an object on local NVMe SSD (`50 µs` RTT, `3 GiB/s` bandwidth).
    #[must_use]
    pub fn nvme(location: impl Into<Arc<str>>, object_len_bytes: Option<u64>) -> Self {
        Self::new(
            ObjectIdentity::named(location),
            128,
            Some(CoalesceConfig::nvme()),
            object_len_bytes,
        )
    }

    /// Preset for an object on high-TTFB cloud object storage (`S3`/`GCS`, `30 ms` RTT, `100 MiB/s` bandwidth).
    #[must_use]
    pub fn object_storage(location: impl Into<Arc<str>>, object_len_bytes: Option<u64>) -> Self {
        Self::new(
            ObjectIdentity::named(location),
            64,
            Some(CoalesceConfig::object_store()),
            object_len_bytes,
        )
    }

    /// Attaches an explicit sans-IO [`ObjectLatencyProfile`] to this object.
    ///
    /// Overrides the default [`CoalesceConfig`]-inferred profile inside `IoScheduler` so the
    /// adaptive 1-RTT vs. 2-RTT late-materialization cost gate can model custom storage tiers.
    #[must_use]
    pub fn with_latency_profile(mut self, profile: ObjectLatencyProfile) -> Self {
        self.latency_override = Some(profile);
        self
    }

    /// Overrides the expected round-trip latency (`rtt_ns`) on this object's [`ObjectLatencyProfile`].
    #[must_use]
    pub fn with_rtt_ns(self, rtt_ns: u64) -> Self {
        let base = self.latency_profile();
        self.with_latency_profile(ObjectLatencyProfile::new(
            rtt_ns,
            base.bandwidth_bytes_per_sec,
        ))
    }

    /// Overrides the expected per-stream throughput (`bandwidth_bytes_per_sec`) on this object's
    /// [`ObjectLatencyProfile`].
    #[must_use]
    pub fn with_bandwidth_bytes_per_sec(self, bandwidth_bytes_per_sec: u64) -> Self {
        let base = self.latency_profile();
        self.with_latency_profile(ObjectLatencyProfile::new(
            base.rtt_ns,
            bandwidth_bytes_per_sec,
        ))
    }

    /// Resolves the sans-IO [`ObjectLatencyProfile`] for this object: returns the explicit
    /// [`Self::with_latency_profile`] override if configured, otherwise infers a conservative
    /// profile from [`Self::coalesce`] (`object_store` -> `30 ms` / `100 MiB/s`, `nvme` ->
    /// `50 µs` / `3 GiB/s`, `in_memory` / `None` -> `0 ns`).
    #[must_use]
    pub fn latency_profile(&self) -> ObjectLatencyProfile {
        self.latency_override
            .unwrap_or_else(|| ObjectLatencyProfile::infer_from_coalesce(self.coalesce))
    }
}
