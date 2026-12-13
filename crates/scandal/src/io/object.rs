//! Storage object descriptors (`ObjectId`, `ObjectIdentity`, `ObjectSpec`) (`PR #12594`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::kernel::ObjectLatencyProfile;

use super::types::CoalesceConfig;

/// Compact scheduler-assigned 32-bit object identifier.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId(pub u32);

/// Logical identity of a registered storage object (`location`, optional `version` ETag, `scope`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectIdentity {
    pub location: Arc<str>,
    pub version: Option<Arc<str>>,
    /// Opaque host-defined bytes. Every byte participates in identity and cache keys.
    pub scope: Arc<[u8]>,
}

static NEXT_UNIQUE_OBJECT_SEQ: AtomicU64 = AtomicU64::new(1);

impl ObjectIdentity {
    /// Constructs an `ObjectIdentity` for a URI / path `location`.
    #[must_use]
    pub fn named(location: impl Into<Arc<str>>) -> Self {
        Self {
            location: location.into(),
            version: None,
            scope: Arc::from([]),
        }
    }

    /// Constructs a version-pinned `ObjectIdentity` (e.g., S3 ETag / generation).
    #[must_use]
    pub fn versioned(location: impl Into<Arc<str>>, version: impl Into<Arc<str>>) -> Self {
        Self {
            location: location.into(),
            version: Some(version.into()),
            scope: Arc::from([]),
        }
    }

    /// Constructs a guaranteed-unique anonymous `ObjectIdentity` (e.g., host-owned file handle).
    #[must_use]
    pub fn unique(kind: &str) -> Self {
        let seq = NEXT_UNIQUE_OBJECT_SEQ.fetch_add(1, Ordering::Relaxed);
        Self {
            location: Arc::from(kind),
            version: None,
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

    /// Preset for an object on high-TTFB cloud object storage (`S3`/`GCS`, `50 ms` RTT, `100 MiB/s` bandwidth).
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
    /// profile from [`Self::coalesce`] (`object_store` -> `50 ms` / `100 MiB/s`, `nvme` ->
    /// `50 µs` / `3 GiB/s`, `in_memory` / `None` -> `0 ns`).
    #[must_use]
    pub fn latency_profile(&self) -> ObjectLatencyProfile {
        self.latency_override
            .unwrap_or_else(|| ObjectLatencyProfile::infer_from_coalesce(self.coalesce))
    }
}
