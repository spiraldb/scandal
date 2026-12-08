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
    pub scope: Arc<[u8]>,
}

static NEXT_UNIQUE_OBJECT_SEQ: AtomicU64 = AtomicU64::new(1);

const LATENCY_SCOPE_MAGIC: [u8; 8] = *b"SCLAT001";
const LATENCY_SCOPE_SUFFIX_LEN: usize = 24;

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

    pub(crate) fn base_scope_bytes(&self) -> &[u8] {
        let s = self.scope.as_ref();
        if s.len() >= LATENCY_SCOPE_SUFFIX_LEN {
            let tail = &s[s.len() - LATENCY_SCOPE_SUFFIX_LEN..];
            if tail[16..24] == LATENCY_SCOPE_MAGIC {
                return &s[..s.len() - LATENCY_SCOPE_SUFFIX_LEN];
            }
        }
        s
    }

    #[must_use]
    pub(crate) fn without_latency_hint(&self) -> Self {
        let base = self.base_scope_bytes();
        if base.len() == self.scope.len() {
            return self.clone();
        }
        Self {
            location: Arc::clone(&self.location),
            version: self.version.as_ref().map(Arc::clone),
            scope: Arc::from(base),
        }
    }

    #[must_use]
    pub(crate) fn with_latency_hint(mut self, profile: ObjectLatencyProfile) -> Self {
        let base = self.base_scope_bytes();
        let mut buf = Vec::with_capacity(base.len() + LATENCY_SCOPE_SUFFIX_LEN);
        buf.extend_from_slice(base);
        buf.extend_from_slice(&profile.rtt_ns.to_le_bytes());
        buf.extend_from_slice(&profile.bandwidth_bytes_per_sec.to_le_bytes());
        buf.extend_from_slice(&LATENCY_SCOPE_MAGIC);
        self.scope = Arc::from(buf);
        self
    }

    #[must_use]
    pub(crate) fn decode_latency_hint(&self) -> Option<ObjectLatencyProfile> {
        let s = self.scope.as_ref();
        if s.len() < LATENCY_SCOPE_SUFFIX_LEN {
            return None;
        }
        let tail = &s[s.len() - LATENCY_SCOPE_SUFFIX_LEN..];
        if tail[16..24] != LATENCY_SCOPE_MAGIC {
            return None;
        }
        let mut rtt_bytes = [0u8; 8];
        rtt_bytes.copy_from_slice(&tail[0..8]);
        let mut bw_bytes = [0u8; 8];
        bw_bytes.copy_from_slice(&tail[8..16]);
        Some(ObjectLatencyProfile::new(
            u64::from_le_bytes(rtt_bytes),
            u64::from_le_bytes(bw_bytes),
        ))
    }
}

/// Declarative specification of a storage object registered in `IoScheduler` (`DESIGN.md` §4.1).
///
/// Purely sans-IO: carries no open file descriptors or async runtime handles (`open: None` style
/// host-dispatched architecture), allowing deterministic tests and zero-syscall scheduling.
#[derive(Clone, Debug)]
pub struct ObjectSpec {
    pub identity: ObjectIdentity,
    /// Maximum concurrent `PhysicalRead`s targeting this single object.
    pub concurrency: usize,
    /// Optional coalescing window (`None` disables coalescing for this object).
    pub coalesce: Option<CoalesceConfig>,
    /// Known byte length of the object, if already discovered (enables `Suffix` -> `Range` lowering).
    pub len: Option<u64>,
}

impl ObjectSpec {
    /// Creates an `ObjectSpec` with explicit concurrency, coalescing config, and optional length.
    #[must_use]
    pub const fn new(
        identity: ObjectIdentity,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
        len: Option<u64>,
    ) -> Self {
        Self {
            identity,
            concurrency,
            coalesce,
            len,
        }
    }

    /// Preset for an object on local NVMe SSD (`50 µs` RTT, `3 GiB/s` bandwidth).
    #[must_use]
    pub fn nvme(location: impl Into<Arc<str>>, len: Option<u64>) -> Self {
        Self::new(
            ObjectIdentity::named(location),
            128,
            Some(CoalesceConfig::nvme()),
            len,
        )
    }

    /// Preset for an object on high-TTFB cloud object storage (`S3`/`GCS`, `50 ms` RTT, `100 MiB/s` bandwidth).
    #[must_use]
    pub fn object_storage(location: impl Into<Arc<str>>, len: Option<u64>) -> Self {
        Self::new(
            ObjectIdentity::named(location),
            64,
            Some(CoalesceConfig::object_store()),
            len,
        )
    }

    /// Attaches an explicit sans-IO [`ObjectLatencyProfile`] (`rtt_ns` + `bandwidth_bytes_per_sec`)
    /// to this object without adding a field to `ObjectSpec` struct literals.
    ///
    /// Overrides the default [`CoalesceConfig`]-inferred profile inside `IoScheduler` so the
    /// adaptive 1-RTT vs. 2-RTT late-materialization cost gate can model custom storage tiers.
    #[must_use]
    pub fn with_latency_profile(mut self, profile: ObjectLatencyProfile) -> Self {
        self.identity = self.identity.with_latency_hint(profile);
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
        self.identity
            .decode_latency_hint()
            .unwrap_or_else(|| ObjectLatencyProfile::infer_from_coalesce(self.coalesce))
    }
}
