// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Scan-scoped decoded segment cache, sans-IO pluggable key-value cache (`KvCache`), admission policies (`CachePolicy`), canonical
//! plan/request fingerprinting, version-tagged binary codecs, and non-blocking out-of-band writer.

mod boundary;
pub mod codec;
mod decoded;
pub mod fingerprint;
pub mod handle;
pub mod policy;
pub mod writer;

#[cfg(test)]
mod tests;

use std::fmt;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::{BoxFuture, ready};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

use crate::budget::{CacheTier, PinnedKind, S3FifoCache, S3FifoStats};

pub use boundary::BoundaryPageCache;
pub use codec::{
    decode_aggregate_partials, decode_array, decode_row_set, encode_aggregate_partials,
    encode_array, encode_row_set,
};
pub use decoded::{
    DEFAULT_PINNED_DECODED_BUDGET_BYTES, DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES,
    DecodedSegmentCache, SegmentCacheTier,
};
pub use fingerprint::{BlockKeyHasher, CanonicalFingerprint, PlanCacheIdentity};
pub use handle::ScanKvCache;
pub use policy::{
    AlwaysStorePolicy, CacheLookupCandidate, CachePolicy, CacheStoreCandidate, CostBenefitPolicy,
    ReadOnlyPolicy, SecondHitPolicy,
};
#[cfg(feature = "tokio")]
pub use writer::CacheWriterGuard;
pub use writer::{CacheWriteDriver, CacheWriteJob, CacheWritePayload, CacheWriteSink};

/// Domain-separated namespace prefix for [`CacheKey`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CacheNamespace {
    /// File footer, schema, or structural metadata (`1`).
    Metadata = 1,
    /// Raw or decompressed physical block/segment (`2`).
    Block = 2,
    /// Surviving row bitmap (`RowSet`) for an individual static predicate conjunct (`3`).
    PredicateBitmap = 3,
    /// Materialized scan result batch (`ArrayRef`) (`4`).
    ScanResult = 4,
    /// Pre-aggregated partial scalar vector (`Vec<Option<Scalar>>`) (`5`).
    AggregatePartial = 5,
}

impl CacheNamespace {
    /// Converts from a `u8` discriminant, returning `None` for unknown tags.
    #[inline]
    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Metadata),
            2 => Some(Self::Block),
            3 => Some(Self::PredicateBitmap),
            4 => Some(Self::ScanResult),
            5 => Some(Self::AggregatePartial),
            _ => None,
        }
    }

    /// Canonical short snake_case name for logging and diagnostics.
    #[inline]
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Metadata => "metadata",
            Self::Block => "block",
            Self::PredicateBitmap => "predicate_bitmap",
            Self::ScanResult => "scan_result",
            Self::AggregatePartial => "aggregate_partial",
        }
    }
}

/// 33-byte content-addressed cache key (`1`-byte [`CacheNamespace`] + `32`-byte BLAKE3 digest).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub namespace: CacheNamespace,
    pub digest: [u8; 32],
}

impl CacheKey {
    /// Constructs a new [`CacheKey`] from `namespace` and a 32-byte `digest`.
    #[inline]
    #[must_use]
    pub const fn new(namespace: CacheNamespace, digest: [u8; 32]) -> Self {
        Self { namespace, digest }
    }

    /// Serializes this key into a fixed 33-byte array (`[namespace as u8, digest..]`).
    #[inline]
    #[must_use]
    pub fn as_bytes(&self) -> [u8; 33] {
        let mut out = [0u8; 33];
        out[0] = self.namespace as u8;
        out[1..33].copy_from_slice(&self.digest);
        out
    }

    /// Formats this key as a 66-character lowercase hex string (`2` chars namespace + `64` chars digest).
    #[must_use]
    pub fn to_hex_string(&self) -> String {
        let bytes = self.as_bytes();
        let mut out = String::with_capacity(66);
        for b in bytes {
            let _ = write!(out, "{b:02x}");
        }
        out
    }
}

impl fmt::Display for CacheKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex_string())
    }
}

/// Admission decision returned by [`CachePolicy::should_store`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StoreDecision {
    /// Do not admit this candidate into the cache.
    Skip,
    /// Admit this candidate with an optional TTL and backend priority hint.
    Store { ttl_secs: Option<u64>, priority: u8 },
}

impl StoreDecision {
    /// Returns `true` iff this decision is [`Self::Store`].
    #[inline]
    #[must_use]
    pub const fn is_store(self) -> bool {
        matches!(self, Self::Store { .. })
    }
}

/// Pluggable sans-IO key-value cache backend (`MemoryKvCache`, NVMe disk cache, Redis, S3 Express, etc.).
///
/// `BoxFuture` return types provide async state-machine ergonomics for external host drivers
/// without coupling core `scandal` to any runtime or syscalls.
pub trait KvCache: Send + Sync + fmt::Debug + 'static {
    /// Looks up `key`, returning `Ok(Some(bytes))` on hit, `Ok(None)` on miss, or `Err` on backend failure.
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>>;

    /// Optional direct table lookup, including a definitive miss. Backends
    /// needing a flight (even for RAM) leave this pending and implement `get`.
    fn lookup_resident(&self, _key: CacheKey) -> std::task::Poll<Option<ByteBuffer>> {
        std::task::Poll::Pending
    }

    /// Stores `value` under `key` with optional `ttl_secs` and backend `priority` hint.
    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>>;

    /// Human-readable backend identifier for metrics and tracing.
    fn name(&self) -> &'static str {
        "kv_cache"
    }

    /// Returns `true` when this backend stores entries purely in process RAM (e.g. `MemoryKvCache`).
    fn is_in_memory(&self) -> bool {
        false
    }
}

/// In-memory scan-resistant [`KvCache`] backed by [`S3FifoCache`].
///
/// Compact high-ROI entries (`Metadata`, `PredicateBitmap`, `AggregatePartial`) route to the
/// protected [`CacheTier::Pinned`] reserve when `pinned_cap_bytes > 0` so cold `Block` or
/// `ScanResult` floods cannot evict hot metadata or predicate bitmaps.
#[derive(Debug)]
pub struct MemoryKvCache {
    inner: S3FifoCache<CacheKey, ByteBuffer>,
}

impl MemoryKvCache {
    /// Creates an in-memory cache splitting `capacity_bytes` into `80%` data S3-FIFO and `20%`
    /// pinned metadata/bitmap/aggregate reserve.
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        let pinned_cap = capacity_bytes / 5;
        let data_cap = capacity_bytes.saturating_sub(pinned_cap);
        Self::with_tiers(data_cap, pinned_cap)
    }

    /// Creates an in-memory cache with explicit `data_cap_bytes` and `pinned_cap_bytes`.
    #[must_use]
    pub fn with_tiers(data_cap_bytes: usize, pinned_cap_bytes: usize) -> Self {
        Self {
            inner: S3FifoCache::new(data_cap_bytes, pinned_cap_bytes),
        }
    }

    /// Returns total resident bytes across all S3-FIFO shards.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.inner.resident_bytes()
    }

    /// Snapshots underlying [`S3FifoStats`].
    #[must_use]
    pub fn s3_fifo_stats(&self) -> S3FifoStats {
        self.inner.stats()
    }

    /// Clears all entries from the cache.
    pub fn clear(&self) {
        self.inner.clear();
    }

    #[inline]
    const fn tier_for_namespace(ns: CacheNamespace) -> CacheTier {
        match ns {
            CacheNamespace::Metadata => CacheTier::Pinned(PinnedKind::Footer),
            CacheNamespace::PredicateBitmap => CacheTier::Pinned(PinnedKind::Bloom),
            CacheNamespace::AggregatePartial => CacheTier::Pinned(PinnedKind::ZoneMap),
            CacheNamespace::Block | CacheNamespace::ScanResult => CacheTier::Data,
        }
    }
}

impl KvCache for MemoryKvCache {
    fn lookup_resident(&self, key: CacheKey) -> std::task::Poll<Option<ByteBuffer>> {
        std::task::Poll::Ready(self.inner.get(&key))
    }

    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        let out = self.inner.get(&key);
        Box::pin(ready(Ok(out)))
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        _ttl_secs: Option<u64>,
        _priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        let weight = value.len().max(1);
        let tier = Self::tier_for_namespace(key.namespace);
        let _ = self.inner.insert(key, value, weight, tier);
        Box::pin(ready(Ok(())))
    }

    fn name(&self) -> &'static str {
        "memory_s3_fifo"
    }

    fn is_in_memory(&self) -> bool {
        true
    }
}

/// No-op [`KvCache`] implementation that always misses and discards puts.
#[derive(Copy, Clone, Debug, Default)]
pub struct NullKvCache;

impl KvCache for NullKvCache {
    fn get(&self, _key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(ready(Ok(None)))
    }

    fn put(
        &self,
        _key: CacheKey,
        _value: ByteBuffer,
        _ttl_secs: Option<u64>,
        _priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        Box::pin(ready(Ok(())))
    }

    fn name(&self) -> &'static str {
        "null_kv_cache"
    }
}

/// Lock-free atomic telemetry counters for [`ScanKvCache`].
#[derive(Debug, Default)]
pub struct KvCacheStats {
    pub lookups: AtomicU64,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub errors: AtomicU64,
    pub writes_admitted: AtomicU64,
    pub writes_skipped_policy: AtomicU64,
    pub writes_completed: AtomicU64,
    pub writes_dropped_full: AtomicU64,
    pub writes_failed: AtomicU64,
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub single_flight_coalesced: AtomicU64,
}

impl KvCacheStats {
    /// Creates zeroed [`KvCacheStats`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            lookups: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            writes_admitted: AtomicU64::new(0),
            writes_skipped_policy: AtomicU64::new(0),
            writes_completed: AtomicU64::new(0),
            writes_dropped_full: AtomicU64::new(0),
            writes_failed: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            single_flight_coalesced: AtomicU64::new(0),
        }
    }

    /// Captures a point-in-time [`KvCacheStatsSnapshot`].
    #[must_use]
    pub fn snapshot(&self) -> KvCacheStatsSnapshot {
        KvCacheStatsSnapshot {
            lookups: self.lookups.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            writes_admitted: self.writes_admitted.load(Ordering::Relaxed),
            writes_skipped_policy: self.writes_skipped_policy.load(Ordering::Relaxed),
            writes_completed: self.writes_completed.load(Ordering::Relaxed),
            writes_dropped_full: self.writes_dropped_full.load(Ordering::Relaxed),
            writes_failed: self.writes_failed.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            single_flight_coalesced: self.single_flight_coalesced.load(Ordering::Relaxed),
        }
    }
}

/// Plain-data snapshot of [`KvCacheStats`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct KvCacheStatsSnapshot {
    pub lookups: u64,
    pub hits: u64,
    pub misses: u64,
    pub errors: u64,
    pub writes_admitted: u64,
    pub writes_skipped_policy: u64,
    pub writes_completed: u64,
    pub writes_dropped_full: u64,
    pub writes_failed: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub single_flight_coalesced: u64,
}

impl KvCacheStatsSnapshot {
    /// Observed hit ratio (`hits / lookups`), or `0.0` when `lookups == 0`.
    #[must_use]
    pub fn hit_rate(&self) -> f64 {
        if self.lookups == 0 {
            0.0
        } else {
            #[allow(clippy::cast_precision_loss)]
            {
                (self.hits as f64) / (self.lookups as f64)
            }
        }
    }
}
