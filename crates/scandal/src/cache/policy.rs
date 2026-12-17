// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Sans-IO lookup and admission policies (`CachePolicy`, `CostBenefitPolicy`, `SecondHitPolicy`,
//! `AlwaysStorePolicy`, `ReadOnlyPolicy`).

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use super::{CacheKey, CacheNamespace, StoreDecision};

/// Context inspected before issuing a [`super::KvCache::get`] lookup.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CacheLookupCandidate {
    pub namespace: CacheNamespace,
    pub object_rtt_ns: u64,
    pub row_count: u64,
    pub has_version_token: bool,
}

/// Candidate artifact evaluated by [`CachePolicy::should_store`] before materializing or enqueuing
/// an out-of-band cache write.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CacheStoreCandidate {
    pub namespace: CacheNamespace,
    pub key: CacheKey,
    pub object_rtt_ns: u64,
    pub storage_bytes_read: u64,
    pub rows_scanned: u64,
    pub rows_output: u64,
    pub estimated_bytes: usize,
    pub has_version_token: bool,
}

/// Pluggable sans-IO cache lookup and admission policy.
pub trait CachePolicy: Send + Sync + fmt::Debug + 'static {
    /// Returns `true` if the scan should probe the KV cache for `ctx`.
    fn should_lookup(&self, ctx: &CacheLookupCandidate) -> bool;

    /// Decides whether `candidate` should be admitted into the KV cache.
    fn should_store(&self, candidate: &CacheStoreCandidate) -> StoreDecision;
}

/// ROI-driven cache admission policy gating on object version safety, storage RTT, entry size,
/// and scan reduction factor.
///
/// Defaults:
/// - `require_version_token = true` (prevents stale results on mutable unversioned paths),
/// - `min_rtt_ns = 1_000_000` (`1 ms`, bypassing cache overhead for local NVMe `50 µs` reads),
/// - `max_entry_bytes = 4 * 1024 * 1024` (`4 MiB`),
/// - `min_scan_result_reduction_x100 = 400` (`4.0x` row or `2.0x` byte reduction for `ScanResult`),
/// - `default_ttl_secs = None`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CostBenefitPolicy {
    pub require_version_token: bool,
    pub min_rtt_ns: u64,
    pub max_entry_bytes: usize,
    pub min_scan_result_reduction_x100: u64,
    pub default_ttl_secs: Option<u64>,
}

impl Default for CostBenefitPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl CostBenefitPolicy {
    /// Creates a [`CostBenefitPolicy`] with production defaults.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            require_version_token: true,
            min_rtt_ns: 1_000_000,
            max_entry_bytes: 4 * 1024 * 1024,
            min_scan_result_reduction_x100: 400,
            default_ttl_secs: None,
        }
    }

    /// Sets whether an immutable version token / ETag is required to lookup or admit entries.
    #[must_use]
    pub const fn with_require_version_token(mut self, require: bool) -> Self {
        self.require_version_token = require;
        self
    }

    /// Sets the minimum storage RTT (`ns`) below which caching is bypassed (e.g. local NVMe).
    #[must_use]
    pub const fn with_min_rtt_ns(mut self, min_rtt_ns: u64) -> Self {
        self.min_rtt_ns = min_rtt_ns;
        self
    }

    /// Sets the maximum serialized entry size (`bytes`) eligible for admission.
    #[must_use]
    pub const fn with_max_entry_bytes(mut self, max_entry_bytes: usize) -> Self {
        self.max_entry_bytes = max_entry_bytes;
        self
    }

    /// Sets the minimum `rows_scanned / rows_output` ratio scaled by `100` (`400` = `4.0x`)
    /// required to admit [`CacheNamespace::ScanResult`] entries.
    #[must_use]
    pub const fn with_min_scan_result_reduction_x100(mut self, ratio_x100: u64) -> Self {
        self.min_scan_result_reduction_x100 = ratio_x100;
        self
    }

    /// Sets the default TTL (`seconds`) attached to admitted entries.
    #[must_use]
    pub const fn with_default_ttl_secs(mut self, ttl_secs: Option<u64>) -> Self {
        self.default_ttl_secs = ttl_secs;
        self
    }

    #[inline]
    const fn priority_for_namespace(ns: CacheNamespace) -> u8 {
        match ns {
            CacheNamespace::Metadata => 3,
            CacheNamespace::AggregatePartial | CacheNamespace::PredicateBitmap => 2,
            CacheNamespace::ScanResult | CacheNamespace::Block => 1,
        }
    }
}

impl CachePolicy for CostBenefitPolicy {
    fn should_lookup(&self, ctx: &CacheLookupCandidate) -> bool {
        if self.require_version_token && !ctx.has_version_token {
            return false;
        }
        ctx.object_rtt_ns >= self.min_rtt_ns
    }

    fn should_store(&self, candidate: &CacheStoreCandidate) -> StoreDecision {
        if self.require_version_token && !candidate.has_version_token {
            return StoreDecision::Skip;
        }
        if candidate.object_rtt_ns < self.min_rtt_ns {
            return StoreDecision::Skip;
        }
        if candidate.estimated_bytes > self.max_entry_bytes {
            return StoreDecision::Skip;
        }

        let priority = Self::priority_for_namespace(candidate.namespace);
        let store = StoreDecision::Store {
            ttl_secs: self.default_ttl_secs,
            priority,
        };

        match candidate.namespace {
            CacheNamespace::Metadata
            | CacheNamespace::PredicateBitmap
            | CacheNamespace::AggregatePartial
            | CacheNamespace::Block => store,
            CacheNamespace::ScanResult => {
                // Empty output (`rows_output == 0` when `rows_scanned > 0`) has infinite reduction.
                let row_reduction_passes = if candidate.rows_output == 0 {
                    candidate.rows_scanned > 0 || self.min_scan_result_reduction_x100 <= 100
                } else {
                    candidate.rows_scanned.saturating_mul(100)
                        >= candidate
                            .rows_output
                            .saturating_mul(self.min_scan_result_reduction_x100)
                };
                let est_u64 = u64::try_from(candidate.estimated_bytes).unwrap_or(u64::MAX);
                let byte_reduction_passes =
                    est_u64 > 0 && candidate.storage_bytes_read >= est_u64.saturating_mul(2);

                if row_reduction_passes || byte_reduction_passes {
                    store
                } else {
                    StoreDecision::Skip
                }
            }
        }
    }
}

/// Lock-free 2-hit (one-hit-wonder resistant) admission wrapper around an inner [`CachePolicy`].
///
/// Maintains a compact power-of-two `Box<[AtomicU64]>` 2-probe Bloom filter over [`CacheKey::digest`].
/// On the first `should_store` for a key (after verifying the inner policy would admit it, so
/// permanently ineligible keys never pollute the Bloom filter), sets the probe bits and returns
/// [`StoreDecision::Skip`]. On the second and subsequent sightings, delegates to `store_policy`.
///
/// Automatically clears the bitmap when bit occupancy exceeds `50%` so false-positive saturation
/// can never degrade the filter into a 1-hit policy.
pub struct SecondHitPolicy<P: CachePolicy> {
    store_policy: P,
    words: Box<[AtomicU64]>,
    bit_mask: usize,
    total_bits: usize,
    bits_set: AtomicUsize,
    clearing: AtomicBool,
}

impl<P: CachePolicy> fmt::Debug for SecondHitPolicy<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecondHitPolicy")
            .field("store_policy", &self.store_policy)
            .field("total_bits", &self.total_bits)
            .field("bits_set", &self.bits_set.load(Ordering::Relaxed))
            .finish()
    }
}

impl<P: CachePolicy> SecondHitPolicy<P> {
    /// Wraps `store_policy` with a default `65,536`-bit (`8 KiB`) lock-free Bloom filter.
    #[must_use]
    pub fn new(store_policy: P) -> Self {
        Self::with_expected_keys(store_policy, 16_384)
    }

    /// Wraps `store_policy` with a Bloom filter sized to `~4` bits per expected distinct key
    /// (rounded up to a power of two, at least `256` bits).
    #[must_use]
    pub fn with_expected_keys(store_policy: P, expected_keys: usize) -> Self {
        let raw_bits = expected_keys.saturating_mul(4).max(256);
        let total_bits = raw_bits.next_power_of_two();
        let num_words = (total_bits / 64).max(4);
        let actual_bits = num_words * 64;
        let words = (0..num_words)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            store_policy,
            words,
            bit_mask: actual_bits - 1,
            total_bits: actual_bits,
            bits_set: AtomicUsize::new(0),
            clearing: AtomicBool::new(false),
        }
    }

    /// Borrows the wrapped [`CachePolicy`].
    #[must_use]
    pub const fn store_policy(&self) -> &P {
        &self.store_policy
    }

    /// Returns the approximate number of bits currently set in the Bloom filter.
    #[must_use]
    pub fn bits_set(&self) -> usize {
        self.bits_set.load(Ordering::Relaxed)
    }

    /// Returns the total bit capacity of the Bloom filter.
    #[must_use]
    pub const fn total_bits(&self) -> usize {
        self.total_bits
    }

    #[inline]
    fn probe_indices(&self, key: &CacheKey) -> [usize; 2] {
        let mut h0 = [0u8; 8];
        let mut h1 = [0u8; 8];
        h0.copy_from_slice(&key.digest[0..8]);
        h1.copy_from_slice(&key.digest[8..16]);
        let ns_mix = u64::from(key.namespace as u8).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let p0 = u64::from_le_bytes(h0) ^ ns_mix;
        let p1 = u64::from_le_bytes(h1) ^ ns_mix.rotate_left(17);
        let i0 = usize::try_from(p0 & (self.bit_mask as u64)).unwrap_or(0);
        let i1 = usize::try_from(p1 & (self.bit_mask as u64)).unwrap_or(0);
        [i0, i1]
    }

    /// Records `key` in the 2-probe Bloom filter, returning `true` iff BOTH probe bits were
    /// already set (2nd+ sight). Automatically resets the filter if fill exceeds `50%`.
    fn observe_and_check_second_hit(&self, key: &CacheKey) -> bool {
        let [b0, b1] = self.probe_indices(key);
        let (w0, m0) = (b0 / 64, 1u64 << (b0 % 64));
        let (w1, m1) = (b1 / 64, 1u64 << (b1 % 64));

        let test_and_set = |index: usize, mask: u64| {
            let word = &self.words[index];
            word.load(Ordering::Relaxed) & mask != 0
                || word.fetch_or(mask, Ordering::Relaxed) & mask != 0
        };
        let was_set0 = test_and_set(w0, m0);
        let was_set1 = if b0 == b1 {
            was_set0
        } else {
            test_and_set(w1, m1)
        };

        if was_set0 && was_set1 {
            return true;
        }

        let newly_set = usize::from(!was_set0) + usize::from(b0 != b1 && !was_set1);
        if newly_set > 0 {
            let total = self.bits_set.fetch_add(newly_set, Ordering::Relaxed) + newly_set;
            if total > self.total_bits / 2 {
                self.maybe_clear_and_reseed(w0, m0, w1, m1, b0 == b1);
            }
        }
        false
    }

    fn maybe_clear_and_reseed(&self, w0: usize, m0: u64, w1: usize, m1: u64, same_bit: bool) {
        if self
            .clearing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            if self.bits_set.load(Ordering::Relaxed) > self.total_bits / 2 {
                for word in &self.words {
                    word.store(0, Ordering::Relaxed);
                }
                // Keep the triggering key's bits set so its immediate 2nd hit is still recognized!
                self.words[w0].fetch_or(m0, Ordering::Relaxed);
                if !same_bit {
                    self.words[w1].fetch_or(m1, Ordering::Relaxed);
                }
                let seeded = if same_bit { 1 } else { 2 };
                self.bits_set.store(seeded, Ordering::Relaxed);
            }
            self.clearing.store(false, Ordering::Release);
        }
    }
}

impl<P: CachePolicy> CachePolicy for SecondHitPolicy<P> {
    fn should_lookup(&self, ctx: &CacheLookupCandidate) -> bool {
        self.store_policy.should_lookup(ctx)
    }

    fn should_store(&self, candidate: &CacheStoreCandidate) -> StoreDecision {
        let decision = self.store_policy.should_store(candidate);
        if !decision.is_store() {
            return StoreDecision::Skip;
        }
        if self.observe_and_check_second_hit(&candidate.key) {
            decision
        } else {
            StoreDecision::Skip
        }
    }
}

/// Eager policy that admits every candidate up to `max_entry_bytes` (useful for tests,
/// benchmark warmups, and pre-warming pipelines).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AlwaysStorePolicy {
    pub max_entry_bytes: usize,
    pub require_version_token: bool,
    pub ttl_secs: Option<u64>,
}

impl Default for AlwaysStorePolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl AlwaysStorePolicy {
    /// Creates an [`AlwaysStorePolicy`] admitting entries up to `64 MiB` with `require_version_token = true`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_entry_bytes: 64 * 1024 * 1024,
            require_version_token: true,
            ttl_secs: None,
        }
    }

    /// Sets [`Self::max_entry_bytes`].
    #[must_use]
    pub const fn with_max_entry_bytes(mut self, max_entry_bytes: usize) -> Self {
        self.max_entry_bytes = max_entry_bytes;
        self
    }

    /// Sets [`Self::require_version_token`].
    #[must_use]
    pub const fn with_require_version_token(mut self, require: bool) -> Self {
        self.require_version_token = require;
        self
    }

    /// Sets [`Self::ttl_secs`].
    #[must_use]
    pub const fn with_ttl_secs(mut self, ttl_secs: Option<u64>) -> Self {
        self.ttl_secs = ttl_secs;
        self
    }
}

impl CachePolicy for AlwaysStorePolicy {
    fn should_lookup(&self, ctx: &CacheLookupCandidate) -> bool {
        !self.require_version_token || ctx.has_version_token
    }

    fn should_store(&self, candidate: &CacheStoreCandidate) -> StoreDecision {
        if self.require_version_token && !candidate.has_version_token {
            return StoreDecision::Skip;
        }
        if candidate.estimated_bytes > self.max_entry_bytes {
            return StoreDecision::Skip;
        }
        StoreDecision::Store {
            ttl_secs: self.ttl_secs,
            priority: 1,
        }
    }
}

/// Read-only lookup policy that probes the cache when version/RTT requirements pass,
/// while never admitting new writes (`should_store` always returns [`StoreDecision::Skip`]).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ReadOnlyPolicy {
    pub require_version_token: bool,
    pub min_rtt_ns: u64,
}

impl Default for ReadOnlyPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadOnlyPolicy {
    /// Creates a [`ReadOnlyPolicy`] requiring a version token with `min_rtt_ns = 0`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            require_version_token: true,
            min_rtt_ns: 0,
        }
    }

    /// Sets [`Self::require_version_token`].
    #[must_use]
    pub const fn with_require_version_token(mut self, require: bool) -> Self {
        self.require_version_token = require;
        self
    }

    /// Sets [`Self::min_rtt_ns`].
    #[must_use]
    pub const fn with_min_rtt_ns(mut self, min_rtt_ns: u64) -> Self {
        self.min_rtt_ns = min_rtt_ns;
        self
    }
}

impl CachePolicy for ReadOnlyPolicy {
    fn should_lookup(&self, ctx: &CacheLookupCandidate) -> bool {
        if self.require_version_token && !ctx.has_version_token {
            return false;
        }
        ctx.object_rtt_ns >= self.min_rtt_ns
    }

    fn should_store(&self, _candidate: &CacheStoreCandidate) -> StoreDecision {
        StoreDecision::Skip
    }
}
