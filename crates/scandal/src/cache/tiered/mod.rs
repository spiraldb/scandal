// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`TieredKvCache`]: an ordered stack of [`KvCache`] tiers (for example memory, then local
//! disk, then an object store) with per-tier namespace routing, entry-size limits, TTL caps and
//! promotion of hits into faster tiers.
//!
//! Tiers are listed fastest first. A lookup tries each tier that holds the key's
//! [`CacheNamespace`] in order and stops at the first hit; a write goes to every such tier.
//! A failing tier degrades to a miss and never fails the lookup or the other tiers' writes.

#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::BoxFuture;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};

use super::{CacheKey, CacheNamespace, KvCache};

/// A set of [`CacheNamespace`]s a tier holds.
#[derive(Copy, Clone, PartialEq, Eq, Hash)]
pub struct NamespaceSet(u8);

impl NamespaceSet {
    /// No namespaces.
    pub const NONE: Self = Self(0);
    /// Every namespace.
    pub const ALL: Self = Self::of(&[
        CacheNamespace::Metadata,
        CacheNamespace::Block,
        CacheNamespace::PredicateBitmap,
        CacheNamespace::ScanResult,
        CacheNamespace::AggregatePartial,
    ]);
    /// Copies of source bytes: footers, metadata and blocks.
    pub const RAW: Self = Self::of(&[CacheNamespace::Metadata, CacheNamespace::Block]);
    /// Values computed by evaluating expressions: predicate bitmaps, scan results and aggregate
    /// partials. They are small relative to the work they save, so they suit slow shared tiers.
    pub const DERIVED: Self = Self::of(&[
        CacheNamespace::PredicateBitmap,
        CacheNamespace::ScanResult,
        CacheNamespace::AggregatePartial,
    ]);

    /// Builds a set from a list of namespaces.
    #[must_use]
    pub const fn of(namespaces: &[CacheNamespace]) -> Self {
        let mut bits = 0u8;
        let mut i = 0;
        while i < namespaces.len() {
            bits |= 1 << (namespaces[i] as u8);
            i += 1;
        }
        Self(bits)
    }

    /// Returns `true` iff `namespace` is in this set.
    #[inline]
    #[must_use]
    pub const fn contains(self, namespace: CacheNamespace) -> bool {
        self.0 & (1 << (namespace as u8)) != 0
    }

    /// Returns the union of two sets.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl fmt::Debug for NamespaceSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut set = f.debug_set();
        for ns in (1..=5).filter_map(CacheNamespace::from_u8) {
            if self.contains(ns) {
                set.entry(&ns.as_str());
            }
        }
        set.finish()
    }
}

/// What one tier holds and how long it may keep it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierSpec {
    /// Name for metrics and logs, such as `"memory"` or `"s3-express"`.
    pub name: String,
    /// Namespaces this tier holds; other keys skip it.
    pub namespaces: NamespaceSet,
    /// Largest value this tier accepts; larger values skip it. `None` accepts any size.
    pub max_entry_bytes: Option<usize>,
    /// Longest time an entry may live in this tier. It is the default TTL for writes that request
    /// none and caps writes that request more. `None` keeps whatever the write requests.
    pub ttl_secs: Option<u64>,
    /// Whether a hit in a slower tier is copied into this tier.
    pub promote_on_hit: bool,
}

impl TierSpec {
    /// A tier named `name` that holds every namespace, with no size or TTL limit, and receives
    /// promotions.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            namespaces: NamespaceSet::ALL,
            max_entry_bytes: None,
            ttl_secs: None,
            promote_on_hit: true,
        }
    }

    /// Restricts this tier to `namespaces`.
    #[must_use]
    pub fn with_namespaces(mut self, namespaces: NamespaceSet) -> Self {
        self.namespaces = namespaces;
        self
    }

    /// Limits this tier's entries to `max_entry_bytes`.
    #[must_use]
    pub fn with_max_entry_bytes(mut self, max_entry_bytes: usize) -> Self {
        self.max_entry_bytes = Some(max_entry_bytes);
        self
    }

    /// Caps this tier's entry lifetime at `ttl_secs`.
    #[must_use]
    pub fn with_ttl_secs(mut self, ttl_secs: u64) -> Self {
        self.ttl_secs = Some(ttl_secs);
        self
    }

    /// Sets whether hits in slower tiers are copied into this tier.
    #[must_use]
    pub fn with_promote_on_hit(mut self, promote_on_hit: bool) -> Self {
        self.promote_on_hit = promote_on_hit;
        self
    }

    #[inline]
    fn holds(&self, key: CacheKey) -> bool {
        self.namespaces.contains(key.namespace)
    }

    #[inline]
    fn accepts(&self, key: CacheKey, len: usize) -> bool {
        self.holds(key) && self.max_entry_bytes.is_none_or(|max| len <= max)
    }

    /// The TTL a write requesting `requested` gets in this tier.
    #[must_use]
    pub fn effective_ttl(&self, requested: Option<u64>) -> Option<u64> {
        match (requested, self.ttl_secs) {
            (Some(req), Some(cap)) => Some(req.min(cap)),
            (None, cap) => cap,
            (req, None) => req,
        }
    }
}

/// Lock-free counters for one tier.
#[derive(Debug, Default)]
struct TierCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    errors: AtomicU64,
    writes: AtomicU64,
    write_errors: AtomicU64,
    promotions: AtomicU64,
}

/// Point-in-time counters for one tier.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TierStatsSnapshot {
    pub name: String,
    pub hits: u64,
    pub misses: u64,
    pub errors: u64,
    pub writes: u64,
    pub write_errors: u64,
    pub promotions: u64,
}

struct Tier {
    spec: TierSpec,
    backend: Arc<dyn KvCache>,
    counters: TierCounters,
}

/// An ordered stack of [`KvCache`] tiers, fastest first. See the module docs.
pub struct TieredKvCache {
    tiers: Vec<Tier>,
}

impl fmt::Debug for TieredKvCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        for tier in &self.tiers {
            list.entry(&(&tier.spec, tier.backend.name()));
        }
        list.finish()
    }
}

impl TieredKvCache {
    /// Builds a tiered cache from `(spec, backend)` pairs, fastest first.
    ///
    /// # Errors
    /// Fails if `tiers` is empty or two tiers share a name.
    pub fn new(tiers: Vec<(TierSpec, Arc<dyn KvCache>)>) -> VortexResult<Self> {
        if tiers.is_empty() {
            vortex_bail!("a tiered KV cache needs at least one tier");
        }
        for (i, (spec, _)) in tiers.iter().enumerate() {
            if tiers[..i].iter().any(|(other, _)| other.name == spec.name) {
                vortex_bail!("duplicate KV cache tier name {:?}", spec.name);
            }
        }
        Ok(Self {
            tiers: tiers
                .into_iter()
                .map(|(spec, backend)| Tier {
                    spec,
                    backend,
                    counters: TierCounters::default(),
                })
                .collect(),
        })
    }

    /// The tiers' specs, fastest first.
    pub fn specs(&self) -> impl Iterator<Item = &TierSpec> {
        self.tiers.iter().map(|tier| &tier.spec)
    }

    /// Per-tier counters, fastest first.
    #[must_use]
    pub fn tier_stats(&self) -> Vec<TierStatsSnapshot> {
        self.tiers
            .iter()
            .map(|tier| {
                let c = &tier.counters;
                TierStatsSnapshot {
                    name: tier.spec.name.clone(),
                    hits: c.hits.load(Ordering::Relaxed),
                    misses: c.misses.load(Ordering::Relaxed),
                    errors: c.errors.load(Ordering::Relaxed),
                    writes: c.writes.load(Ordering::Relaxed),
                    write_errors: c.write_errors.load(Ordering::Relaxed),
                    promotions: c.promotions.load(Ordering::Relaxed),
                }
            })
            .collect()
    }

    async fn lookup(&self, key: CacheKey) -> Option<ByteBuffer> {
        for (idx, tier) in self.tiers.iter().enumerate() {
            if !tier.spec.holds(key) {
                continue;
            }
            match tier.backend.get(key).await {
                Ok(Some(value)) => {
                    tier.counters.hits.fetch_add(1, Ordering::Relaxed);
                    self.promote(key, &value, idx).await;
                    return Some(value);
                }
                Ok(None) => {
                    tier.counters.misses.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    tier.counters.errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        None
    }

    /// Copies a value found in tier `found_at` into each faster tier that takes promotions.
    async fn promote(&self, key: CacheKey, value: &ByteBuffer, found_at: usize) {
        for tier in &self.tiers[..found_at] {
            if !tier.spec.promote_on_hit || !tier.spec.accepts(key, value.len()) {
                continue;
            }
            let ttl = tier.spec.effective_ttl(None);
            match tier.backend.put(key, value.clone(), ttl, 0).await {
                Ok(()) => tier.counters.promotions.fetch_add(1, Ordering::Relaxed),
                Err(_) => tier.counters.write_errors.fetch_add(1, Ordering::Relaxed),
            };
        }
    }

    async fn store(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        priority: u8,
    ) -> VortexResult<()> {
        let mut stored = 0usize;
        let mut first_error = None;
        for tier in &self.tiers {
            if !tier.spec.accepts(key, value.len()) {
                continue;
            }
            let ttl = tier.spec.effective_ttl(ttl_secs);
            match tier.backend.put(key, value.clone(), ttl, priority).await {
                Ok(()) => {
                    tier.counters.writes.fetch_add(1, Ordering::Relaxed);
                    stored += 1;
                }
                Err(err) => {
                    tier.counters.write_errors.fetch_add(1, Ordering::Relaxed);
                    first_error.get_or_insert(err);
                }
            }
        }
        // Fail only when no tier took the value, so the writer counts lost writes, not one
        // degraded tier. Per-tier failures stay visible in `tier_stats`.
        match first_error {
            Some(err) if stored == 0 => Err(err),
            _ => Ok(()),
        }
    }
}

impl KvCache for TieredKvCache {
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(async move { Ok(self.lookup(key).await) })
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        Box::pin(self.store(key, value, ttl_secs, priority))
    }

    fn name(&self) -> &'static str {
        "tiered"
    }
}
