// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Host configuration for ScanDAL's KV cache: an ordered list of tiers, each with its own
//! backend, namespaces, size limit and TTL, built into a [`TieredKvCache`] behind a
//! [`ScanKvCache`].
//!
//! ```
//! use scandal::cache::NamespaceSet;
//! use scandal::host::kv_cache::{KvCacheConfig, TierBackend, TierConfig};
//!
//! let config = KvCacheConfig::new(vec![
//!     TierConfig::new("memory", TierBackend::Memory { capacity_bytes: 256 << 20 }),
//! ]);
//! let cache = config
//!     .build_scan_cache()
//!     .expect("valid config")
//!     .expect("caching is on");
//! assert_eq!(cache.backend().name(), "tiered");
//! ```
//!
//! Backends that do I/O live here in `host/`; the core only sees the [`KvCache`] trait.

pub mod disk;
pub mod entry;
pub mod object_store;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use crate::cache::{
    CachePolicy, KvCache, MemoryKvCache, NamespaceSet, ScanKvCache, TierSpec, TieredKvCache,
};

/// Where a tier keeps its entries.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum TierBackend {
    /// Process memory, scan-resistant S3-FIFO ([`MemoryKvCache`]).
    Memory {
        /// Total bytes; a fifth is reserved for metadata, bitmaps and aggregate partials.
        capacity_bytes: usize,
    },
    /// A directory on a local, ideally dedicated, volume ([`disk::LocalDiskKvCache`]). Entries
    /// survive restarts; the directory is bounded to `capacity_bytes`.
    LocalDisk {
        /// Directory to hold the cache; created if missing.
        path: PathBuf,
        /// Upper bound on the bytes the tier keeps on disk.
        capacity_bytes: u64,
    },
    /// A self-expiring tier on an object store, such as an S3 Express One Zone directory bucket
    /// or a GCS zonal bucket ([`object_store::ObjectStoreKvCache`]). Entries live at most
    /// `max_ttl_secs`; add a lifecycle rule on the prefix or run
    /// [`object_store::ObjectStoreKvCache::sweep_expired`] to delete them from the bucket.
    ObjectStore {
        /// The store, with credentials the host resolved.
        store: Arc<dyn ::object_store::ObjectStore>,
        /// Prefix the tier writes under; the sharing boundary between processes.
        prefix: String,
        /// Longest any entry lives; must be positive.
        max_ttl_secs: u64,
    },
    /// A backend the host built itself, such as a Redis or custom remote tier.
    Custom(Arc<dyn KvCache>),
}

impl TierBackend {
    fn build(&self) -> VortexResult<Arc<dyn KvCache>> {
        Ok(match self {
            Self::Memory { capacity_bytes } => {
                if *capacity_bytes == 0 {
                    vortex_bail!("a memory KV cache tier needs a positive capacity");
                }
                Arc::new(MemoryKvCache::new(*capacity_bytes))
            }
            Self::LocalDisk {
                path,
                capacity_bytes,
            } => Arc::new(disk::LocalDiskKvCache::open(path, *capacity_bytes)?),
            Self::ObjectStore {
                store,
                prefix,
                max_ttl_secs,
            } => Arc::new(object_store::ObjectStoreKvCache::new(
                Arc::clone(store),
                prefix.as_str(),
                *max_ttl_secs,
            )?),
            Self::Custom(backend) => Arc::clone(backend),
        })
    }
}

/// One tier: its backend and what it holds.
#[derive(Clone, Debug)]
pub struct TierConfig {
    /// What the tier holds and for how long.
    pub spec: TierSpec,
    /// Where it keeps entries.
    pub backend: TierBackend,
}

impl TierConfig {
    /// A tier named `name` on `backend` that holds every namespace without limits.
    #[must_use]
    pub fn new(name: impl Into<String>, backend: TierBackend) -> Self {
        Self {
            spec: TierSpec::new(name),
            backend,
        }
    }

    /// Restricts the tier to `namespaces`.
    #[must_use]
    pub fn with_namespaces(mut self, namespaces: NamespaceSet) -> Self {
        self.spec = self.spec.with_namespaces(namespaces);
        self
    }

    /// Limits the tier's entries to `max_entry_bytes`.
    #[must_use]
    pub fn with_max_entry_bytes(mut self, max_entry_bytes: usize) -> Self {
        self.spec = self.spec.with_max_entry_bytes(max_entry_bytes);
        self
    }

    /// Caps the tier's entry lifetime at `ttl_secs`.
    #[must_use]
    pub fn with_ttl_secs(mut self, ttl_secs: u64) -> Self {
        self.spec = self.spec.with_ttl_secs(ttl_secs);
        self
    }

    /// Sets whether hits in slower tiers are copied into this tier.
    #[must_use]
    pub fn with_promote_on_hit(mut self, promote_on_hit: bool) -> Self {
        self.spec = self.spec.with_promote_on_hit(promote_on_hit);
        self
    }
}

/// A KV cache configuration: tiers, fastest first, and an optional admission policy.
///
/// An empty tier list means caching is off: [`Self::build_scan_cache`] returns `None`.
#[derive(Clone, Debug, Default)]
pub struct KvCacheConfig {
    /// Tiers, fastest first.
    pub tiers: Vec<TierConfig>,
    /// Admission policy; `None` keeps [`ScanKvCache`]'s default cost-benefit policy.
    pub policy: Option<Arc<dyn CachePolicy>>,
}

impl KvCacheConfig {
    /// A configuration with `tiers`, fastest first, and the default policy.
    #[must_use]
    pub fn new(tiers: Vec<TierConfig>) -> Self {
        Self {
            tiers,
            policy: None,
        }
    }

    /// Caching off.
    #[must_use]
    pub fn disabled() -> Self {
        Self::default()
    }

    /// One memory tier of `capacity_bytes` holding every namespace.
    #[must_use]
    pub fn memory(capacity_bytes: usize) -> Self {
        Self::new(vec![TierConfig::new(
            "memory",
            TierBackend::Memory { capacity_bytes },
        )])
    }

    /// Appends a tier slower than every existing one.
    #[must_use]
    pub fn with_tier(mut self, tier: TierConfig) -> Self {
        self.tiers.push(tier);
        self
    }

    /// Replaces the admission policy.
    #[must_use]
    pub fn with_policy(mut self, policy: Arc<dyn CachePolicy>) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Returns `true` iff this configuration caches anything.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.tiers
            .iter()
            .any(|tier| tier.spec.namespaces != NamespaceSet::NONE)
    }

    /// Builds the tiered backend.
    ///
    /// # Errors
    /// Fails if there are no tiers, two tiers share a name, or a backend is misconfigured.
    pub fn build_backend(&self) -> VortexResult<TieredKvCache> {
        let tiers = self
            .tiers
            .iter()
            .map(|tier| Ok((tier.spec.clone(), tier.backend.build()?)))
            .collect::<VortexResult<Vec<_>>>()?;
        TieredKvCache::new(tiers)
    }

    /// Builds the scan-facing cache handle, or `None` when caching is off.
    ///
    /// The host must still drive writes, for example with
    /// [`ScanKvCache::spawn_scoped_background_writer`].
    ///
    /// # Errors
    /// Fails like [`Self::build_backend`].
    pub fn build_scan_cache(&self) -> VortexResult<Option<ScanKvCache>> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let cache = ScanKvCache::new(Arc::new(self.build_backend()?));
        Ok(Some(match &self.policy {
            Some(policy) => cache.with_policy(Arc::clone(policy)),
            None => cache,
        }))
    }
}
