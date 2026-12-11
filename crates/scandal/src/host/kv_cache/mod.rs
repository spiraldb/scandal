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
pub mod sweeper;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use self::object_store::ObjectStoreKvCache;
pub use self::sweeper::{BuiltKvCache, SweepSchedule, SweeperGuard};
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
    /// Builds the backend, also keeping it as an object-store tier when it is one, so the host
    /// can sweep it.
    fn build(&self) -> VortexResult<BuiltTier> {
        let (backend, object_tier): (Arc<dyn KvCache>, _) = match self {
            Self::Memory { capacity_bytes } => {
                if *capacity_bytes == 0 {
                    vortex_bail!("a memory KV cache tier needs a positive capacity");
                }
                (Arc::new(MemoryKvCache::new(*capacity_bytes)), None)
            }
            Self::LocalDisk {
                path,
                capacity_bytes,
            } => (
                Arc::new(disk::LocalDiskKvCache::open(path, *capacity_bytes)?),
                None,
            ),
            Self::ObjectStore {
                store,
                prefix,
                max_ttl_secs,
            } => {
                let tier = Arc::new(ObjectStoreKvCache::new(
                    Arc::clone(store),
                    prefix.as_str(),
                    *max_ttl_secs,
                )?);
                (Arc::clone(&tier) as Arc<dyn KvCache>, Some(tier))
            }
            Self::Custom(backend) => (Arc::clone(backend), None),
        };
        Ok(BuiltTier {
            backend,
            object_tier,
        })
    }
}

/// A built tier backend, and the same backend as an object-store tier when it is one.
struct BuiltTier {
    backend: Arc<dyn KvCache>,
    object_tier: Option<Arc<ObjectStoreKvCache>>,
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

/// A KV cache configuration: tiers, fastest first, an optional admission policy, and how often
/// object-store tiers are swept of expired entries.
///
/// An empty tier list means caching is off: [`Self::build`] returns `None`.
#[derive(Clone, Debug)]
pub struct KvCacheConfig {
    /// Tiers, fastest first.
    pub tiers: Vec<TierConfig>,
    /// Admission policy; `None` keeps [`ScanKvCache`]'s default cost-benefit policy.
    pub policy: Option<Arc<dyn CachePolicy>>,
    /// How often [`BuiltKvCache::spawn_sweeper`] sweeps object-store tiers; `None` leaves
    /// deletion to bucket lifecycle rules. Readers refuse expired entries either way.
    pub sweep: Option<SweepSchedule>,
}

impl Default for KvCacheConfig {
    fn default() -> Self {
        Self {
            tiers: Vec::new(),
            policy: None,
            sweep: Some(SweepSchedule::default()),
        }
    }
}

impl KvCacheConfig {
    /// A configuration with `tiers`, fastest first, and the default policy.
    #[must_use]
    pub fn new(tiers: Vec<TierConfig>) -> Self {
        Self {
            tiers,
            ..Self::default()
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

    /// Sets how often object-store tiers are swept; `None` relies on bucket lifecycle rules.
    #[must_use]
    pub fn with_sweep(mut self, sweep: Option<SweepSchedule>) -> Self {
        self.sweep = sweep;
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
        Ok(self.build_tiers()?.0)
    }

    fn build_tiers(&self) -> VortexResult<(TieredKvCache, Vec<Arc<ObjectStoreKvCache>>)> {
        let mut tiers = Vec::with_capacity(self.tiers.len());
        let mut object_tiers = Vec::new();
        for tier in &self.tiers {
            let built = tier.backend.build()?;
            tiers.push((tier.spec.clone(), built.backend));
            object_tiers.extend(built.object_tier);
        }
        Ok((TieredKvCache::new(tiers)?, object_tiers))
    }

    /// Builds the cache, or `None` when caching is off.
    ///
    /// The host must still drive writes, for example with
    /// [`ScanKvCache::spawn_scoped_background_writer`] (the scan runtime does this itself), and
    /// should start [`BuiltKvCache::spawn_sweeper`] when there are object-store tiers.
    ///
    /// # Errors
    /// Fails like [`Self::build_backend`].
    pub fn build(&self) -> VortexResult<Option<BuiltKvCache>> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let (backend, object_tiers) = self.build_tiers()?;
        let backend = Arc::new(backend);
        let scan_cache = ScanKvCache::new(Arc::clone(&backend) as Arc<dyn KvCache>);
        let scan_cache = match &self.policy {
            Some(policy) => scan_cache.with_policy(Arc::clone(policy)),
            None => scan_cache,
        };
        Ok(Some(BuiltKvCache::new(
            Arc::new(scan_cache),
            backend,
            object_tiers,
            self.sweep,
        )))
    }

    /// Builds only the scan-facing handle, or `None` when caching is off. Prefer [`Self::build`]
    /// when the config has object-store tiers, so they can be swept.
    ///
    /// # Errors
    /// Fails like [`Self::build_backend`].
    pub fn build_scan_cache(&self) -> VortexResult<Option<ScanKvCache>> {
        Ok(self
            .build()?
            .map(|built| ScanKvCache::clone(built.scan_cache())))
    }
}
