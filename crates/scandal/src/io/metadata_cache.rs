// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Format-agnostic bounded scan-global metadata cache keyed by [`ObjectIdentity`].
//!
//! Provides a DuckDB `global_init`-style state container for parsed footers, file schemas,
//! Parquet metadata, or Vortex segment maps without coupling `scandal` core to any specific
//! file format. Backed by a bounded [`S3FifoCache`] (`64 MiB` default cap) so long-lived
//! servers and multi-thousand-file scans can never leak unbounded metadata RAM.

use std::any::{Any, TypeId};
use std::fmt;
use std::sync::Arc;

use hashbrown::Equivalent;

use crate::budget::{CacheTier, S3FifoCache};

use super::ObjectIdentity;

/// Default byte capacity for [`MetadataCache`] (`64 MiB`), holding up to `16,384` nominal
/// `4 KiB` metadata slots under scan-resistant S3-FIFO eviction.
pub const DEFAULT_METADATA_CACHE_CAPACITY_BYTES: usize = 64 * 1024 * 1024;

/// Nominal per-slot weight charged to [`S3FifoCache`] for type-erased metadata entries.
const NOMINAL_ENTRY_WEIGHT_BYTES: usize = 4 * 1024;

type SlotKey = (ObjectIdentity, TypeId);

#[derive(Hash)]
struct Lookup<'a>(&'a ObjectIdentity, TypeId);
impl Equivalent<SlotKey> for Lookup<'_> {
    fn equivalent(&self, key: &SlotKey) -> bool {
        self.1 == key.1 && self.0 == &key.0
    }
}

/// Format-agnostic typed `Any + Send + Sync` slot store keyed by [`ObjectIdentity`] with
/// bounded S3-FIFO eviction.
///
/// Multiple distinct metadata types `T` may coexist under the same [`ObjectIdentity`] because
/// slots are keyed by `(ObjectIdentity, TypeId::of::<T>())`.
pub struct MetadataCache {
    slots: S3FifoCache<SlotKey, Arc<dyn Any + Send + Sync>>,
}

impl Default for MetadataCache {
    fn default() -> Self {
        Self::with_capacity_bytes(DEFAULT_METADATA_CACHE_CAPACITY_BYTES)
    }
}

impl fmt::Debug for MetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetadataCache")
            .field("len", &self.len())
            .finish()
    }
}

impl MetadataCache {
    /// Creates an empty [`MetadataCache`] bounded by [`DEFAULT_METADATA_CACHE_CAPACITY_BYTES`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty [`MetadataCache`] with an explicit S3-FIFO byte capacity.
    #[must_use]
    pub fn with_capacity_bytes(capacity_bytes: usize) -> Self {
        Self {
            slots: S3FifoCache::new(capacity_bytes, 0),
        }
    }

    #[inline]
    const fn entry_weight<T>() -> usize {
        let sz = size_of::<T>();
        if sz > NOMINAL_ENTRY_WEIGHT_BYTES {
            sz
        } else {
            NOMINAL_ENTRY_WEIGHT_BYTES
        }
    }

    /// Looks up a typed metadata slot for `key`.
    /// Unversioned keys are never served so overwrites cannot return stale metadata.
    #[must_use]
    pub fn get<T: Send + Sync + 'static>(&self, key: &ObjectIdentity) -> Option<Arc<T>> {
        if !key.revision.is_pinned() {
            return None;
        }
        let slot_key = Lookup(key, TypeId::of::<T>());
        let entry = self.slots.get_equivalent(&slot_key)?;
        entry.downcast::<T>().ok()
    }

    /// Inserts or replaces a typed metadata slot for `key`, returning the previous value if any.
    /// Unversioned keys are rejected without inserting.
    pub fn insert<T: Send + Sync + 'static>(
        &self,
        key: ObjectIdentity,
        value: Arc<T>,
    ) -> Option<Arc<T>> {
        if !key.revision.is_pinned() {
            return None;
        }
        let slot_key = (key, TypeId::of::<T>());
        let erased: Arc<dyn Any + Send + Sync> = value;
        let prev =
            self.slots
                .replace(slot_key, erased, Self::entry_weight::<T>(), CacheTier::Data)?;
        prev.downcast::<T>().ok()
    }

    /// Returns the cached slot for `key`, or computes and inserts it via `init`.
    ///
    /// Note: `init` runs outside the write lock so concurrent readers are never blocked while
    /// parsing metadata. If two threads race on the same key, the first winner is retained.
    /// Unversioned keys bypass the cache and always invoke `init`.
    pub fn get_or_insert_with<T: Send + Sync + 'static>(
        &self,
        key: &ObjectIdentity,
        init: impl FnOnce() -> Arc<T>,
    ) -> Arc<T> {
        if !key.revision.is_pinned() {
            return init();
        }
        if let Some(existing) = self.get::<T>(key) {
            return existing;
        }
        let value = init();
        let slot_key = (key.clone(), TypeId::of::<T>());
        let erased: Arc<dyn Any + Send + Sync> = value.clone();
        let winner =
            self.slots
                .insert_or_get(slot_key, erased, Self::entry_weight::<T>(), CacheTier::Data);
        winner.downcast::<T>().unwrap_or(value)
    }

    /// Fallible variant of [`Self::get_or_insert_with`].
    /// Unversioned keys bypass the cache and always invoke `init`.
    pub fn get_or_try_insert_with<T: Send + Sync + 'static, E>(
        &self,
        key: &ObjectIdentity,
        init: impl FnOnce() -> Result<Arc<T>, E>,
    ) -> Result<Arc<T>, E> {
        if !key.revision.is_pinned() {
            return init();
        }
        if let Some(existing) = self.get::<T>(key) {
            return Ok(existing);
        }
        let value = init()?;
        let slot_key = (key.clone(), TypeId::of::<T>());
        let erased: Arc<dyn Any + Send + Sync> = value.clone();
        let winner =
            self.slots
                .insert_or_get(slot_key, erased, Self::entry_weight::<T>(), CacheTier::Data);
        Ok(winner.downcast::<T>().unwrap_or(value))
    }

    /// Removes and returns the typed metadata slot for `key`, if present.
    pub fn remove<T: Send + Sync + 'static>(&self, key: &ObjectIdentity) -> Option<Arc<T>> {
        if !key.revision.is_pinned() {
            return None;
        }
        let slot_key = Lookup(key, TypeId::of::<T>());
        let prev = self.slots.remove_equivalent(&slot_key)?;
        prev.downcast::<T>().ok()
    }

    /// Returns the number of cached slots across all keys and types.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Returns `true` if no metadata slots are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Clears all cached metadata slots.
    pub fn clear(&self) {
        self.slots.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{MetadataCache, NOMINAL_ENTRY_WEIGHT_BYTES};
    use crate::io::ObjectIdentity;

    #[test]
    fn metadata_cache_bounds_residency_and_supports_typed_slots() {
        let cap = NOMINAL_ENTRY_WEIGHT_BYTES * 4;
        let cache = MetadataCache::with_capacity_bytes(cap);
        assert!(cache.is_empty());

        let k0 = ObjectIdentity::immutable("f0", "v1");
        assert!(cache.insert::<u64>(k0.clone(), Arc::new(10)).is_none());
        assert_eq!(
            cache.insert::<u64>(k0.clone(), Arc::new(20)),
            Some(Arc::new(10))
        );
        assert_eq!(cache.get::<u64>(&k0), Some(Arc::new(20)));
        // Distinct types coexist under the same ObjectIdentity.
        assert!(
            cache
                .insert::<String>(k0.clone(), Arc::new("meta".into()))
                .is_none()
        );
        assert_eq!(cache.get::<String>(&k0), Some(Arc::new("meta".into())));
        assert_eq!(cache.remove::<String>(&k0), Some(Arc::new("meta".into())));
        assert!(cache.get::<String>(&k0).is_none());

        // Inserting many distinct entries must evict old entries and stay strictly bounded.
        for i in 0..32u64 {
            let k = ObjectIdentity::immutable(format!("file_{i}"), "v1");
            let got = cache.get_or_insert_with::<u64>(&k, || Arc::new(i));
            assert_eq!(*got, i);
            assert!(cache.len() <= 4, "len {} exceeded cap 4", cache.len());
        }
        assert_eq!(cache.len(), 4);

        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn metadata_cache_rejects_unversioned_identities() {
        let cache = MetadataCache::new();
        let unversioned = ObjectIdentity::named("mutable/path");
        assert!(
            cache
                .insert::<u64>(unversioned.clone(), Arc::new(1))
                .is_none()
        );
        assert!(cache.get::<u64>(&unversioned).is_none());
        assert!(cache.is_empty());

        let v1 = cache.get_or_insert_with::<u64>(&unversioned, || Arc::new(2));
        let v2 = cache.get_or_insert_with::<u64>(&unversioned, || Arc::new(3));
        assert_eq!(*v1, 2);
        assert_eq!(*v2, 3);
        let v3: Result<Arc<u64>, ()> =
            cache.get_or_try_insert_with(&unversioned, || Ok(Arc::new(4)));
        assert_eq!(*v3.unwrap(), 4);
        assert!(cache.is_empty());
        assert!(cache.remove::<u64>(&unversioned).is_none());
    }
}
