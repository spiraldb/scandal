// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Format-agnostic typed scan-global metadata cache keyed by [`ObjectIdentity`].
//!
//! Provides a DuckDB `global_init`-style state container for parsed footers, file schemas,
//! Parquet metadata, or Vortex segment maps without coupling `scandal` core to any specific
//! file format.

use std::any::{Any, TypeId};
use std::fmt;
use std::sync::Arc;

use hashbrown::{Equivalent, HashMap};
use parking_lot::RwLock;
use rustc_hash::FxBuildHasher;

use super::ObjectIdentity;

type SlotKey = (ObjectIdentity, TypeId);

#[derive(Hash)]
struct Lookup<'a>(&'a ObjectIdentity, TypeId);
impl Equivalent<SlotKey> for Lookup<'_> {
    fn equivalent(&self, key: &SlotKey) -> bool {
        self.1 == key.1 && self.0 == &key.0
    }
}

/// Format-agnostic typed `Any + Send + Sync` slot store keyed by [`ObjectIdentity`].
///
/// Multiple distinct metadata types `T` may coexist under the same [`ObjectIdentity`] because
/// slots are keyed by `(ObjectIdentity, TypeId::of::<T>())`.
#[derive(Default)]
pub struct MetadataCache {
    slots: RwLock<HashMap<SlotKey, Arc<dyn Any + Send + Sync>, FxBuildHasher>>,
}

impl fmt::Debug for MetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = self.slots.read().len();
        f.debug_struct("MetadataCache").field("len", &len).finish()
    }
}

impl MetadataCache {
    /// Creates an empty [`MetadataCache`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Looks up a typed metadata slot for `key`.
    #[must_use]
    pub fn get<T: Send + Sync + 'static>(&self, key: &ObjectIdentity) -> Option<Arc<T>> {
        let slot_key = Lookup(key, TypeId::of::<T>());
        let guard = self.slots.read();
        let entry = guard.get(&slot_key)?;
        Arc::clone(entry).downcast::<T>().ok()
    }

    /// Inserts or replaces a typed metadata slot for `key`, returning the previous value if any.
    pub fn insert<T: Send + Sync + 'static>(
        &self,
        key: ObjectIdentity,
        value: Arc<T>,
    ) -> Option<Arc<T>> {
        let slot_key = (key, TypeId::of::<T>());
        let erased: Arc<dyn Any + Send + Sync> = value;
        let prev = self.slots.write().insert(slot_key, erased)?;
        prev.downcast::<T>().ok()
    }

    /// Returns the cached slot for `key`, or computes and inserts it via `init`.
    ///
    /// Note: `init` runs outside the write lock so concurrent readers are never blocked while
    /// parsing metadata. If two threads race on the same key, the first winner is retained.
    pub fn get_or_insert_with<T: Send + Sync + 'static>(
        &self,
        key: &ObjectIdentity,
        init: impl FnOnce() -> Arc<T>,
    ) -> Arc<T> {
        if let Some(existing) = self.get::<T>(key) {
            return existing;
        }
        let value = init();
        let slot_key = (key.clone(), TypeId::of::<T>());
        let mut guard = self.slots.write();
        if let Some(existing) = guard.get(&slot_key)
            && let Ok(typed) = Arc::clone(existing).downcast::<T>()
        {
            return typed;
        }
        let erased: Arc<dyn Any + Send + Sync> = value.clone();
        guard.insert(slot_key, erased);
        value
    }

    /// Fallible variant of [`Self::get_or_insert_with`].
    pub fn get_or_try_insert_with<T: Send + Sync + 'static, E>(
        &self,
        key: &ObjectIdentity,
        init: impl FnOnce() -> Result<Arc<T>, E>,
    ) -> Result<Arc<T>, E> {
        if let Some(existing) = self.get::<T>(key) {
            return Ok(existing);
        }
        let value = init()?;
        let slot_key = (key.clone(), TypeId::of::<T>());
        let mut guard = self.slots.write();
        if let Some(existing) = guard.get(&slot_key)
            && let Ok(typed) = Arc::clone(existing).downcast::<T>()
        {
            return Ok(typed);
        }
        let erased: Arc<dyn Any + Send + Sync> = value.clone();
        guard.insert(slot_key, erased);
        Ok(value)
    }

    /// Removes and returns the typed metadata slot for `key`, if present.
    pub fn remove<T: Send + Sync + 'static>(&self, key: &ObjectIdentity) -> Option<Arc<T>> {
        let slot_key = Lookup(key, TypeId::of::<T>());
        let prev = self.slots.write().remove(&slot_key)?;
        prev.downcast::<T>().ok()
    }

    /// Returns the number of cached slots across all keys and types.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.read().len()
    }

    /// Returns `true` if no metadata slots are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.read().is_empty()
    }

    /// Clears all cached metadata slots.
    pub fn clear(&self) {
        self.slots.write().clear();
    }
}
