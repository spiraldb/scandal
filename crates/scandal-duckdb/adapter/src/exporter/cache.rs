// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use parking_lot::Mutex;
use vortex::array::ArrayRef;
use vortex::array::Canonical;
use vortex_utils::aliases::hash_map::HashMap;

use crate::duckdb::ReusableDict;
use crate::duckdb::Vector;

/// Thread-safe, zero-allocation-on-default map for conversion cache entries.
pub(crate) struct CacheMap<V>(Mutex<HashMap<usize, V>>);

impl<V> Default for CacheMap<V> {
    fn default() -> Self {
        Self(Mutex::new(HashMap::default()))
    }
}

impl<V: Clone> CacheMap<V> {
    pub(crate) fn get_cloned(&self, key: &usize) -> Option<V> {
        self.0.lock().get(key).cloned()
    }
}

impl<V> CacheMap<V> {
    pub(crate) fn contains_key(&self, key: &usize) -> bool {
        self.0.lock().contains_key(key)
    }

    pub(crate) fn insert(&self, key: usize, value: V) {
        self.0.lock().insert(key, value);
    }

    pub(crate) fn len(&self) -> usize {
        self.0.lock().len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.lock().is_empty()
    }

    pub(crate) fn clear(&self) {
        self.0.lock().clear();
    }
}

/// Cache for array conversions from Vortex to DuckDB.
///
/// Uses the memory address of `ArrayRef` pointers as cache keys
/// to avoid redundant conversions of the same array instances.
/// We hold on to the `ArrayRef` to ensure that the key (ptr addr) doesn't get reused.
#[derive(Default)]
pub struct ConversionCache {
    pub(crate) dict_cache: CacheMap<(ArrayRef, ReusableDict)>,
    pub(crate) values_cache: CacheMap<(ArrayRef, Arc<Mutex<Vector>>)>,
    pub(crate) canonical_cache: CacheMap<(ArrayRef, Canonical)>,
}

impl ConversionCache {
    /// Total cached array conversions across all three sub-caches.
    pub(crate) fn len(&self) -> usize {
        self.dict_cache.len() + self.values_cache.len() + self.canonical_cache.len()
    }

    /// Drops all cached conversions so long-lived multi-file workers bound memory between batches.
    pub(crate) fn clear(&self) {
        self.dict_cache.clear();
        self.values_cache.clear();
        self.canonical_cache.clear();
    }
}
