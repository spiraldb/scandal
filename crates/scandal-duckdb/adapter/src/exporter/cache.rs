// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use vortex::array::ArrayRef;
use vortex::array::Canonical;
use vortex::array::ExecutionCtx;
use vortex::array::IntoArray;
use vortex::array::arrays::{ChunkedArray, ConstantArray};
use vortex::array::builtins::ArrayBuiltins;
use vortex::error::VortexResult;
use vortex::scalar::Scalar;
use vortex_utils::aliases::hash_map::{Entry, HashMap};

use crate::duckdb::LogicalType;
use crate::duckdb::ReusableDict;
use crate::duckdb::Vector;

use super::new_array_exporter_with_flatten;

/// Default byte budget for cached conversions.
const DEFAULT_CACHE_BUDGET_BYTES: usize = 64 * 1024 * 1024;

struct BoundedMap<K, T> {
    map: HashMap<K, (ArrayRef, T, usize)>,
    fifo: VecDeque<K>,
    bytes: usize,
}

impl<K, T> Default for BoundedMap<K, T> {
    fn default() -> Self {
        Self {
            map: HashMap::default(),
            fifo: VecDeque::new(),
            bytes: 0,
        }
    }
}

/// Pin the source alongside its conversion so its address cannot be reused.
/// Workers share conversions of the same dictionary.
type Conversions<T, K = usize> = Mutex<BoundedMap<K, T>>;

pub struct ConversionCache {
    dict_cache: Conversions<Arc<ReusableDict>, (usize, bool)>,
    values_cache: Conversions<Arc<Mutex<Vector>>>,
    canonical_cache: Conversions<Canonical>,
    total_bytes: AtomicUsize,
    account: Option<crate::allocator::Account>,
    budget_bytes: usize,
}

impl Drop for ConversionCache {
    fn drop(&mut self) {
        if let Some(account) = &self.account {
            account.update(-(*self.total_bytes.get_mut() as i64));
        }
    }
}

impl Default for ConversionCache {
    fn default() -> Self {
        Self::with_budget_bytes(DEFAULT_CACHE_BUDGET_BYTES)
    }
}

impl ConversionCache {
    pub(crate) fn accounted(account: crate::allocator::Account) -> Self {
        let mut cache = Self::default();
        cache.account = Some(account);
        cache
    }

    pub(crate) fn with_budget_bytes(budget_bytes: usize) -> Self {
        Self {
            dict_cache: Mutex::default(),
            values_cache: Mutex::default(),
            canonical_cache: Mutex::default(),
            total_bytes: AtomicUsize::new(0),
            account: None,
            budget_bytes,
        }
    }

    fn evict_map<K: Eq + Hash, T>(&self, map: &Conversions<T, K>, target_bytes: usize) {
        let mut evicted = Vec::new();
        {
            let mut guard = map.lock();
            while self.total_bytes.load(Ordering::Relaxed) > target_bytes
                && let Some(oldest) = guard.fifo.pop_front()
            {
                if let Some((source, value, bytes)) = guard.map.remove(&oldest) {
                    guard.bytes = guard.bytes.saturating_sub(bytes);
                    if let Some(account) = &self.account {
                        account.update(-(bytes as i64));
                    }
                    self.total_bytes.fetch_sub(bytes, Ordering::Relaxed);
                    // Drop DuckDB vectors and Vortex arrays outside the lock.
                    evicted.push((source, value));
                }
            }
        }
        drop(evicted);
    }

    fn evict_if_over_budget(&self) {
        if self.total_bytes.load(Ordering::Relaxed) <= self.budget_bytes {
            return;
        }
        let target = self.budget_bytes / 2;
        self.evict_map(&self.dict_cache, target);
        self.evict_map(&self.canonical_cache, target);
        self.evict_map(&self.values_cache, target);
    }

    /// Never hold a map lock across recursive conversion or a DuckDB call.
    /// Concurrent readers may race to convert, but publish just one instance.
    fn get_or_convert<K: Eq + Hash + Clone, T: Clone>(
        &self,
        map: &Conversions<T, K>,
        key: K,
        source: ArrayRef,
        convert: impl FnOnce(ArrayRef) -> VortexResult<T>,
    ) -> VortexResult<T> {
        if let Some((_, value, _)) = map.lock().map.get(&key) {
            return Ok(value.clone());
        }
        let entry_bytes = usize::try_from(source.nbytes()).unwrap_or(usize::MAX);
        let value = convert(source.clone())?;
        if entry_bytes > self.budget_bytes {
            // Skip caching oversized entries so one large dictionary cannot evict hot entries.
            return Ok(value);
        }
        let mut cache = map.lock();
        let result = match cache.map.entry(key.clone()) {
            Entry::Occupied(entry) => entry.get().1.clone(),
            Entry::Vacant(entry) => {
                let inserted = entry.insert((source, value, entry_bytes)).1.clone();
                cache.fifo.push_back(key);
                cache.bytes = cache.bytes.saturating_add(entry_bytes);
                if let Some(account) = &self.account {
                    account.update(entry_bytes as i64);
                }
                self.total_bytes.fetch_add(entry_bytes, Ordering::Relaxed);
                inserted
            }
        };
        // The losing conversion can release a DuckDB vector on drop.
        drop(cache);
        self.evict_if_over_budget();
        Ok(result)
    }

    pub(super) fn has_values(&self, source: &ArrayRef, null_slot: bool) -> bool {
        let key = source.addr();
        self.dict_cache.lock().map.contains_key(&(key, null_slot))
            || self.canonical_cache.lock().map.contains_key(&key)
    }

    pub(super) fn canonical(
        &self,
        values: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Canonical> {
        self.get_or_convert(&self.canonical_cache, values.addr(), values, |values| {
            values.execute::<Canonical>(ctx)
        })
    }

    pub(super) fn get_dictionary(
        &self,
        values: &ArrayRef,
        null_slot: bool,
    ) -> Option<Arc<ReusableDict>> {
        self.dict_cache
            .lock()
            .map
            .get(&(values.addr(), null_slot))
            .map(|(_, dict, _)| Arc::clone(dict))
    }

    pub(super) fn dictionary(
        &self,
        values: ArrayRef,
        ctx: &mut ExecutionCtx,
        null_slot: bool,
    ) -> VortexResult<Arc<ReusableDict>> {
        let key = (values.addr(), null_slot);
        self.get_or_convert(&self.dict_cache, key, values, |values| {
            let values = if null_slot {
                // Pad before export. A flat vector can borrow immutable buffers of
                // exactly the original length, including the validity bitmap.
                let dtype = values.dtype().as_nullable();
                let null = ConstantArray::new(Scalar::null(dtype.clone()), 1).into_array();
                ChunkedArray::try_new([values.cast(dtype.clone())?, null], dtype)?
                    .into_array()
                    .execute::<Canonical>(ctx)?
                    .into_array()
            } else {
                values
            };
            let len = values.len();
            let mut dict = ReusableDict::new(values.dtype().try_into()?, len)?;
            let vector = dict.vector();
            new_array_exporter_with_flatten(values, self, ctx, true)?
                .export(0, len, vector, ctx)?;
            // Even in flatten mode an exporter can install a constant, replacing
            // the original buffer. Flatten uses the current buffer's logical size.
            // TupleDataScatter indexes the resulting flat storage by dictionary code.
            // SAFETY: the successful export populated the dictionary vector buffer.
            unsafe { vector.set_size(len)? };
            vector.flatten();
            Ok(Arc::new(dict))
        })
    }

    pub(super) fn list_elements(
        &self,
        elements: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Arc<Mutex<Vector>>> {
        self.get_or_convert(&self.values_cache, elements.addr(), elements, |elements| {
            let ty: LogicalType = elements.dtype().try_into()?;
            let len = elements.len();
            let mut vector = Vector::with_capacity(&ty, len);
            if len != 0 {
                new_array_exporter_with_flatten(elements, self, ctx, true)?.export(
                    0,
                    len,
                    &mut vector,
                    ctx,
                )?;
            }
            Ok(Arc::new(Mutex::new(vector)))
        })
    }

    #[cfg(test)]
    pub(super) fn has_dictionaries(&self) -> bool {
        !self.dict_cache.lock().map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use vortex::array::IntoArray;
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::error::VortexResult;

    use crate::SESSION;
    use crate::exporter::ConversionCache;

    #[test]
    fn conversion_cache_evicts_oldest_entries_when_over_budget() -> VortexResult<()> {
        // Each 4-element i64 array is 32 bytes. Budget = 48 bytes evicts down to 24 bytes
        // once a second array pushes total_bytes past 48.
        let cache = ConversionCache::with_budget_bytes(48);
        let mut ctx = SESSION.create_execution_ctx();
        let first = PrimitiveArray::from_iter([1i64, 2, 3, 4]).into_array();
        let second = PrimitiveArray::from_iter([5i64, 6, 7, 8]).into_array();

        drop(cache.dictionary(first.clone(), &mut ctx, false)?);
        assert!(cache.get_dictionary(&first, false).is_some());

        drop(cache.dictionary(second.clone(), &mut ctx, false)?);
        assert!(cache.get_dictionary(&first, false).is_none());
        assert!(cache.get_dictionary(&second, false).is_none());
        assert_eq!(cache.total_bytes.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[test]
    fn conversion_cache_skips_oversized_entry_without_evicting_hot_entries() -> VortexResult<()> {
        let cache = ConversionCache::with_budget_bytes(48);
        let mut ctx = SESSION.create_execution_ctx();
        let hot = PrimitiveArray::from_iter([1i64, 2, 3, 4]).into_array(); // 32 bytes
        let oversized = PrimitiveArray::from_iter(0i64..16).into_array(); // 128 bytes > 48

        drop(cache.dictionary(hot.clone(), &mut ctx, false)?);
        assert!(cache.get_dictionary(&hot, false).is_some());

        drop(cache.dictionary(oversized.clone(), &mut ctx, false)?);
        assert!(cache.get_dictionary(&hot, false).is_some());
        assert!(cache.get_dictionary(&oversized, false).is_none());
        assert_eq!(cache.total_bytes.load(Ordering::Relaxed), 32);
        Ok(())
    }
}
