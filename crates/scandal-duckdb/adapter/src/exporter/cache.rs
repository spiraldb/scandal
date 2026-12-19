// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::hash::Hash;
use std::sync::Arc;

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

/// Pin the source alongside its conversion so its address cannot be reused.
/// Legacy scans share these maps across readers. V3 has one cache per worker.
type Conversions<T, K = usize> = Mutex<HashMap<K, (ArrayRef, T)>>;

#[derive(Default)]
pub struct ConversionCache {
    dict_cache: Conversions<Arc<ReusableDict>, (usize, bool)>,
    values_cache: Conversions<Arc<Mutex<Vector>>>,
    canonical_cache: Conversions<Canonical>,
}

impl ConversionCache {
    /// Best-effort bounded trim for a cache shared across scan workers.
    pub(crate) fn trim_shared(&self, limit: usize) {
        let dict_len = self.dict_cache.lock().len();
        let values_len = self.values_cache.lock().len();
        let canonical_len = self.canonical_cache.lock().len();
        if dict_len + values_len + canonical_len > limit {
            self.dict_cache.lock().clear();
            self.values_cache.lock().clear();
            self.canonical_cache.lock().clear();
        }
    }

    /// Never hold a map lock across recursive conversion or a DuckDB call.
    /// Concurrent readers may race to convert, but publish just one instance.
    fn get_or_convert<K: Eq + Hash, T: Clone>(
        map: &Conversions<T, K>,
        key: K,
        source: ArrayRef,
        convert: impl FnOnce(ArrayRef) -> VortexResult<T>,
    ) -> VortexResult<T> {
        if let Some((_, value)) = map.lock().get(&key) {
            return Ok(value.clone());
        }
        let value = convert(source.clone())?;
        let mut cache = map.lock();
        let result = match cache.entry(key) {
            Entry::Occupied(entry) => entry.get().1.clone(),
            Entry::Vacant(entry) => entry.insert((source, value)).1.clone(),
        };
        // The losing conversion can release a DuckDB vector on drop.
        drop(cache);
        Ok(result)
    }

    pub(super) fn has_values(&self, source: &ArrayRef, null_slot: bool) -> bool {
        let key = source.addr();
        self.dict_cache.lock().contains_key(&(key, null_slot))
            || self.canonical_cache.lock().contains_key(&key)
    }

    pub(super) fn canonical(
        &self,
        values: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Canonical> {
        Self::get_or_convert(&self.canonical_cache, values.addr(), values, |values| {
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
            .get(&(values.addr(), null_slot))
            .map(|(_, dict)| Arc::clone(dict))
    }

    pub(super) fn dictionary(
        &self,
        values: ArrayRef,
        ctx: &mut ExecutionCtx,
        null_slot: bool,
    ) -> VortexResult<Arc<ReusableDict>> {
        let key = (values.addr(), null_slot);
        Self::get_or_convert(&self.dict_cache, key, values, |values| {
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
        Self::get_or_convert(&self.values_cache, elements.addr(), elements, |elements| {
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
        !self.dict_cache.lock().is_empty()
    }
}
