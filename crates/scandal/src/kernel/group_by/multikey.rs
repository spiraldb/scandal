// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Local integer and dictionary grouping. Only the mapping from keys to slots depends on
//! whether the domain is dense, sparse or a product of narrow domains.

use std::hash::Hash;

use rustc_hash::FxHashMap;
use vortex_mask::Mask;

use super::*;

#[derive(Default)]
struct Groups {
    rows: Vec<u32>,
    first: Vec<u32>,
    counts: Vec<u64>,
}

impl Groups {
    // The caller checks the batch length fits u32. Even for all distinct
    // keys, the last slot and row are strictly below the vacant sentinel.
    #[allow(clippy::cast_possible_truncation)]
    fn push(&mut self, slot: &mut u32) {
        if *slot == u32::MAX {
            *slot = self.counts.len() as u32;
            self.first.push(self.rows.len() as u32);
            self.counts.push(0);
        }
        self.counts[*slot as usize] += 1;
        self.rows.push(*slot);
    }

    fn hashed<K: Eq + Hash>(keys: impl ExactSizeIterator<Item = K>) -> Option<Self> {
        let mut groups = Self::default();
        groups.rows.reserve(keys.len());
        let mut map = FxHashMap::default();
        for key in keys {
            groups.push(map.entry(key).or_insert(u32::MAX));
        }
        Some(groups)
    }

    fn single<T: Copy + Into<i128> + Eq + Hash>(values: &[T], valid: &Mask) -> Option<Self> {
        let Some(domain) = Domain::narrow(values, valid) else {
            return Self::hashed(
                values
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| valid.value(i).then_some(v)),
            );
        };
        let mut slots = vec![u32::MAX; domain.size];
        let mut groups = Self::default();
        groups.rows.reserve(values.len());
        for code in domain.codes(values, valid) {
            groups.push(&mut slots[code]);
        }
        Some(groups)
    }
}

/// Code zero denotes null. Widen before subtraction so signed extremes
/// and large unsigned keys need no special cases.
struct Domain {
    base: i128,
    size: usize,
}

impl Domain {
    fn narrow<T: Copy + Into<i128>>(values: &[T], valid: &Mask) -> Option<Self> {
        let mut low = i128::MAX;
        let mut high = i128::MIN;
        for (i, &v) in values.iter().enumerate() {
            if valid.value(i) {
                let value = v.into();
                low = low.min(value);
                high = high.max(value);
                if high - low > 65_536 {
                    return None;
                }
            }
        }
        let size = if low > high {
            1
        } else {
            usize::try_from(high - low + 2).ok()?
        };
        Some(Self { base: low, size })
    }

    #[allow(clippy::cast_possible_truncation)]
    fn codes<'a, T: Copy + Into<i128>>(
        &'a self,
        values: &'a [T],
        valid: &'a Mask,
    ) -> impl Iterator<Item = usize> + 'a {
        values.iter().enumerate().map(move |(i, &value)| {
            if valid.value(i) {
                (value.into() - self.base + 1) as usize
            } else {
                0
            }
        })
    }

    fn append<T: Copy + Into<i128>>(
        values: &[T],
        valid: &Mask,
        packed: &mut [u64],
        bits: &mut u32,
    ) -> Option<()> {
        let domain = Self::narrow(values, valid)?;
        let width = usize::BITS - (domain.size - 1).leading_zeros();
        if *bits + width > 64 {
            return None;
        }
        if width != 0 {
            for (key, code) in packed.iter_mut().zip(domain.codes(values, valid)) {
                *key |= (code as u64) << *bits;
            }
            *bits += width;
        }
        Some(())
    }
}

pub(super) fn try_integer_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let integer = |key: &ArrayRef| {
        key.dtype().is_int()
            || matches!(key.dtype(), DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some())
    };
    let eligible = |key: &ArrayRef| {
        key.as_opt::<Constant>().is_some()
            || integer(key)
            || (keys.len() > 1
                && matches!(key.dtype(), DType::Utf8(_) | DType::Binary(_))
                && key.as_opt::<Dict>().is_some())
    };
    if batch.len() > u32::MAX as usize || keys.len() > 4 || !keys.iter().all(eligible) {
        return Ok(None);
    }

    let groups = if let [key] = keys {
        let prim = integer_storage(key, ctx)?;
        let valid = prim.validity()?.execute_mask(batch.len(), ctx)?;
        match_each_integer_ptype!(prim.ptype(), |T| {
            Groups::single(prim.as_slice::<T>(), &valid)
        })
    } else {
        let mut packed = vec![0; batch.len()];
        let mut bits = 0;
        let ordered = aggs.iter().any(|req| !req.permits_reordered_partials());
        for key in keys {
            if key.as_opt::<Constant>().is_some() {
                continue;
            }
            let extension = key.as_opt::<Extension>();
            let storage = extension.as_ref().map_or(key, |ext| ext.storage_array());
            if let Some(dict) = storage.as_opt::<Dict>()
                && dictionary::pack_dictionary(
                    dict,
                    &mut packed,
                    &mut bits,
                    ordered,
                    opts.slots,
                    ctx,
                )?
            {
                continue;
            }
            // Aliasing integer dictionaries can still group by decoded value.
            if !integer(key) {
                return Ok(None);
            }
            let prim = integer_storage(key, ctx)?;
            let valid = prim.validity()?.execute_mask(batch.len(), ctx)?;
            let appended = match_each_integer_ptype!(prim.ptype(), |T| {
                Domain::append(prim.as_slice::<T>(), &valid, &mut packed, &mut bits)
            });
            if appended.is_none() {
                return Ok(None);
            }
        }
        Groups::hashed(packed.into_iter())
    };

    let Some(groups) = groups else {
        return Ok(None);
    };
    let take = PrimitiveArray::from_iter(groups.first).into_array();
    let mut cols = Vec::with_capacity(keys.len() + aggs.len());
    for key in keys {
        cols.push(key.take(take.clone())?);
    }
    Slots {
        rows: &groups.rows,
        counts: &groups.counts,
        active: &(0..groups.counts.len()).collect::<Vec<_>>(),
        reorderable_floats: opts.reorderable_floats,
    }
    .aggregate(batch, cols, aggs, ctx)
    .map(Some)
}
