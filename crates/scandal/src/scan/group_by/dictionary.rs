// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::stats::{Stat, StatsProvider};
use vortex_mask::Mask;

use super::*;
use crate::morsel::CanonicalSlots;

struct DictionaryCodes {
    codes: PrimitiveArray,
    valid: Mask,
    dict_len: usize,
}

impl DictionaryCodes {
    fn new(dict: ArrayView<'_, Dict>, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
        let valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
        Ok(Self {
            codes,
            valid,
            dict_len: dict.values().len(),
        })
    }

    #[inline]
    fn checked_slot(
        &self,
        code: impl TryInto<usize> + Copy + std::fmt::Display,
    ) -> VortexResult<usize> {
        code.try_into()
            .ok()
            .filter(|&slot| slot < self.dict_len)
            .ok_or_else(|| {
                vortex_err!(
                    "dictionary code {code} out of bounds for {} values",
                    self.dict_len
                )
            })
    }

    /// Reserve the extra slot only for null codes. Null payloads are arbitrary.
    fn for_each(&self, mut visit: impl FnMut(usize)) -> VortexResult<()> {
        let all_valid = self.valid.all_true();
        match_each_integer_ptype!(self.codes.ptype(), |C| {
            for (row, &code) in self.codes.as_slice::<C>().iter().enumerate() {
                if !all_valid && !self.valid.value(row) {
                    visit(self.dict_len);
                    continue;
                }
                let slot = self.checked_slot(code)?;
                visit(slot);
            }
        });
        Ok(())
    }
}

/// Prove uniqueness for string, integer and temporal dictionaries with one hash per
/// referenced code. Other representations conservatively decline the proof.
fn distinct_keys(keys: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
    if keys.len() <= 1 {
        return Ok(true);
    }
    if keys.dtype().is_int()
        || matches!(keys.dtype(), DType::Extension(ext)
        if ext.metadata_opt::<AnyTemporal>().is_some())
    {
        let prim = integer_storage(keys, ctx)?;
        let valid = prim.validity()?.execute_mask(keys.len(), ctx)?;
        return match_each_integer_ptype!(prim.ptype(), |T| {
            let mut seen = FxHashSet::default();
            Ok(prim
                .as_slice::<T>()
                .iter()
                .enumerate()
                .all(|(i, &value)| seen.insert(valid.value(i).then_some(value))))
        });
    }
    if !matches!(keys.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        return Ok(false);
    }
    let views = keys.clone().execute::<VarBinViewArray>(ctx)?;
    let valid = views.validity()?.execute_mask(keys.len(), ctx)?;
    let mut seen = FxHashSet::default();
    Ok((0..keys.len()).all(|i| seen.insert(valid.value(i).then(|| views.bytes_at(i)))))
}

fn dict_all_valid_and_distinct_cached(
    values: &ArrayRef,
    slots: Option<&CanonicalSlots>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let mut compute = || -> VortexResult<bool> {
        if !values
            .validity()?
            .execute_mask(values.len(), ctx)?
            .all_true()
        {
            return Ok(false);
        }
        distinct_keys(values, ctx)
    };
    match slots {
        Some(cache) => cache.get_or_insert_dict_distinct(values, compute),
        None => compute(),
    }
}

/// Aliased codes create extra partials for one logical key. Only order-sensitive
/// measures need a proof that those partials cannot reorder the input.
pub(super) fn pack_dictionary(
    dict: ArrayView<'_, Dict>,
    packed: &mut [u64],
    bits: &mut u32,
    ordered: bool,
    slots_cache: Option<&CanonicalSlots>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    let values = dict.values();
    let width = usize::BITS - values.len().leading_zeros();
    if *bits + width > 64
        || (ordered && !dict_all_valid_and_distinct_cached(values, slots_cache, ctx)?)
    {
        return Ok(false);
    }
    let slots = DictionaryCodes::new(dict, ctx)?;
    let mut row = 0;
    slots.for_each(|slot| {
        if width != 0 {
            packed[row] |= (slot as u64) << *bits;
        }
        row += 1;
    })?;
    *bits += width;
    Ok(true)
}

// Referencing every value says nothing about surplus out-of-bounds codes.
// Use only resident bounds here. The regular path validates while grouping.
fn codes_in_bounds(codes: &ArrayRef, len: usize) -> bool {
    let stats = codes.statistics();
    let bound = |stat| {
        stats
            .get(stat)
            .into_inner()?
            .as_primitive()
            .as_opt::<usize>()?
    };
    (!codes.dtype().is_signed_int() || bound(Stat::Min).is_some())
        && bound(Stat::Max).is_some_and(|max| max < len)
}

pub(super) fn try_eval_dict_key_group_by(
    batch: &ArrayRef,
    dict: ArrayView<'_, Dict>,
    key_dtype: &DType,
    aggs: &[AggRequest],
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let raw_values = dict.values();
    let values = wrap_storage(raw_values.clone(), key_dtype)?;
    let dict_len = values.len();
    // The reference proof covers values, not null codes. A null code
    // can add another group even when every value occurs.
    if aggs.is_empty()
        && dict.has_all_values_referenced()
        && codes_in_bounds(dict.codes(), dict_len)
        && matches!(
            dict.codes().validity()?,
            Validity::NonNullable | Validity::AllValid
        )
    {
        let key = if values.dtype() == key_dtype {
            values
        } else {
            values.cast(key_dtype.clone())?
        };
        return Ok(Some(
            StructArray::try_new(
                group_by_field_names(1, 0),
                vec![key],
                dict_len,
                Validity::NonNullable,
            )?
            .into_array(),
        ));
    }
    if batch.len() > u32::MAX as usize || dict_len > u32::MAX as usize {
        return Ok(None);
    }
    let slots = DictionaryCodes::new(dict, ctx)?;
    let n = slots.codes.len();

    if aggs.is_empty() {
        let names = group_by_field_names(1, 0);
        let mut hit_codes: Vec<u32> = Vec::new();
        let mut saw_null = false;
        if dict_len <= n {
            // Dense direct-indexed seen bitmap (`O(dict_len <= n)`).
            let mut seen = vec![false; dict_len];
            slots.for_each(|slot| {
                if slot == dict_len {
                    saw_null = true;
                } else if !seen[slot] {
                    seen[slot] = true;
                    hit_codes.push(slot as u32);
                }
            })?;
        } else {
            // Sparse `O(n)` hash set when `dict_len > n`: never allocate `O(dict_len)`.
            let mut seen = FxHashSet::default();
            slots.for_each(|slot| {
                if slot == dict_len {
                    saw_null = true;
                } else if seen.insert(slot as u32) {
                    hit_codes.push(slot as u32);
                }
            })?;
        }

        let key_col = materialize_dict_hit_keys(&values, &hit_codes, saw_null, key_dtype)?;
        let out_len = key_col.len();
        return Ok(Some(
            StructArray::try_new(names, vec![key_col], out_len, Validity::NonNullable)?
                .into_array(),
        ));
    }

    // Compact slots to `0..num_active` so downstream accumulators allocate strictly
    // `O(num_active)` instead of `O(dict_len)`.
    let mut hit_codes: Vec<u32> = Vec::new();
    let mut group_counts: Vec<u64> = Vec::new();
    let mut row_slots = Vec::with_capacity(n);
    let mut null_slot = u32::MAX;

    if dict_len <= n {
        let mut code_to_slot = vec![u32::MAX; dict_len];
        slots.for_each(|code| {
            let compact = if code == dict_len {
                if null_slot == u32::MAX {
                    null_slot = group_counts.len() as u32;
                    group_counts.push(0);
                }
                null_slot
            } else {
                let entry = &mut code_to_slot[code];
                if *entry == u32::MAX {
                    *entry = group_counts.len() as u32;
                    hit_codes.push(code as u32);
                    group_counts.push(0);
                }
                *entry
            };
            group_counts[compact as usize] += 1;
            row_slots.push(compact);
        })?;
    } else {
        let mut code_to_slot: FxHashMap<u32, u32> = FxHashMap::default();
        slots.for_each(|code| {
            let compact = if code == dict_len {
                if null_slot == u32::MAX {
                    null_slot = group_counts.len() as u32;
                    group_counts.push(0);
                }
                null_slot
            } else {
                let next_slot = group_counts.len() as u32;
                let entry = code_to_slot.entry(code as u32).or_insert_with(|| {
                    hit_codes.push(code as u32);
                    group_counts.push(0);
                    next_slot
                });
                *entry
            };
            group_counts[compact as usize] += 1;
            row_slots.push(compact);
        })?;
    }

    let saw_null = null_slot != u32::MAX;
    let mut active_slots: Vec<usize> = Vec::with_capacity(group_counts.len());
    for s in 0..group_counts.len() {
        if s as u32 != null_slot {
            active_slots.push(s);
        }
    }
    if saw_null {
        active_slots.push(null_slot as usize);
    }

    let key_col = materialize_dict_hit_keys(&values, &hit_codes, saw_null, key_dtype)?;
    // Codes need not be unique by logical value. For example a null code
    // and a code pointing at a null value belong to one group. Splitting a
    // group by code can reorder its rows even if each slot is stable.
    if aggs.iter().any(|req| !req.permits_reordered_partials())
        && !dict_all_valid_and_distinct_cached(raw_values, opts.slots, ctx)?
        && !distinct_keys(&key_col, ctx)?
    {
        // Integer keys can be grouped by decoded value. Other keys retain
        // the original row order through the streaming singleton path.
        return Ok(None);
    }
    Slots {
        rows: &row_slots,
        counts: &group_counts,
        active: &active_slots,
        reorderable_floats: opts.reorderable_floats,
    }
    .aggregate(batch, vec![key_col], aggs, ctx)
    .map(Some)
}

fn materialize_dict_hit_keys(
    values: &ArrayRef,
    hit_codes: &[u32],
    saw_null: bool,
    out_dtype: &DType,
) -> VortexResult<ArrayRef> {
    let taken = if hit_codes.is_empty() {
        None
    } else {
        let idx = PrimitiveArray::from_iter(hit_codes.iter().copied()).into_array();
        Some(values.take(idx)?)
    };
    let out = match (taken, saw_null) {
        (Some(arr), false) => arr,
        (None, true) => ConstantArray::new(Scalar::null(out_dtype.as_nullable()), 1).into_array(),
        (None, false) => Canonical::try_empty(out_dtype)?.into_array(),
        (Some(arr), true) => {
            let nullable_dt = out_dtype.as_nullable();
            let left = if arr.dtype() == &nullable_dt {
                arr
            } else {
                arr.cast(nullable_dt.clone())?
            };
            let right = ConstantArray::new(Scalar::null(nullable_dt.clone()), 1).into_array();
            ChunkedArray::try_new(vec![left, right], nullable_dt)?.into_array()
        }
    };
    if out.dtype() == out_dtype {
        Ok(out)
    } else {
        out.cast(out_dtype.clone())
    }
}
