// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::{VarBinView, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::stats::{Stat, StatsProvider};
use vortex_mask::Mask;

use super::*;
use crate::kernel::histogram::Counts;

pub(super) struct DictionaryCodes {
    codes: PrimitiveArray,
    valid: Mask,
    dict_len: usize,
}

impl DictionaryCodes {
    pub(super) fn new(dict: ArrayView<'_, Dict>, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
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
    pub(super) fn for_each(&self, mut visit: impl FnMut(usize)) -> VortexResult<()> {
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
    let resolved = views.resolved_views();
    let mut seen = FxHashSet::default();
    seen.reserve(keys.len());
    Ok((0..keys.len()).all(|i| seen.insert(valid.value(i).then(|| resolved.bytes(i)))))
}

pub(super) fn unique_non_null(values: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
    if !values
        .validity()?
        .execute_mask(values.len(), ctx)?
        .all_true()
    {
        return Ok(false);
    }
    distinct_keys(values, ctx)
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
    scratch: &mut GroupScratch,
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
            let mut seen = vec![false; dict_len + 1];
            slots.for_each(|slot| {
                if !seen[slot] {
                    seen[slot] = true;
                    if slot != dict_len {
                        hit_codes.push(slot as u32);
                    }
                }
            })?;
            saw_null = seen[dict_len];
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

        let key_col =
            materialize_dict_hit_keys(&values, &hit_codes, saw_null, key_dtype, ctx.allocator())?;
        let out_len = key_col.len();
        return Ok(Some(
            StructArray::try_new(names, vec![key_col], out_len, Validity::NonNullable)?
                .into_array(),
        ));
    }

    let track = aggs.iter().any(|a| !a.is_row_count());
    let groups = &mut scratch.groups;
    groups.reset();
    let hit_codes = &mut groups.first;
    let row_slots = &mut groups.rows;
    let group_counts = &mut groups.counts;
    let active_slots = &mut groups.active;
    if track {
        row_slots.reserve(n);
    }
    let mut null_slot = None;
    if dict_len <= n {
        // Codes already are group IDs. Keep the null bucket last on output.
        group_counts.resize(dict_len + 1, 0u64);
        slots.for_each(|code| {
            let count = &mut group_counts[code];
            if *count == 0 {
                if code == dict_len {
                    null_slot = Some(code);
                } else {
                    active_slots.push(code);
                    hit_codes.push(code as u32);
                }
            }
            *count += 1;
            if track {
                row_slots.push(code as u32);
            }
        })?;
    } else {
        let mut ids = FxHashMap::default();
        slots.for_each(|code| {
            let slot = *ids.entry(code).or_insert_with(|| {
                let id = group_counts.len();
                group_counts.push(0);
                if code == dict_len {
                    null_slot = Some(id);
                } else {
                    active_slots.push(id);
                    hit_codes.push(code as u32);
                }
                id
            });
            group_counts[slot] += 1;
            if track {
                row_slots.push(slot as u32);
            }
        })?;
    }
    active_slots.extend(null_slot);
    // With no repeated codes the original order is safe even for aliases.
    if active_slots.len() == n {
        let key = wrap_storage(dict.as_ref().clone(), key_dtype)?;
        return singleton_groups(batch, vec![key], aggs, ctx).map(Some);
    }
    let saw_null = null_slot.is_some();
    let mut key_col =
        materialize_dict_hit_keys(&values, hit_codes, saw_null, key_dtype, ctx.allocator())?;
    // Codes need not be unique by logical value. For example a null code
    // and a code pointing at a null value belong to one group. Splitting a
    // group by code can reorder its rows even if each slot is stable.
    if aggs.iter().any(|req| !req.permits_reordered_partials())
        && (dict_len > n || !unique_non_null(raw_values, ctx)?)
        && !distinct_keys(&key_col, ctx)?
    {
        // A scalar can map several dictionary entries to the same key.
        // Unify the representatives before reducing, keeping row order.
        let mut aliases = GroupScratch::default();
        let Some(width) = hashed::unify(&key_col, &mut aliases, ctx)? else {
            return Ok(None);
        };
        if width < active_slots.len() {
            let ids = &mut scratch.codes;
            ids.resize(group_counts.len(), 0);
            // Sum the counts of the original slots. The row pass only
            // translates IDs and never updates a shared counter per row.
            let counts = &mut aliases.groups.counts;
            counts.fill(0);
            for (&slot, &id) in active_slots.iter().zip(&aliases.groups.rows) {
                ids[slot] = id as usize;
                counts[id as usize] += group_counts[slot];
            }
            group_counts.clone_from(counts);
            for row in row_slots.iter_mut() {
                *row = ids[*row as usize] as u32;
            }
            active_slots.clear();
            active_slots.extend(0..width);
            key_col = key_col
                .take(output::primitive(ctx.allocator(), aliases.groups.first).into_array())?;
        }
    }
    Slots {
        alloc: ctx.allocator().clone(),
        rows: row_slots,
        counts: group_counts,
        active: active_slots,
    }
    .aggregate_with_sums(batch, vec![key_col], aggs, &mut groups.sums, ctx)
    .map(Some)
}

fn materialize_dict_hit_keys(
    values: &ArrayRef,
    hit_codes: &[u32],
    saw_null: bool,
    out_dtype: &DType,
    alloc: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let taken = if hit_codes.is_empty() {
        None
    } else {
        let idx = output::primitive(alloc, hit_codes.iter().copied()).into_array();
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

/// Only an intact dictionary can consume its page histogram. Slices and
/// concatenations retain the checked codes for ordinary grouping.
pub(crate) fn count_partial(
    batch: &ArrayRef,
    key: &BoundExpression,
    requests: &[AggRequest],
    counts: &Counts,
    filter: Option<&crate::kernel::histogram::BinFilter>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let array = eval_expr_preserving_encoding(batch, key)?;
    let Some(dict) = array.as_opt::<Dict>() else {
        return Ok(None);
    };
    let entries = dict.values().len();
    let saw_null = counts[entries] != 0 && filter.is_none_or(|f| f.null);
    // All entries survive in dictionary order. Keep the dictionary's owned
    // view and payload buffers and only drop the histogram's null slot.
    let dense = dict.values().is::<VarBinView>()
        && !saw_null
        && filter.is_none_or(|f| f.entries.all_true())
        && !counts[..entries].contains(&0);
    let mut shared = dense;
    let need_counts = !requests.is_empty();
    let (keys, counts) = if dense {
        let mut keys = dict.values().clone();
        if keys.dtype() != key.dtype() {
            keys = keys
                .cast(key.dtype().clone())?
                .execute::<VarBinViewArray>(ctx)?
                .into_array();
        }
        let counts = need_counts.then(|| {
            PrimitiveArray::new(counts.slice(0..entries), Validity::NonNullable).into_array()
        });
        (keys, counts)
    } else {
        // Omitting inline values releases no payload. Gather only the views
        // when every out-of-line string still belongs to the result.
        let mut source = if filter.is_some()
            && !saw_null
            && dict.values().is::<VarBinView>()
            && dict
                .values()
                .validity()?
                .execute_mask(entries, ctx)?
                .all_true()
        {
            Some(dict.values().clone().execute::<VarBinViewArray>(ctx)?)
        } else {
            None
        };
        let mut hits = Vec::new();
        for (i, &count) in counts[..entries].iter().enumerate() {
            if count != 0 && filter.is_none_or(|f| f.entries.value(i)) {
                hits.push(i as u32);
            } else if source.as_ref().is_some_and(|a| !a.views()[i].is_inlined()) {
                source = None;
            }
        }
        let keys = if let Some(source) = source {
            let views = output::buffer(
                ctx.allocator(),
                hits.iter().map(|&i| source.views()[i as usize]),
            );
            shared = true;
            // SAFETY: Each view is copied from a valid entry, with the same
            // payload handles in the same order. Only nullability can change.
            unsafe {
                VarBinViewArray::new_handle_unchecked(
                    BufferHandle::new_host(views.into_byte_buffer()),
                    source.data_buffers().clone(),
                    key.dtype().clone(),
                    Validity::from(key.dtype().nullability()),
                )
            }
            .into_array()
        } else {
            materialize_dict_hit_keys(dict.values(), &hits, saw_null, key.dtype(), ctx.allocator())?
        };
        let counts = need_counts.then(|| {
            output::primitive(
                ctx.allocator(),
                hits.iter()
                    .map(|&i| counts[i as usize])
                    .chain(saw_null.then_some(counts[entries])),
            )
            .into_array()
        });
        (keys, counts)
    };
    let n = keys.len();
    let mut fields = vec![keys];
    if let Some(counts) = counts {
        fields.resize(requests.len() + 1, counts);
    }
    let out = StructArray::try_new(
        group_by_field_names(1, requests.len()),
        fields,
        n,
        Validity::NonNullable,
    )?
    .into_array();
    if shared {
        Ok(Some(out))
    } else {
        adaptive::compact(out, 1, ctx).map(Some)
    }
}
