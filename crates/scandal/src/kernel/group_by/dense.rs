// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Direct addressing when an integer range fits in a row-sized index.
//! Sparse keys and tuples share the columnar hash table.

use super::*;
use vortex_mask::Mask;

pub(super) struct Groups {
    first: Vec<u32>,
    rows: Vec<u32>,
    counts: Vec<u64>,
}

impl Groups {
    pub(super) fn dense<T: Copy + Into<i128> + Ord>(values: &[T], valid: &Mask) -> Option<Self> {
        // Widen before subtracting so even the signed extremes are safe.
        let all = valid.all_true();
        let (low, high): (i128, i128) = if all {
            ((*values.iter().min()?).into(), (*values.iter().max()?).into())
        } else {
            let mut present = values.iter().enumerate()
                .filter(|(i, _)| valid.value(*i))
                .map(|(_, &value)| value.into());
            let start = present.next().unwrap_or(0);
            present.fold((start, start), |(lo, hi), v| (lo.min(v), hi.max(v)))
        };
        let size = usize::try_from(high - low + 1).ok()?;
        if size > values.len().max(256) {
            return None;
        }
        let mut slots = vec![u32::MAX; size.checked_add(1)?];
        let mut first = Vec::new();
        let mut rows = Vec::with_capacity(values.len());
        let mut counts = Vec::new();
        for (i, &value) in values.iter().enumerate() {
            let code = if all || valid.value(i) {
                (value.into() - low) as usize
            } else {
                size
            };
            let slot = &mut slots[code];
            if *slot == u32::MAX {
                *slot = first.len() as u32;
                first.push(i as u32);
                counts.push(0);
            }
            counts[*slot as usize] += 1;
            rows.push(*slot);
        }
        Some(Self { first, rows, counts })
    }

    pub(super) fn aggregate(
        self,
        batch: &ArrayRef,
        keys: &[ArrayRef],
        aggs: &[AggRequest],
        opts: GroupByExecOpts<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let take = PrimitiveArray::from_iter(self.first).into_array();
        let cols = keys.iter().map(|key| key.take(take.clone())).collect::<VortexResult<_>>()?;
        Slots {
            rows: &self.rows,
            counts: &self.counts,
            active: &(0..self.counts.len()).collect::<Vec<_>>(),
            reorderable_floats: opts.reorderable_floats,
        }
        .aggregate(batch, cols, aggs, ctx)
        .map(Some)
    }
}

pub(super) fn try_integer_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let [key] = keys else { return Ok(None) };
    if batch.len() > u32::MAX as usize || !key.dtype().is_int() {
        return Ok(None);
    }
    let prim = integer_storage(key, ctx)?;
    let valid = prim.validity()?.execute_mask(batch.len(), ctx)?;
    let groups = match_each_integer_ptype!(prim.ptype(), |T| {
        Groups::dense(prim.as_slice::<T>(), &valid)
    });
    let Some(groups) = groups else { return Ok(None) };
    groups.aggregate(batch, keys, aggs, opts, ctx)
}
