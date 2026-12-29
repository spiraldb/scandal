// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Direct addressing with active IDs in order of first occurrence.

use super::groups::Integers;
use super::*;
use vortex_array::stats::{Stat, StatsProvider};
use vortex_mask::Mask;

#[derive(Default)]
pub(super) struct Groups {
    pub(super) first: Vec<u32>,
    pub(super) rows: Vec<u32>,
    pub(super) counts: Vec<u64>,
    pub(super) sums: Vec<i64>,
    pub(super) ids: Vec<u32>,
    pub(super) active: Vec<usize>,
    pub(super) integers: Option<Integers>,
}

impl Groups {
    /// Compact direct addresses into encounter order so every selection
    /// can use the same group numbers, even when it misses some keys.
    pub(super) fn compact(&mut self, key: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
        if !key.dtype().is_int() || key.len() > u32::MAX as usize {
            return Ok(false);
        }
        let prim = integer_storage(key, ctx)?;
        let valid = prim.validity()?.execute_mask(key.len(), ctx)?;
        match_each_integer_ptype!(prim.ptype(), |T| {
            let values = prim.as_slice::<T>();
            let Some((lo, size)) = domain(key, values, &valid) else {
                return Ok(false);
            };
            self.reset();
            self.ids.clear();
            self.ids.resize(size + 1, u32::MAX);
            self.rows.reserve(values.len());
            for (row, &v) in values.iter().enumerate() {
                let code = if valid.all_true() || valid.value(row) {
                    (v as usize).wrapping_sub(lo as usize)
                } else {
                    size
                };
                let id = &mut self.ids[code];
                if *id == u32::MAX {
                    *id = self.first.len() as u32;
                    self.first.push(row as u32);
                    self.counts.push(0);
                }
                self.rows.push(*id);
                self.counts[*id as usize] += 1;
            }
        });
        Ok(true)
    }

    pub(super) fn reset(&mut self) {
        self.first.clear();
        self.rows.clear();
        self.active.clear();
        self.counts.clear();
        self.integers = None;
    }

    pub(super) fn indexed(
        &mut self,
        size: usize,
        codes: impl ExactSizeIterator<Item = usize>,
        input: (&ArrayRef, &[AggRequest]),
        equal: impl Fn(usize, usize) -> bool,
    ) -> Option<()> {
        self.reset();
        self.integers = Integers::new(input.0, input.1, size, &mut self.sums);
        let track = self.integers.is_none() && input.1.iter().any(|a| !a.is_row_count());
        if track {
            self.rows.reserve(codes.len());
        }
        self.ids.clear();
        self.ids.resize(size, 0);
        self.counts.resize(size, 0);
        for (row, code) in codes.enumerate() {
            let count = self.counts.get_mut(code)?;
            if *count == 0 {
                self.ids[code] = row as u32;
                self.active.push(code);
            } else if !equal(self.ids[code] as usize, row) {
                return None;
            }
            *count += 1;
            if let Some(ints) = &mut self.integers {
                // On checked overflow retry through the general hash reducer.
                ints.update(&mut self.sums, row, code)?;
            } else if track {
                self.rows.push(code as u32);
            }
        }
        self.first
            .extend(self.active.iter().map(|&code| self.ids[code]));
        Some(())
    }

    pub(super) fn aggregate(
        &mut self,
        batch: &ArrayRef,
        keys: &[ArrayRef],
        aggs: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let len = self.first.len();
        if len == batch.len() {
            return singleton_groups(batch, keys.to_vec(), aggs, ctx).map(Some);
        }
        if self.active.is_empty() {
            self.active.extend(0..len);
        }
        let take = PrimitiveArray::from_iter(self.first.iter().copied()).into_array();
        let cols = keys
            .iter()
            .map(|key| key.take(take.clone()))
            .collect::<VortexResult<_>>()?;
        let slots = Slots {
            rows: &self.rows,
            counts: &self.counts,
            active: &self.active,
        };
        match self.integers.take() {
            Some(ints) => ints.finish(&slots, aggs, cols, &self.sums),
            None => slots.aggregate_with_sums(batch, cols, aggs, &mut self.sums, ctx),
        }
        .map(Some)
    }
}

fn range(lo: i128, hi: i128, rows: usize) -> Option<(i128, usize)> {
    let size = usize::try_from(hi - lo + 1).ok()?;
    // Bound the representative map by the row count or initial hash table.
    let slots = hashed::MIN_TABLE_BYTES / size_of::<u32>();
    (size > 0 && size <= rows.max(slots)).then_some((lo, size))
}

/// Direct slots cost less than finding runs when the domain is already known.
pub(super) fn resident_domain(key: &ArrayRef) -> Option<(i128, usize)> {
    let stats = key.statistics();
    let bound = |stat| {
        let value = stats.get(stat).into_inner()?;
        let prim = value.as_primitive_opt()?;
        prim.as_opt::<i64>()
            .flatten()
            .map(i128::from)
            .or_else(|| prim.as_opt::<u64>().flatten().map(i128::from))
    };
    match key.dtype() {
        DType::Primitive(PType::I8, _) => Some((-128, 256)),
        DType::Primitive(PType::U8, _) => Some((0, 256)),
        _ => range(bound(Stat::Min)?, bound(Stat::Max)?, key.len()),
    }
}

/// Loose or absent bounds cost a batch reduction.
pub(super) fn domain<T: Copy + Into<i128> + Ord>(
    key: &ArrayRef,
    values: &[T],
    valid: &Mask,
) -> Option<(i128, usize)> {
    if let Some(domain) = resident_domain(key) {
        return Some(domain);
    }
    if valid.all_true() {
        let &start = values.first()?;
        let (lo, hi) = values
            .iter()
            .fold((start, start), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        return range(lo.into(), hi.into(), values.len());
    }
    let mut present = values
        .iter()
        .enumerate()
        .filter(|(i, _)| valid.value(*i))
        .map(|(_, &v)| v.into());
    let start = present.next().unwrap_or(0);
    let (lo, hi) = present.fold((start, start), |(lo, hi), v| (lo.min(v), hi.max(v)));
    range(lo, hi, values.len())
}

pub(super) fn try_integer_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let [key] = keys else { return Ok(None) };
    if batch.len() > u32::MAX as usize {
        return Ok(None);
    }
    // A host may already have truncated a timestamp. Test alignment
    // before treating its minute numbers as lossless integer keys.
    if let Some(unit) = crate::kernel::minute::ticks(key.dtype()) {
        let prim = integer_storage(key, ctx)?;
        if !prim.all_valid(ctx)? {
            return Ok(None);
        }
        let ticks = prim.as_slice::<i64>();
        let aligned = match unit {
            60 => aligned_minutes::<60>(ticks),
            60_000 => aligned_minutes::<60_000>(ticks),
            60_000_000 => aligned_minutes::<60_000_000>(ticks),
            60_000_000_000 => aligned_minutes::<60_000_000_000>(ticks),
            _ => unreachable!(),
        };
        let Some(ordinals) = aligned else {
            return Ok(None);
        };
        let Some((lo, size)) = domain(key, &ordinals, &Mask::new_true(ticks.len())) else {
            return Ok(None);
        };
        let codes = ordinals
            .iter()
            .map(|&v| (v as usize).wrapping_sub(lo as usize));
        let groups = &mut scratch.groups;
        if groups
            .indexed(size, codes, (batch, aggs), |_, _| true)
            .is_none()
        {
            return Ok(None);
        }
        return groups.aggregate(batch, keys, aggs, ctx);
    }
    if !key.dtype().is_int() {
        return Ok(None);
    }
    let prim = integer_storage(key, ctx)?;
    let valid = prim.validity()?.execute_mask(batch.len(), ctx)?;
    let groups = &mut scratch.groups;
    let indexed = match_each_integer_ptype!(prim.ptype(), |T| {
        let values = prim.as_slice::<T>();
        domain(key, values, &valid).and_then(|(lo, size)| {
            if valid.all_true() {
                let codes = values
                    .iter()
                    .map(|&v| (v as usize).wrapping_sub(lo as usize));
                groups.indexed(size, codes, (batch, aggs), |_, _| true)
            } else {
                let codes = values.iter().enumerate().map(|(i, &v)| {
                    if valid.value(i) {
                        (i128::from(v) - lo) as usize
                    } else {
                        size
                    }
                });
                groups.indexed(size + 1, codes, (batch, aggs), |_, _| true)
            }
        })
    });
    let Some(()) = indexed else { return Ok(None) };
    groups.aggregate(batch, keys, aggs, ctx)
}

fn aligned_minutes<const UNIT: i64>(ticks: &[i64]) -> Option<Vec<i64>> {
    if ticks.first()? % UNIT != 0 {
        return None;
    }
    ticks
        .iter()
        .map(|&v| (v % UNIT == 0).then_some(v / UNIT))
        .collect()
}
