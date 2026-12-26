// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! One stable index. Represent groups by their first row, never by copied keys.

mod key;

use self::key::{HashedKey, hash_bytes, mix_hash};
use super::dense::{Groups, domain};
use super::*;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_mask::Mask;

#[derive(Clone, Copy)]
struct Entry {
    hash: u64,
    count: u32,
    slot: u32,
}

const EMPTY: Entry = Entry { hash: 0, count: 0, slot: 0 };

fn empty_table(size: usize) -> Vec<Entry> {
    let mut table = Vec::with_capacity(size);
    table.resize_with(size, || EMPTY);
    table
}

fn scramble(word: u64) -> u64 {
    let x = word.wrapping_mul(0x517c_c1b7_2722_0a95);
    (x ^ (x >> 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

impl Groups {
    /// Compute each hash once. Growth moves the stored hashes, and the
    /// probe loop needs neither a row-sized hash vector nor copied payloads.
    fn hashed(
        n: usize,
        track: bool,
        fingerprint: impl Fn(usize) -> (u64, bool),
        equal: impl Fn(usize, usize) -> bool,
    ) -> Self {
        let mut groups = Self::default();
        if track {
            groups.rows.reserve(n);
        }
        let mut table = empty_table(4096);
        let mut shift = 64 - table.len().ilog2();
        for row in 0..n {
            if groups.first.len() * 2 >= table.len() {
                // Grow faster while every key is new, still bounded by
                // observed cardinality on a repeating distinct prefix.
                let growth = if groups.first.len() != row {
                    2
                } else if n <= 32 * row {
                    32
                } else {
                    8
                };
                let size = (table.len() * growth).min(n.next_power_of_two() * 2);
                shift = 64 - size.ilog2();
                let mut larger = empty_table(size);
                for entry in table {
                    if entry.count == 0 {
                        continue;
                    }
                    let mut b = (entry.hash >> shift) as usize;
                    while larger[b].count != 0 {
                        b = (b + 1) & (size - 1);
                    }
                    larger[b] = entry;
                }
                table = larger;
            }
            let (hash, exact) = fingerprint(row);
            let mut b = (hash >> shift) as usize;
            let slot = loop {
                let entry = &mut table[b];
                if entry.count == 0 {
                    let slot = groups.first.len() as u32;
                    groups.first.push(row as u32);
                    *entry = Entry { hash, count: 1, slot };
                    break slot;
                }
                if entry.hash == hash && (exact || equal(groups.first[entry.slot as usize] as usize, row)) {
                    entry.count += 1;
                    break entry.slot;
                }
                b = (b + 1) & (table.len() - 1);
            };
            if track {
                groups.rows.push(slot);
            }
        }
        if groups.first.len() != n {
            groups.counts.resize(groups.first.len(), 0);
            for entry in table {
                if entry.count != 0 {
                    groups.counts[entry.slot as usize] = u64::from(entry.count);
                }
            }
        }
        groups
    }

    // Build one index column for arbitrary widths, reserving a digit for
    // null only where needed. The common i64 pair below needs no scratch.
    fn packed(keys: &[ArrayRef], columns: &[HashedKey], n: usize, input: (&ArrayRef, &[AggRequest])) -> Option<Self> {
        let mut size = 1usize;
        let mut codes = vec![0usize; n];
        for (key, column) in keys.iter().zip(columns) {
            let HashedKey::Primitive { values, valid, all_valid } = column else { return None };
            match_each_integer_ptype!(values.ptype(), |T| {
                let slice = values.as_slice::<T>();
                let (lo, width) = domain(key, slice, valid)?;
                let radix = width + usize::from(!*all_valid);
                size = size.checked_mul(radix)?;
                if size > n.max(256) {
                    return None;
                }
                for (i, (code, &v)) in codes.iter_mut().zip(slice).enumerate() {
                    let digit = if *all_valid || valid.value(i) {
                        (v as usize).wrapping_sub(lo as usize)
                    } else {
                        width
                    };
                    *code = *code * radix + digit;
                }
            });
        }
        Self::indexed(size, codes.into_iter(), input, |_, _| true)
    }

    /// Use mixed radix for a small product. A narrow leading column can
    /// also determine the whole tuple. Check every hit and abandon direct
    /// addressing on the first conflict, discarding any partial updates.
    fn tuple(keys: &[ArrayRef], columns: &[HashedKey], n: usize, input: (&ArrayRef, &[AggRequest])) -> Option<Self> {
        let [head, tail @ ..] = columns else { return None };
        if tail.is_empty() {
            return None;
        }
        if columns.iter().all(|c| matches!(c, HashedKey::Primitive { .. }))
            && (columns.len() > 2 || columns.iter().any(|c| !matches!(c,
                HashedKey::Primitive { values, all_valid: true, .. } if values.ptype() == PType::I64)))
        {
            return Self::packed(keys, columns, n, input);
        }
        let (left, lo, size) = head.range(&keys[0], n)?;
        let codes = left.iter().map(|&v| v.wrapping_sub(lo) as usize);
        if let [second] = tail {
            if let Some((right, base, width)) = second.range(&keys[1], n)
                && let Some(product) = size.checked_mul(width)
                && product <= n.max(256)
            {
                let joint = codes.zip(right).map(|(a, &b)| a * width + b.wrapping_sub(base) as usize);
                return Self::indexed(product, joint, input, |_, _| true);
            }
            if let HashedKey::Bytes { views, all_valid: true, .. } = second {
                let v = views.views();
                return Self::indexed(size, codes, input, |a, b| same_bytes(v, views, a, b));
            }
            if let HashedKey::Primitive { values, all_valid: true, .. } = second
                && values.ptype() == PType::I64
            {
                let right = values.as_slice::<i64>();
                return Self::indexed(size, codes, input, |a, b| right[a] == right[b]);
            }
        }
        Self::indexed(size, codes, input, |a, b| tail.iter().all(|c| c.eq_rows(a, b)))
    }
}

impl HashedKey {
    fn range(&self, key: &ArrayRef, n: usize) -> Option<(&[i64], i64, usize)> {
        let Self::Primitive { values, all_valid: true, .. } = self else { return None };
        if values.ptype() != PType::I64 {
            return None;
        }
        let values = values.as_slice::<i64>();
        let (lo, size) = domain(key, values, &Mask::AllTrue(n))?;
        Some((values, lo as i64, size))
    }
}

fn same_bytes(views: &[BinaryView], array: &VarBinViewArray, a: usize, b: usize) -> bool {
    views[a] == views[b] || (!views[a].is_inlined()
        && views[a].head() == views[b].head()
        && key::vbv_bytes(array, a) == key::vbv_bytes(array, b))
}

pub(super) fn try_hash_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    if n > u32::MAX as usize {
        return Ok(None);
    }
    let mut columns = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(column) = HashedKey::try_from_array(key, opts.slots, ctx)? else {
            return Ok(None);
        };
        columns.push(column);
    }
    let track = aggs.iter().any(|a| !a.is_row_count());
    let groups = if let Some(groups) = Groups::tuple(keys, &columns, n, (batch, aggs)) {
        groups
    } else if let [HashedKey::Bytes { views, all_valid: true, .. }] = columns.as_slice() {
        let v = views.views();
        // Seven bytes plus length are lossless. Reserve a disjoint tag
        // for longer strings before applying the bijective mixer. No
        // separate length scan or representative load for short keys.
        Groups::hashed(n, track, |i| {
            let bits = v[i].as_u128();
            let len = bits as u32;
            if len <= 7 {
                (scramble(((bits >> 32) as u64) << 8 | u64::from(len)), true)
            } else {
                (scramble(hash_bytes(key::vbv_bytes(views, i)) | 128), false)
            }
        }, |a, b| same_bytes(v, views, a, b))
    } else {
        Groups::hashed(n, track, |i| {
            (scramble(columns.iter().fold(0, |h, c| mix_hash(h, c.hash_row(i)))), false)
        }, |a, b| columns.iter().all(|c| c.eq_rows(a, b)))
    };
    groups.aggregate(batch, keys, aggs, opts, ctx)
}
