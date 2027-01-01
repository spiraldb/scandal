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
pub(super) struct Entry {
    hash: u64,
    count: u32,
    slot: u32,
}

const MIN_BUCKETS: usize = 4096;
pub(super) const MIN_TABLE_BYTES: usize = MIN_BUCKETS * size_of::<Entry>();

const EMPTY: Entry = Entry {
    hash: 0,
    count: 0,
    slot: 0,
};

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
        &mut self,
        table: &mut Vec<Entry>,
        n: usize,
        track: bool,
        rows: impl Iterator<Item = (usize, u32)>,
        fingerprint: impl Fn(usize, usize) -> (u64, bool),
        equal: impl Fn(usize, usize) -> bool,
    ) {
        self.reset();
        if track {
            self.rows.reserve(n);
        }
        let size = table.len().min(n.next_power_of_two() * 2).max(MIN_BUCKETS);
        table.clear();
        table.resize_with(size, || EMPTY);
        let mut shift = 64 - table.len().ilog2();
        for (index, (row, weight)) in rows.enumerate() {
            if self.first.len() * 2 >= table.len() {
                // Grow faster while every key is new, still bounded by
                // observed cardinality on a repeating distinct prefix.
                let growth = if self.first.len() != row {
                    2
                } else if n <= 32 * row {
                    32
                } else {
                    8
                };
                let size = (table.len() * growth).min(n.next_power_of_two() * 2);
                shift = 64 - size.ilog2();
                let mut larger = empty_table(size);
                for &entry in table.iter() {
                    if entry.count == 0 {
                        continue;
                    }
                    let mut b = (entry.hash >> shift) as usize;
                    while larger[b].count != 0 {
                        b = (b + 1) & (size - 1);
                    }
                    larger[b] = entry;
                }
                *table = larger;
            }
            let (hash, exact) = fingerprint(index, row);
            let mut b = (hash >> shift) as usize;
            let slot = loop {
                let entry = &mut table[b];
                if entry.count == 0 {
                    let slot = self.first.len() as u32;
                    self.first.push(row as u32);
                    *entry = Entry {
                        hash,
                        count: weight,
                        slot,
                    };
                    break slot;
                }
                if entry.hash == hash
                    && (exact || equal(self.first[entry.slot as usize] as usize, row))
                {
                    entry.count += weight;
                    break entry.slot;
                }
                b = (b + 1) & (table.len() - 1);
            };
            if track {
                if weight == 1 {
                    self.rows.push(slot);
                } else {
                    self.rows.resize(row + weight as usize, slot);
                }
            }
        }
        if self.first.len() != n {
            self.counts.resize(self.first.len(), 0);
            for &entry in table.iter() {
                if entry.count != 0 {
                    self.counts[entry.slot as usize] = u64::from(entry.count);
                }
            }
        }
    }

    // Build one index column for arbitrary widths, reserving a digit for
    // null only where needed. The common i64 pair below needs no scratch.
    fn packed(
        &mut self,
        codes: &mut Vec<usize>,
        keys: &[ArrayRef],
        columns: &[HashedKey],
        n: usize,
        input: (&ArrayRef, &[AggRequest]),
    ) -> Option<()> {
        let mut size = 1usize;
        codes.clear();
        codes.resize(n, 0);
        for (key, column) in keys.iter().zip(columns) {
            let HashedKey::Primitive {
                values,
                valid,
                all_valid,
            } = column
            else {
                return None;
            };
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
        self.indexed(size, codes.iter().copied(), input, |_, _| true)
    }

    /// Use mixed radix for a small product. A narrow leading column can
    /// also determine the whole tuple. Check every hit and abandon direct
    /// addressing on the first conflict, discarding any partial updates.
    fn tuple(
        &mut self,
        codes: &mut Vec<usize>,
        keys: &[ArrayRef],
        columns: &[HashedKey],
        n: usize,
        input: (&ArrayRef, &[AggRequest]),
    ) -> Option<()> {
        let [head, tail @ ..] = columns else {
            return None;
        };
        if tail.is_empty() {
            return None;
        }
        if columns.iter().all(|c| matches!(c, HashedKey::Primitive { .. }))
            && (columns.len() > 2 || columns.iter().any(|c| !matches!(c,
                HashedKey::Primitive { values, all_valid: true, .. } if values.ptype() == PType::I64)))
        {
            return self.packed(codes, keys, columns, n, input);
        }
        let (left, lo, size) = head.range(&keys[0], n)?;
        let codes = left.iter().map(|&v| v.wrapping_sub(lo) as usize);
        if let [second] = tail {
            if let Some((right, base, width)) = second.range(&keys[1], n)
                && let Some(product) = size.checked_mul(width)
                && product <= n.max(256)
            {
                let joint = codes
                    .zip(right)
                    .map(|(a, &b)| a * width + b.wrapping_sub(base) as usize);
                return self.indexed(product, joint, input, |_, _| true);
            }
            if let HashedKey::Bytes {
                views,
                all_valid: true,
                ..
            } = second
            {
                let v = views.views();
                return self.indexed(size, codes, input, |a, b| same_bytes(v, views, a, b));
            }
            if let HashedKey::Primitive {
                values,
                all_valid: true,
                ..
            } = second
                && values.ptype() == PType::I64
            {
                let right = values.as_slice::<i64>();
                return self.indexed(size, codes, input, |a, b| right[a] == right[b]);
            }
        }
        self.indexed(size, codes, input, |a, b| {
            tail.iter().all(|c| c.eq_rows(a, b))
        })
    }
}

impl HashedKey {
    fn range(&self, key: &ArrayRef, n: usize) -> Option<(&[i64], i64, usize)> {
        let Self::Primitive {
            values,
            all_valid: true,
            ..
        } = self
        else {
            return None;
        };
        if values.ptype() != PType::I64 {
            return None;
        }
        let values = values.as_slice::<i64>();
        let (lo, size) = domain(key, values, &Mask::AllTrue(n))?;
        Some((values, lo as i64, size))
    }
}

fn same_bytes(views: &[BinaryView], array: &VarBinViewArray, a: usize, b: usize) -> bool {
    views[a] == views[b]
        || (!views[a].is_inlined()
            && views[a].head() == views[b].head()
            && key::vbv_bytes(array, a) == key::vbv_bytes(array, b))
}

/// Sample complete keys without expanding dictionaries. Fingerprints
/// choose a strategy only. The index verifies equality on every hit.
pub(super) struct Tuple(Vec<HashedKey>);

impl Tuple {
    pub(super) fn new(keys: &[ArrayRef], ctx: &mut ExecutionCtx) -> VortexResult<Option<Self>> {
        let columns = keys.iter().map(|key| {
            let dict = key.as_opt::<Dict>();
            HashedKey::try_from_array(dict.as_ref().map_or(key, |d| d.codes()), ctx)
        });
        Ok(columns.collect::<VortexResult<Option<_>>>()?.map(Self))
    }

    fn hash(&self, row: usize) -> u64 {
        self.0.iter().fold(0, |h, c| mix_hash(h, c.hash_row(row)))
    }

    pub(super) fn shape(&self, n: usize, aggs: &[AggRequest]) -> VortexResult<stream::Shape> {
        let can_index_runs = n <= u32::MAX as usize
            // Different codes for one value can interleave across runs.
            && aggs.iter().all(AggRequest::permits_reordered_partials)
            && self.0.iter().all(|c| {
                matches!(
                    c,
                    HashedKey::Primitive {
                        all_valid: true,
                        ..
                    }
                )
            });
        stream::shape(n, self.0.len(), aggs.len(), can_index_runs, |row| {
            self.hash(row)
        })
    }

    /// Codes of different chunks are not comparable. Gather the values of
    /// the sampled rows only.
    pub(super) fn chunked_shape(
        keys: &[ArrayRef],
        aggs: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<stream::Shape>> {
        let n = keys[0].len();
        stream::try_shape(n, keys.len(), aggs.len(), false, |len| {
            let mut rows = stream::points(n, len)
                .flat_map(|row| [row.saturating_sub(1) as u64, row as u64])
                .collect::<Vec<_>>();
            rows.sort_unstable();
            rows.dedup();
            let take = output::primitive(ctx.allocator(), rows.iter().copied()).into_array();
            let values = keys
                .iter()
                .map(|key| {
                    let values = key.take(take.clone())?.execute::<Canonical>(ctx)?;
                    Ok(values.into_array())
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let tuple = Self::new(&values, ctx)?;
            Ok(tuple.map(|tuple| {
                stream::Estimate::new(n, len, |row| {
                    tuple.hash(rows.partition_point(|&r| r < row as u64))
                })
            }))
        })
    }

    /// Probe once per run. Only measures need a slot for every input row.
    pub(super) fn index_runs(
        &self,
        n: usize,
        track: bool,
        scratch: &mut GroupScratch,
        ctx: &ExecutionCtx,
    ) {
        let ends = self
            .0
            .iter()
            .map(|column| {
                let HashedKey::Primitive { values, .. } = column else {
                    unreachable!()
                };
                match_each_integer_ptype!(values.ptype(), |T| {
                    adaptive::run_ends(values.as_slice::<T>(), n, ctx)
                })
            })
            .reduce(|a, b| a | b)
            .expect("at least one key");
        // When the tuple fits in a word, pack the run keys column by
        // column. The mixer is bijective, so a hit needs no second lookup.
        let words = &mut scratch.codes;
        words.clear();
        let mut shift = 0;
        for column in &self.0 {
            let HashedKey::Primitive { values, .. } = column else {
                unreachable!()
            };
            let width = values.ptype().bit_width();
            if shift + width > usize::BITS as usize {
                words.clear();
                break;
            }
            words.resize(ends.true_count(), 0);
            let mask = usize::MAX >> (usize::BITS as usize - width);
            match_each_integer_ptype!(values.ptype(), |T| {
                let column = values.as_slice::<T>();
                for (word, end) in words.iter_mut().zip(ends.set_indices()) {
                    *word |= (column[end] as usize & mask) << shift;
                }
            });
            shift += width;
        }
        let mut start = 0;
        let runs = ends.set_indices().map(|end| {
            let head = start;
            start = end + 1;
            (head, (start - head) as u32)
        });
        scratch.groups.hashed(
            &mut scratch.table,
            n,
            track,
            runs,
            |index, i| match words.get(index) {
                Some(&word) => (scramble(word as u64), true),
                None => (scramble(self.hash(i)), false),
            },
            |a, b| self.0.iter().all(|c| c.eq_rows(a, b)),
        );
    }
}

pub(super) fn try_hash_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    if n > u32::MAX as usize {
        return Ok(None);
    }
    let mut columns = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(column) = HashedKey::try_from_array(key, ctx)? else {
            return Ok(None);
        };
        columns.push(column);
    }
    let track = aggs.iter().any(|a| !a.is_row_count());
    let groups = &mut scratch.groups;
    if groups
        .tuple(&mut scratch.codes, keys, &columns, n, (batch, aggs))
        .is_some()
    {
        return groups.aggregate(batch, keys, aggs, ctx);
    }
    if let [
        HashedKey::Bytes {
            views,
            all_valid: true,
            ..
        },
    ] = columns.as_slice()
    {
        let v = views.views();
        let resolved = views.resolved_views();
        // Seven bytes plus length are lossless. Reserve a disjoint tag
        // for longer strings before applying the bijective mixer. No
        // separate length scan or representative load for short keys.
        groups.hashed(
            &mut scratch.table,
            n,
            track,
            (0..n).map(|i| (i, 1)),
            |_, i| {
                let bits = v[i].as_u128();
                let len = bits as u32;
                if len <= 7 {
                    (scramble(((bits >> 32) as u64) << 8 | u64::from(len)), true)
                } else {
                    (scramble(hash_bytes(resolved.bytes(i)) | 128), false)
                }
            },
            |a, b| {
                v[a] == v[b]
                    || (v[a].head() == v[b].head() && resolved.bytes(a) == resolved.bytes(b))
            },
        )
    } else {
        groups.hashed(
            &mut scratch.table,
            n,
            track,
            (0..n).map(|i| (i, 1)),
            |_, i| {
                (
                    scramble(columns.iter().fold(0, |h, c| mix_hash(h, c.hash_row(i)))),
                    false,
                )
            },
            |a, b| columns.iter().all(|c| c.eq_rows(a, b)),
        )
    };
    groups.aggregate(batch, keys, aggs, ctx)
}

/// Assign a common digit to equal representatives from different dictionaries.
pub(super) fn unify(
    reps: &ArrayRef,
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<usize>> {
    let Some(column) = HashedKey::try_from_array(reps, ctx)? else {
        return Ok(None);
    };
    scratch.groups.hashed(
        &mut scratch.table,
        reps.len(),
        true,
        (0..reps.len()).map(|i| (i, 1)),
        |_, i| (scramble(column.hash_row(i)), false),
        |a, b| column.eq_rows(a, b),
    );
    Ok(Some(scratch.groups.first.len()))
}
