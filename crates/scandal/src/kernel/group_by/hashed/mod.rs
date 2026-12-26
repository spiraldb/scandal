// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Stable grouping by row reference. Probe lanes borrow the input columns
//! until aggregation finishes. The table never owns copies of the keys.

mod key;

use self::key::{HashedKey, hash_bytes, mix_hash};
use super::*;
use vortex_mask::Mask;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::varbinview::BinaryView;

/// Resolve storage and validity once outside the hot loops.
enum Column<'a> {
    Long(&'a [i64]),
    Int(&'a [i32]),
    Bytes(&'a [BinaryView], &'a VarBinViewArray),
    Other(&'a HashedKey),
}

impl<'a> From<&'a HashedKey> for Column<'a> {
    fn from(key: &'a HashedKey) -> Self {
        match key {
            HashedKey::Primitive { values, all_valid: true, .. } => match values.ptype() {
                PType::I64 => Self::Long(values.as_slice()),
                PType::I32 => Self::Int(values.as_slice()),
                _ => Self::Other(key),
            },
            HashedKey::Bytes { views, all_valid: true, .. } => Self::Bytes(views.views(), views),
            _ => Self::Other(key),
        }
    }
}

impl Column<'_> {
    /// A column that fits in a word can contribute its actual bits to
    /// the probe key. Otherwise equal hashes still need a row comparison.
    fn words(&self, out: &mut [u64]) -> bool {
        match self {
            Self::Long(values) => {
                for (dst, &v) in out.iter_mut().zip(*values) {
                    *dst = v as u64;
                }
                true
            }
            Self::Int(values) => {
                for (dst, &v) in out.iter_mut().zip(*values) {
                    *dst = u64::from(v as u32);
                }
                true
            }
            Self::Bytes(views, array) => {
                let mut exact = true;
                for (i, (dst, view)) in out.iter_mut().zip(*views).enumerate() {
                    let bits = view.as_u128();
                    let len = bits as u32;
                    if len <= 12 {
                        // Four length bits distinguish trailing zero bytes.
                        let word = ((bits >> 32) << 4) | u128::from(len);
                        exact &= word <= u128::from(u64::MAX);
                        *dst = word as u64 ^ ((word >> 64) as u64).wrapping_mul(0x517c_c1b7_2722_0a95);
                    } else {
                        exact = false;
                        *dst = hash_bytes(key::vbv_bytes(array, i));
                    }
                }
                exact
            }
            Self::Other(key) => {
                for (i, dst) in out.iter_mut().enumerate() {
                    *dst = key.hash_row(i);
                }
                false
            }
        }
    }

    #[inline]
    fn equal(&self, a: usize, b: usize) -> bool {
        match self {
            Self::Long(values) => values[a] == values[b],
            Self::Int(values) => values[a] == values[b],
            Self::Bytes(views, array) => {
                views[a] == views[b] || (!views[a].is_inlined()
                    && views[a].head() == views[b].head()
                    && key::vbv_bytes(array, a) == key::vbv_bytes(array, b))
            }
            Self::Other(key) => key.eq_rows(a, b),
        }
    }
}

#[derive(Clone, Copy)]
struct Entry {
    hash: u64,
    row: u32,
    slot: u32,
}

const EMPTY: Entry = Entry { hash: 0, row: u32::MAX, slot: 0 };

fn bucket(hash: u64, size: usize) -> usize {
    (hash >> (64 - size.ilog2())) as usize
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
    let mut storage = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(column) = HashedKey::try_from_array(key, opts.slots, ctx)? else {
            return Ok(None);
        };
        storage.push(column);
    }
    let columns: Vec<_> = storage.iter().map(Column::from).collect();
    let mut hashes = vec![0; n];
    let mut exact = columns[0].words(&mut hashes);
    if columns.len() > 1 {
        let mut next = vec![0; n];
        let mut width = 64 - hashes.iter().fold(0, |a, b| a | b).leading_zeros();
        for column in &columns[1..] {
            exact &= column.words(&mut next);
            let bits = 64 - next.iter().fold(0, |a, b| a | b).leading_zeros();
            exact &= width + bits <= 64;
            if exact {
                if bits > 0 {
                    for (h, &value) in hashes.iter_mut().zip(&next) {
                        *h |= value << width;
                    }
                    width += bits;
                }
            } else {
                for (h, &value) in hashes.iter_mut().zip(&next) {
                    *h = mix_hash(*h, value);
                }
            }
        }
        if exact && width < usize::BITS && (1usize << width) <= n
            && let Some(groups) = dense::Groups::dense(&hashes, &Mask::AllTrue(n))
        {
            return groups.aggregate(batch, keys, aggs, opts, ctx);
        }
    }
    // Both multiplication by an odd number and xor-shift are bijections.
    for h in &mut hashes {
        *h = h.wrapping_mul(0x517c_c1b7_2722_0a95);
        *h = (*h ^ (*h >> 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    let mut first = Vec::<u32>::new();
    let mut counts = Vec::<u64>::new();
    let mut rows = Vec::new();
    let count = !aggs.is_empty();
    let track = aggs.iter().any(|a| !a.is_row_count());
    if track {
        rows.reserve(n);
    }
    const LANES: usize = 256;
    let mut table = vec![EMPTY; 2048];
    let mut candidates = [EMPTY; LANES];
    for (block, chunk) in hashes.chunks(LANES).enumerate() {
        // Keep a vacant bucket even if every lane inserts a new key.
        if first.len() + chunk.len() > table.len() / 2 {
            // An all-distinct prefix can still be a small repeating
            // domain. Bound each growth by the groups already observed.
            let capacity = (table.len() * 4).min(n.next_power_of_two() * 2);
            table = vec![EMPTY; capacity];
            for (slot, &row) in first.iter().enumerate() {
                let mut b = bucket(hashes[row as usize], table.len());
                while table[b].row != u32::MAX {
                    b = (b + 1) & (table.len() - 1);
                }
                table[b] = Entry { hash: hashes[row as usize], row, slot: slot as u32 };
            }
        }
        for (dst, &hash) in candidates.iter_mut().zip(chunk) {
            *dst = table[bucket(hash, table.len())];
        }
        for (lane, (&hash, &entry)) in chunk.iter().zip(&candidates).enumerate() {
            let row = block * LANES + lane;
            let matches = |e: Entry| {
                e.hash == hash && (exact || columns.iter().all(|c| c.equal(e.row as usize, row)))
            };
            let slot = if entry.row != u32::MAX && matches(entry) {
                entry.slot
            } else {
                // Earlier lanes may have filled the bucket. Commit misses
                // in input order, including collisions within this block.
                let mut b = bucket(hash, table.len());
                loop {
                    let e = table[b];
                    if e.row == u32::MAX {
                        let slot = first.len() as u32;
                        first.push(row as u32);
                        table[b] = Entry { hash, row: row as u32, slot };
                        if count {
                            counts.push(0);
                        }
                        break slot;
                    }
                    if matches(e) {
                        break e.slot;
                    }
                    b = (b + 1) & (table.len() - 1);
                }
            };
            if count {
                counts[slot as usize] += 1;
            }
            if track {
                rows.push(slot);
            }
        }
    }

    let len = first.len();
    let take = PrimitiveArray::from_iter(first).into_array();
    let mut cols = Vec::with_capacity(keys.len() + aggs.len());
    for key in keys {
        cols.push(key.take(take.clone())?);
    }
    if !track {
        for _ in aggs {
            cols.push(PrimitiveArray::from_iter(counts.iter().copied()).into_array());
        }
        return Ok(Some(StructArray::try_new(
            group_by_field_names(keys.len(), aggs.len()), cols, len, Validity::NonNullable,
        )?.into_array()));
    }
    Slots {
        rows: &rows,
        counts: &counts,
        active: &(0..len).collect::<Vec<_>>(),
        reorderable_floats: opts.reorderable_floats,
    }
    .aggregate(batch, cols, aggs, ctx)
    .map(Some)
}
