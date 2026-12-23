//! Normalize and sort the request ordinals once per wave, prebuild the shared hash index,
//! and intersect each participating zone with its primary interval, emitting candidates in
//! sorted `ordered` order so per-chunk sorted probing requires zero re-sorting.

use vortex_buffer::{BitBuffer, BitBufferMut};

use super::*;

/// Per-chunk surviving candidate ordinals emitted in `WaveIndex::ordered` (ascending primary key)
/// order alongside any unordered (null/NaN/cross-domain) candidates.
#[derive(Debug)]
pub(in crate::probe::random::driver) struct ChunkCandidates {
    /// Candidate request ordinals with totally-ordered primary keys, already sorted ascending.
    pub(super) ordered_ids: Vec<u32>,
    /// Candidate request ordinals with NULL, NaN, or cross-domain primary keys.
    pub(super) unordered_ids: Vec<u32>,
    /// True when every request in the wave is a candidate for this chunk.
    all_wave_keys: bool,
    /// Exact membership bitmap when `!all_wave_keys` (checked only on hash hits).
    member_bits: Option<BitBuffer>,
}

impl ChunkCandidates {
    #[inline]
    pub(in crate::probe::random::driver) fn is_empty(&self) -> bool {
        self.ordered_ids.is_empty() && self.unordered_ids.is_empty()
    }

    #[inline]
    pub(super) fn contains(&self, id: u32) -> bool {
        self.all_wave_keys
            || self
                .member_bits
                .as_ref()
                .is_some_and(|bits| bits.value(id as usize))
    }
}

/// Wave-wide normalized keys, ascending primary-key index, and prebuilt hash index shared
/// across every chunk task in the wave.
///
/// SQL nulls and NaNs have no ordered interval. They remain in `unordered` until exact equality
/// applies the caller's null and NaN policy.
#[derive(Debug)]
pub(in crate::probe::random::driver) struct WaveIndex {
    wave_len: usize,
    tuples: Vec<SmallVec<[Option<DynamicValue>; 2]>>,
    ordered: Vec<(DynamicValue, u32)>,
    unordered: Vec<u32>,
    hash_index: WaveKeyMap,
}

impl WaveIndex {
    pub(in crate::probe::random::driver) fn new(
        keys: &[CompositeKey],
        primary_sort: Option<SortOrder>,
    ) -> Self {
        let wave_len = keys.len();
        let mut tuples: Vec<SmallVec<[Option<DynamicValue>; 2]>> = Vec::with_capacity(wave_len);
        let mut ordered: Vec<(DynamicValue, u32)> = Vec::with_capacity(wave_len);
        let mut unordered = Vec::new();

        for (id, key) in (0..=u32::MAX).zip(keys) {
            let normalized: SmallVec<[Option<DynamicValue>; 2]> =
                key.fields().iter().map(DynamicValue::from_scalar).collect();
            match normalized.first().and_then(Option::as_ref) {
                Some(value)
                    if value.partial_cmp_value(value).is_some()
                        && ordered
                            .first()
                            .is_none_or(|(first, _)| first.partial_cmp_value(value).is_some()) =>
                {
                    ordered.push((value.clone(), id));
                }
                _ => unordered.push(id),
            }
            tuples.push(normalized);
        }
        // A null-only schema can accept requests from unrelated domains.
        // Leave such keys in the unordered group rather than sorting across types.
        ordered
            .sort_unstable_by(|(a, _), (b, _)| a.partial_cmp_value(b).unwrap_or(Ordering::Equal));
        let hash_index = WaveKeyMap::build(
            &tuples,
            primary_sort.unwrap_or_else(SortOrder::ascending_sql),
        );
        Self {
            wave_len,
            tuples,
            ordered,
            unordered,
            hash_index,
        }
    }

    #[inline]
    pub(super) fn hash_index(&self) -> &WaveKeyMap {
        &self.hash_index
    }

    #[inline]
    pub(super) fn primary_value(&self, id: u32) -> Option<&DynamicValue> {
        self.tuples[id as usize].first().and_then(Option::as_ref)
    }

    fn interval(&self, bounds: Option<&(Option<Scalar>, Option<Scalar>)>) -> Range<usize> {
        let Some((min, max)) = bounds else {
            return 0..self.ordered.len();
        };
        let start = min
            .as_ref()
            .and_then(DynamicValue::from_scalar)
            .map_or(0, |lo| {
                self.ordered
                    .partition_point(|(v, _)| v.partial_cmp_value(&lo) == Some(Ordering::Less))
            });
        let end =
            max.as_ref()
                .and_then(DynamicValue::from_scalar)
                .map_or(self.ordered.len(), |hi| {
                    self.ordered.partition_point(|(v, _)| {
                        v.partial_cmp_value(&hi) != Some(Ordering::Greater)
                    })
                });
        start..end.max(start)
    }

    pub(in crate::probe::random::driver) fn prune(
        &self,
        chunk: &ChunkDesc,
        rows: u64,
        columns: &[FieldOrdinal],
    ) -> (ChunkCandidates, RowSet, u64, u64) {
        let Some((source, delta)) = chunk.zones.last() else {
            return (
                ChunkCandidates {
                    ordered_ids: self.ordered.iter().map(|(_, id)| *id).collect(),
                    unordered_ids: self.unordered.clone(),
                    all_wave_keys: true,
                    member_bits: None,
                },
                RowSet::from_range(0..rows),
                0,
                1,
            );
        };
        let bounds = source.zone_bounds();
        let window = *delta..delta.saturating_add(rows);
        let primary = chunk.cached_col_bounds.get(&columns[0]);
        let mut runs = Vec::new();
        let mut intervals = Vec::new();
        let mut include_all_unordered = false;
        let mut seen: Vec<bool> = Vec::new();
        let mut pruned = 0;
        let mut tail = Vec::new();

        for (slot, z) in bounds.overlapping(window.clone()).enumerate() {
            let Some(span) = bounds.zone_row_range(z) else {
                continue;
            };
            let ordinals = self.interval(primary.and_then(|v| v.get(slot)));
            tail.clear();
            for (pos, col) in columns.iter().enumerate().skip(1) {
                if let Some((lo, hi)) = chunk.cached_col_bounds.get(col).and_then(|v| v.get(slot))
                    && (lo.is_some() || hi.is_some())
                {
                    tail.push((
                        pos,
                        lo.as_ref().and_then(DynamicValue::from_scalar),
                        hi.as_ref().and_then(DynamicValue::from_scalar),
                    ));
                }
            }
            let hit = if tail.is_empty() {
                let hit = !ordinals.is_empty() || !self.unordered.is_empty();
                if hit {
                    if !ordinals.is_empty() {
                        intervals.push(ordinals);
                    }
                    if !self.unordered.is_empty() {
                        include_all_unordered = true;
                    }
                }
                hit
            } else {
                let mut hit = false;
                for id in self.ordered[ordinals]
                    .iter()
                    .map(|(_, id)| *id)
                    .chain(self.unordered.iter().copied())
                {
                    let fields = &self.tuples[id as usize];
                    if tail.iter().all(|(pos, lo, hi)| {
                        let Some(v) = fields.get(*pos).and_then(Option::as_ref) else {
                            return true;
                        };
                        lo.as_ref().and_then(|l| v.partial_cmp_value(l)) != Some(Ordering::Less)
                            && hi.as_ref().and_then(|h| v.partial_cmp_value(h))
                                != Some(Ordering::Greater)
                    }) {
                        hit = true;
                        // Bound temporary storage even if every zone overlaps.
                        if seen.is_empty() {
                            seen.resize(self.wave_len, false);
                        }
                        seen[id as usize] = true;
                    }
                }
                hit
            };
            if hit {
                runs.push(span.start.saturating_sub(*delta)..span.end.min(window.end) - delta);
            } else {
                pruned += 1;
            }
        }

        let mut ordered_ids = Vec::new();
        let mut unordered_ids = Vec::new();
        if seen.is_empty() {
            // Pure interval union: emit directly in `self.ordered` order (zero sort/dedup).
            if !intervals.is_empty() {
                intervals.sort_unstable_by_key(|r| r.start);
                let mut visited = 0;
                for range in intervals {
                    let start = range.start.max(visited);
                    if start < range.end {
                        ordered_ids
                            .extend(self.ordered[start..range.end].iter().map(|(_, id)| *id));
                        visited = range.end;
                    }
                }
            }
            if include_all_unordered {
                unordered_ids.extend_from_slice(&self.unordered);
            }
        } else {
            // Merge any whole-interval hits into `seen`, then emit in `self.ordered` order.
            if !intervals.is_empty() {
                intervals.sort_unstable_by_key(|r| r.start);
                let mut visited = 0;
                for range in intervals {
                    let start = range.start.max(visited);
                    if start < range.end {
                        for &(_, id) in &self.ordered[start..range.end] {
                            seen[id as usize] = true;
                        }
                        visited = range.end;
                    }
                }
            }
            if include_all_unordered {
                for &id in &self.unordered {
                    seen[id as usize] = true;
                }
            }
            for &(_, id) in &self.ordered {
                if seen[id as usize] {
                    ordered_ids.push(id);
                }
            }
            for &id in &self.unordered {
                if seen[id as usize] {
                    unordered_ids.push(id);
                }
            }
        }

        let total_candidates = ordered_ids.len() + unordered_ids.len();
        let all_wave_keys = total_candidates == self.wave_len;
        let member_bits = (!all_wave_keys && total_candidates > 0).then(|| {
            let mut bits = BitBufferMut::new_unset(self.wave_len);
            for &id in ordered_ids.iter().chain(&unordered_ids) {
                bits.set(id as usize);
            }
            bits.freeze()
        });

        let touched = runs.len() as u64;
        (
            ChunkCandidates {
                ordered_ids,
                unordered_ids,
                all_wave_keys,
                member_bits,
            },
            RowSet::from_ranges(runs),
            pruned,
            touched,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{Plan, ZoneBounds, ZoneSource};
    use rustc_hash::FxHashMap;
    use std::sync::Arc;

    #[derive(Debug)]
    struct Zones;

    impl ZoneSource for Zones {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                rows_per_zone: 3,
                row_count: 36,
            }
        }
    }

    #[test]
    fn overlapping_zone_intervals_match_pairwise_pruning_in_chunk_coordinates() {
        let values = [(8_i64, 1_i64), (3, 2), (3, 2), (8, 3), (-1, 0), (7, 1)];
        let keys = values.map(|(a, b)| CompositeKey::new(vec![a.into(), b.into()]));
        let index = WaveIndex::new(&keys, None);
        for width in [1, 2] {
            let columns = [FieldOrdinal(0), FieldOrdinal(1)];
            let mut chunk = ChunkDesc {
                local_range: 0..25,
                plan: Arc::new(Plan::Empty { dtype: DType::Null }),
                zones: vec![(Arc::new(Zones), 4)],
                deletes: Vec::new(),
                cached_col_bounds: FxHashMap::default(),
                resolved_deleted: None,
                candidates: None,
            };
            let selection = chunk.zone_selection(&Zones.zone_bounds(), 4);
            assert_eq!(selection.zone_count(), 12);
            assert!(selection.ordinals().eq(1..10));
            for radius in [0_i64, 1, 3, 11] {
                let limits = |z: i64| (z - radius, z + radius);
                chunk.cached_col_bounds.insert(
                    columns[0],
                    selection
                        .ordinals()
                        .map(|z| z as i64)
                        .map(|z| {
                            if z == 2 {
                                return (None, None);
                            }
                            let (lo, hi) = limits(z);
                            (Some(lo.into()), Some(hi.into()))
                        })
                        .collect(),
                );
                chunk.cached_col_bounds.insert(
                    columns[1],
                    selection
                        .ordinals()
                        .map(|z| z as i64)
                        .map(|z: i64| (None, (z % 2 == 0).then(|| (z % 4).into())))
                        .collect(),
                );
                let (cands, rows, pruned, touched) = index.prune(&chunk, 25, &columns[..width]);
                let mut expected = vec![false; keys.len()];
                for row in 0..25 {
                    let z = (row + 4) / 3;
                    let (lo, hi) = limits(z);
                    let mut keep = false;
                    for (i, (a, b)) in values.iter().enumerate() {
                        let found = (z == 2 || (lo..=hi).contains(a))
                            && (width == 1 || z % 2 != 0 || *b <= z % 4);
                        expected[i] |= found;
                        keep |= found;
                    }
                    assert_eq!(rows.contains(row as u64), keep);
                }
                // Verify emitted ordered_ids are already in ascending primary-key order!
                for pair in cands.ordered_ids.windows(2) {
                    assert!(values[pair[0] as usize].0 <= values[pair[1] as usize].0);
                }
                let mut got: Vec<u32> = cands
                    .ordered_ids
                    .iter()
                    .chain(&cands.unordered_ids)
                    .copied()
                    .collect();
                got.sort_unstable();
                let want: Vec<_> = (0..=u32::MAX)
                    .zip(expected)
                    .filter_map(|(id, hit)| hit.then_some(id))
                    .collect();
                assert_eq!(got, want);
                for id in 0..keys.len() as u32 {
                    assert_eq!(cands.contains(id), want.contains(&id));
                }
                assert_eq!(pruned + touched, 9);
            }
        }
    }
}
