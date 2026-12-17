//! Sort the request ordinals once per wave. Intersect each participating
//! zone with its primary interval, retaining original ordinals for scatter.
use super::*;

/// SQL nulls and NaNs have no ordered interval. They remain candidates
/// until exact equality applies the caller's null and NaN policy.
pub(in crate::probe::random::driver) struct WaveIndex<'a> {
    keys: &'a [CompositeKey],
    ordered: Vec<(DynamicValue, u32)>,
    unordered: Vec<u32>,
}

impl<'a> WaveIndex<'a> {
    pub(in crate::probe::random::driver) fn new(keys: &'a [CompositeKey]) -> Self {
        let mut ordered: Vec<(DynamicValue, u32)> = Vec::with_capacity(keys.len());
        let mut unordered = Vec::new();
        for (id, key) in (0..=u32::MAX).zip(keys) {
            match key.fields().first().and_then(DynamicValue::from_scalar) {
                Some(value)
                    if value.partial_cmp_value(&value).is_some()
                        && ordered
                            .first()
                            .is_none_or(|(first, _)| first.partial_cmp_value(&value).is_some()) =>
                {
                    ordered.push((value, id))
                }
                _ => unordered.push(id),
            }
        }
        // A null-only schema can accept requests from unrelated domains.
        // Leave such keys in the unordered group rather than sorting across types.
        ordered
            .sort_unstable_by(|(a, _), (b, _)| a.partial_cmp_value(b).unwrap_or(Ordering::Equal));
        Self {
            keys,
            ordered,
            unordered,
        }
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
    ) -> (Vec<u32>, RowSet, u64, u64) {
        let Some((source, delta)) = chunk.zones.last() else {
            return (
                (0..=u32::MAX).take(self.keys.len()).collect(),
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
        let mut candidates = Vec::new();
        let mut pruned = 0;
        let mut seen = Vec::new();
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
                    intervals.push(ordinals);
                }
                hit
            } else {
                let mut hit = false;
                for id in self.ordered[ordinals]
                    .iter()
                    .map(|(_, id)| *id)
                    .chain(self.unordered.iter().copied())
                {
                    let key = &self.keys[id as usize];
                    if tail.iter().all(|(pos, lo, hi)| {
                        let Some(v) = DynamicValue::from_scalar(&key.fields()[*pos]) else {
                            return true;
                        };
                        lo.as_ref().and_then(|l| v.partial_cmp_value(l)) != Some(Ordering::Less)
                            && hi.as_ref().and_then(|h| v.partial_cmp_value(h))
                                != Some(Ordering::Greater)
                    }) {
                        hit = true;
                        // Bound temporary storage even if every zone overlaps.
                        if seen.is_empty() {
                            seen.resize(self.keys.len(), false);
                        }
                        if !seen[id as usize] {
                            seen[id as usize] = true;
                            candidates.push(id);
                        }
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
        if !intervals.is_empty() {
            // Overlapping or unknown spans can all cover the same keys.
            // Visit their union once instead of expanding every pair.
            intervals.sort_unstable_by_key(|r| r.start);
            let mut visited = 0;
            for range in intervals {
                let start = range.start.max(visited);
                if start < range.end {
                    candidates.extend(self.ordered[start..range.end].iter().map(|(_, id)| *id));
                    visited = range.end;
                }
            }
            candidates.extend_from_slice(&self.unordered);
        }
        candidates.sort_unstable();
        candidates.dedup();
        let touched = runs.len() as u64;
        (candidates, RowSet::from_ranges(runs), pruned, touched)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{Plan, ZoneBounds, ZoneSource};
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
        let index = WaveIndex::new(&keys);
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
                let (ids, rows, pruned, touched) = index.prune(&chunk, 25, &columns[..width]);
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
                let want: Vec<_> = (0..=u32::MAX)
                    .zip(expected)
                    .filter_map(|(id, hit)| hit.then_some(id))
                    .collect();
                assert_eq!(ids, want);
                assert_eq!(pruned + touched, 9);
            }
        }
    }
}
