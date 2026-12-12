use super::ZoneGallop;
use crate::kernel::{KeyRun, NullsOrder, RowKey, SortDirection, SortOrder, ZoneKeySpan};

fn wave<K>(keys: impl IntoIterator<Item = K>) -> Vec<KeyRun<K>> {
    keys.into_iter()
        .enumerate()
        .map(|(i, key)| KeyRun {
            key,
            probe_start: i as u64,
            probe_count: 1,
        })
        .collect()
}

fn point<K: Clone>(min: K) -> ZoneKeySpan<K> {
    ZoneKeySpan::Bounded {
        max: min.clone(),
        min,
        has_nulls: false,
    }
}

#[test]
fn an_inherited_numeric_bound_does_not_order_an_all_null_chunk() {
    let last = ZoneKeySpan::Bounded {
        min: 2,
        max: 2,
        has_nulls: true,
    };
    let zones = [point(1_i64), point(2), point(9), last];
    let mut gallop = ZoneGallop::new();
    let candidates = gallop.probe_wave(
        4,
        |i| Some(&zones[i]),
        &wave([9]),
        SortOrder::ascending_sql(),
    );
    assert_eq!(candidates, vec![(2, 0..1)]);
}

#[test]
fn mixed_prefix_precision_preserves_every_match_across_waves() {
    let key = |a, b| RowKey::copy_from_slice(&[a, b]);
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        let order = SortOrder {
            direction,
            ..SortOrder::ascending_sql()
        };
        let mut keys = (0_u8..64)
            .flat_map(|a| (0..9).map(move |b| key(a, b)))
            .collect::<Vec<_>>();
        if direction == SortDirection::Descending {
            keys.reverse();
        }
        for cuts in [1, 7, 16, 129, 1024] {
            let mut gallop = ZoneGallop::new();
            let bounds = keys
                .iter()
                .enumerate()
                .map(|(i, k)| match i % 7 {
                    0 => None,
                    1..=3 => Some(point(RowKey::copy_from_slice(&k.as_bytes()[..1]))),
                    _ => Some(point(k.clone())),
                })
                .collect::<Vec<_>>();
            for part in keys.chunks(cuts) {
                let probes = wave(part.iter().cloned());
                let candidates =
                    gallop.probe_wave(keys.len(), |i| bounds[i].as_ref(), &probes, order);
                for (zone, physical) in keys.iter().enumerate() {
                    if let Some(j) = part.iter().position(|k| k == physical) {
                        assert!(
                            candidates
                                .iter()
                                .any(|(i, range)| *i == zone && range.contains(&j))
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn sparse_probes_skip_long_gaps_and_preserve_duplicate_boundaries() {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        for nulls in [NullsOrder::First, NullsOrder::Last] {
            let order = SortOrder {
                direction,
                nulls,
                ..SortOrder::ascending_sql()
            };
            let mut zones = (0..32768_i64).map(|i| point(i / 2)).collect::<Vec<_>>();
            let mut probes = [2_i64, 15700];
            if direction == SortDirection::Descending {
                zones.reverse();
                probes.reverse();
            }
            zones.insert(
                if nulls == NullsOrder::First {
                    0
                } else {
                    zones.len()
                },
                ZoneKeySpan::NullOnly,
            );
            let mut gallop = ZoneGallop::new();
            let mut visited = 0;
            let hits = gallop.probe_wave(
                zones.len(),
                |i| {
                    visited += 1;
                    Some(&zones[i])
                },
                &wave(probes),
                order,
            );
            let expected = zones
                .iter()
                .enumerate()
                .filter_map(|(i, zone)| {
                    let key = probes.iter().position(|k| point(*k) == *zone)?;
                    Some((i, key..key + 1))
                })
                .collect::<Vec<_>>();
            assert_eq!(hits, expected);
            assert!(visited < 120, "examined {visited} bounds");
        }
    }
}

#[test]
fn sparse_fences_limit_dense_wave_slices() {
    let probes = wave(0..10_000_i64);
    let bounds = probes
        .iter()
        .enumerate()
        .map(|(i, p)| (i % 2 == 1).then(|| point(p.key)))
        .collect::<Vec<_>>();
    let hits = ZoneGallop::new().probe_wave(
        bounds.len(),
        |i| bounds[i].as_ref(),
        &probes,
        SortOrder::ascending_sql(),
    );
    assert_eq!(hits.len(), bounds.len());
    assert!(hits.iter().all(|(i, keys)| keys.contains(i)));
    assert!(hits.iter().map(|(_, keys)| keys.len()).sum::<usize>() <= 3 * probes.len());
}
