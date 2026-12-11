use scandal::compile::ZoneStats;
use vortex_array::scalar::Scalar;

use super::VortexZoneStatEntry;

fn zone(min: Option<Scalar>, max: Option<Scalar>, null_count: u64) -> VortexZoneStatEntry {
    VortexZoneStatEntry {
        min: min.clone(),
        max: max.clone(),
        sum: None,
        null_count: Some(null_count),
        has_nan: false,
        zone_stats: ZoneStats {
            is_exact: min.is_some() && max.is_some(),
            min,
            max,
            null_count: Some(null_count),
            nan_count: Some(0),
        },
        is_sorted: false,
    }
}

fn i64_zone(lo: i64, hi: i64, nulls: u64) -> VortexZoneStatEntry {
    zone(Some(Scalar::from(lo)), Some(Scalar::from(hi)), nulls)
}

/// Differential check against a brute-force min/max over random `i64` zones.
#[test]
fn union_matches_brute_force_extremes() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        i64::try_from(state >> 34).unwrap_or(0) - (1 << 28)
    };
    for len in 1..12 {
        let zones: Vec<_> = (0..len)
            .map(|_| {
                let (a, b) = (next(), next());
                i64_zone(
                    a.min(b),
                    a.max(b),
                    u64::try_from(next().rem_euclid(5)).unwrap_or(0),
                )
            })
            .collect();
        let union = VortexZoneStatEntry::union(&zones).unwrap();
        let lo = zones
            .iter()
            .filter_map(|z| z.min.clone())
            .min_by(|a, b| a.partial_cmp(b).unwrap());
        let hi = zones
            .iter()
            .filter_map(|z| z.max.clone())
            .max_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(union.min, lo);
        assert_eq!(union.max, hi);
        assert_eq!(
            union.null_count,
            Some(zones.iter().filter_map(|z| z.null_count).sum())
        );
        assert!(union.zone_stats.is_exact);
        assert!(union.sum.is_none());
    }
}

#[test]
fn union_drops_a_bound_any_zone_lacks() {
    let zones = [i64_zone(1, 5, 0), zone(None, Some(Scalar::from(9_i64)), 0)];
    let union = VortexZoneStatEntry::union(&zones).unwrap();
    assert_eq!(union.min, None);
    assert_eq!(union.max, Some(Scalar::from(9_i64)));
    assert!(!union.zone_stats.is_exact);
}

/// Unsigned bounds above `i64::MAX` must union like any other (reducing them through `i64` used
/// to panic).
#[test]
fn union_orders_u64_bounds_above_i64_max() {
    let big = u64::try_from(i64::MAX).unwrap() + 10;
    let zones = [
        zone(Some(Scalar::from(3_u64)), Some(Scalar::from(7_u64)), 0),
        zone(Some(Scalar::from(big - 5)), Some(Scalar::from(big)), 0),
    ];
    let union = VortexZoneStatEntry::union(&zones).unwrap();
    assert_eq!(union.min, Some(Scalar::from(3_u64)));
    assert_eq!(union.max, Some(Scalar::from(big)));
}

/// Bounds of kinds that do not compare make the union's bound unknown.
#[test]
fn union_does_not_order_bounds_of_different_kinds() {
    let zones = [
        i64_zone(1, 5, 0),
        zone(Some(Scalar::from("a")), Some(Scalar::from("z")), 0),
    ];
    let union = VortexZoneStatEntry::union(&zones).unwrap();
    assert_eq!(union.min, None);
    assert_eq!(union.max, None);
}

#[test]
fn union_carries_nan_and_unknown_null_counts() {
    let mut nan_zone = i64_zone(0, 1, 2);
    nan_zone.has_nan = true;
    let mut unknown_nulls = i64_zone(2, 3, 0);
    unknown_nulls.null_count = None;
    let union = VortexZoneStatEntry::union(&[nan_zone, unknown_nulls]).unwrap();
    assert!(union.has_nan);
    assert_eq!(union.zone_stats.nan_count, None);
    assert_eq!(union.null_count, None);
    assert!(VortexZoneStatEntry::union(&[]).is_none());
}
