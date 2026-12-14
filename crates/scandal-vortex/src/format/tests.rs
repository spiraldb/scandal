use std::sync::Arc;

use super::window::VortexWindowZoneStats;
use scandal::compile::ZoneStats;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, FieldId, MetadataRequest, NumericalAggregateOpts, ValueBound,
    ZoneBounds, ZoneSelection, ZoneSource,
};
use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::VortexZoneStatEntry;
use super::plan::window_zone_stats;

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

#[test]
fn sliced_windows_project_each_source_zone_before_union() {
    let mut mixed = i64_zone(1, 5, 1);
    mixed.sum = Some(Scalar::from(15_i64));
    let mut tail = i64_zone(12, 13, 0);
    tail.sum = Some(Scalar::from(25_i64));
    let decoded = [
        (FieldId(0), 4, Arc::from(vec![i64_zone(0, 3, 0); 4])),
        (FieldId(1), 6, Arc::from([mixed, zone(None, None, 6), tail])),
    ];
    let (ranges, columns) = window_zone_stats(&decoded, 2, 14, 4, 14);
    assert_eq!(ranges, [0..2, 2..6, 6..10, 10..12]);
    let entries = &columns[&FieldId(1)];
    // The first slice may miss the only null, as may the 4..6 part of 4..8.
    for entry in &entries[..2] {
        assert_eq!(entry.null_count, None);
        assert_eq!(entry.zone_stats.null_count, None);
        assert!(!entry.zone_stats.is_exact);
        assert_eq!(entry.sum, None);
    }
    assert_eq!(entries[0].zone_stats.min, Some(Scalar::from(1_i64)));
    assert_eq!(entries[2].null_count, Some(4));
    // The final two rows cover the entire short zone.
    assert_eq!(entries[3].sum, Some(Scalar::from(25_i64)));
    let (_, columns) = window_zone_stats(&decoded, 0, 13, 4, 14);
    let sliced_tail = &columns[&FieldId(1)][3];
    assert_eq!(sliced_tail.sum, None);
    assert!(!sliced_tail.zone_stats.is_exact);
}

#[test]
fn window_facts_separate_offsets_bounds_and_complete_partials() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let mut full = i64_zone(1, 7, 0);
    full.sum = Some(Scalar::from(8_i64));
    let sliced = full.project_to_subrange(1, 2);
    let entries: Arc<[VortexZoneStatEntry]> = Arc::from([full, sliced]);
    let cols = Arc::new([(FieldId(0), entries)].into_iter().collect());
    let window = |zone_offset, row_count| VortexWindowZoneStats {
        projected: Default::default(),
        bounds: ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count,
        },
        zone_offset,
        struct_dtype: dtype.clone(),
        cols: Arc::clone(&cols),
    };
    let all = window(0, 3);
    let tail = window(1, 1);
    let max = AggRequest::root(dtype.clone(), Max.bind(NumericalAggregateOpts::default()));
    let upper = ValueBound::top_field(&dtype, FieldId(0), true).unwrap();
    let sum = AggRequest::root(dtype.clone(), SumV2.bind(NumericalAggregateOpts::default()));
    let hints = all
        .zone_ranking_hints(&MetadataRequest::Bound(upper.clone()), &[1, 0])
        .unwrap();
    assert!(all.projected.read().is_empty());
    let max_facts = all.resident_zone_facts(max.input.as_ref())?.unwrap();
    let bound_facts = all.resident_zone_facts(Some(&upper.input))?.unwrap();
    assert!(Arc::ptr_eq(&max_facts, &bound_facts));
    let both = ZoneSelection::all(2);
    let one = ZoneSelection::all(1);
    let extrema = max_facts.partials(&max, &both);
    assert_eq!(extrema, [Some(Scalar::from(7_i64).into_nullable()), None]);
    let bounds = bound_facts.value_bounds(&upper, &both);
    assert_eq!(hints, [bounds[1].clone(), bounds[0].clone()]);
    assert_eq!(bounds[0], bounds[1]);
    assert!(bounds[0].is_some());
    assert_eq!(
        tail.resident_zone_facts(Some(&upper.input))?
            .unwrap()
            .value_bounds(&upper, &one)[0],
        bounds[1]
    );
    assert_eq!(tail.aggregate(&max, &one), [None]);
    assert_eq!(
        all.aggregate(&sum, &both),
        [
            Some(SumV2::partial_from_sum(Scalar::from(8_i64), false)?),
            None
        ]
    );
    let masked = [false, true].into_iter().collect();
    assert_eq!(all.aggregate(&sum, &masked), [None]);
    assert!(
        window(1, 3)
            .resident_zone_facts(max.input.as_ref())?
            .is_none()
    );
    Ok(())
}

#[test]
fn sparse_visit_hints_use_window_coordinates_without_projecting_a_column() {
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let entries: Arc<[VortexZoneStatEntry]> = (0..=5000_i64)
        .map(|i| i64_zone(i, i, u64::from(i == 5000)))
        .collect();
    let window = VortexWindowZoneStats {
        projected: Default::default(),
        bounds: ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 10_000,
        },
        zone_offset: 1,
        struct_dtype: dtype.clone(),
        cols: Arc::new([(FieldId(0), entries)].into_iter().collect()),
    };
    let upper = ValueBound::top_field(&dtype, FieldId(0), true).unwrap();
    let nulls = AggRequest::root(dtype, NullCount.bind(EmptyOptions));
    let zones = [4999, 0, 5000, 4999];
    let values = window
        .zone_ranking_hints(&MetadataRequest::Bound(upper.clone()), &zones)
        .unwrap();
    let counts = window
        .zone_ranking_hints(&MetadataRequest::Exact(nulls), &zones)
        .unwrap();
    assert_eq!(values[0], Some(Scalar::from(5000_i64).into_nullable()));
    assert_eq!(values[1], Some(Scalar::from(1_i64).into_nullable()));
    assert_eq!(counts[0], Some(Scalar::from(1_u64)));
    assert_eq!(counts[1], Some(Scalar::from(0_u64)));
    assert!(values[2].is_none() && counts[2].is_none());
    assert_eq!(values[3], values[0]);
    assert!(window.projected.read().is_empty());
}

#[test]
fn union_never_promotes_a_truncated_prefix_to_an_upper_bound() {
    let mut truncated = zone(None, None, 0);
    truncated.zone_stats.min = Some(Scalar::from("prefix"));
    truncated.zone_stats.max = Some(Scalar::from("prefix"));
    let other = zone(Some(Scalar::from("a")), Some(Scalar::from("b")), 0);
    let merged = VortexZoneStatEntry::union(&[truncated, other]).unwrap();
    assert_eq!(merged.zone_stats.min, Some(Scalar::from("a")));
    assert!(merged.zone_stats.upper_bound().is_none());
    assert!(!merged.zone_stats.is_exact);
}
