use vortex_array::scalar::Scalar;

use crate::format::{ZoneAnswer, ZoneAnswers};
use crate::kernel::{SortDirection, SortOrder, ZoneKeySpan};

/// One zone's answers to `[lower, upper, null count]`.
fn zone(rows: u64, lower: Option<i64>, upper: Option<i64>, nulls: Option<u64>) -> ZoneAnswer {
    ZoneAnswer {
        rows,
        values: vec![
            lower.map(Scalar::from),
            upper.map(Scalar::from),
            nulls.map(Scalar::from),
        ],
    }
}

fn spans(
    zones: Vec<ZoneAnswer>,
    order: SortOrder,
) -> Option<Vec<(std::ops::Range<u64>, ZoneKeySpan<i64>)>> {
    ZoneKeySpan::from_answers(&ZoneAnswers { zones, fine: false }, order)
}

fn bounded(min: i64, max: i64, has_nulls: bool) -> ZoneKeySpan<i64> {
    ZoneKeySpan::Bounded {
        min,
        max,
        has_nulls,
    }
}

#[test]
fn zones_become_contiguous_row_ranges_skipping_empty_ones() {
    let got = spans(
        vec![
            zone(4, Some(1), Some(9), Some(0)),
            zone(0, None, None, None),
            zone(3, None, None, Some(3)),
            zone(5, Some(10), Some(20), Some(2)),
        ],
        SortOrder::ascending_sql(),
    );
    assert_eq!(
        got,
        Some(vec![
            (0..4, bounded(1, 9, false)),
            (4..7, ZoneKeySpan::NullOnly),
            (7..12, bounded(10, 20, true)),
        ])
    );
}

/// An unknown null count must not claim the zone null-free, and an all-null zone needs no bounds.
#[test]
fn null_counts_decide_null_handling() {
    let got = spans(
        vec![
            zone(4, Some(1), Some(2), None),
            zone(2, None, None, Some(2)),
        ],
        SortOrder::ascending_sql(),
    );
    assert_eq!(
        got,
        Some(vec![
            (0..4, bounded(1, 2, true)),
            (4..6, ZoneKeySpan::NullOnly)
        ])
    );
}

/// Under a descending order the span's `min` is the bound that comes first in that order.
#[test]
fn descending_order_swaps_bounds() {
    let order = SortOrder {
        direction: SortDirection::Descending,
        ..SortOrder::ascending_sql()
    };
    let got = spans(vec![zone(3, Some(5), Some(8), Some(0))], order);
    assert_eq!(got, Some(vec![(0..3, bounded(8, 5, false))]));
}

/// A zone with keys but a missing bound leaves the file without usable spans, since a probe must
/// never skip a zone it cannot bound.
#[test]
fn a_zone_missing_a_bound_drops_all_spans() {
    for missing in [
        zone(4, None, Some(9), Some(0)),
        zone(4, Some(1), None, Some(1)),
        zone(4, Some(1), None, None),
    ] {
        let got = spans(
            vec![zone(2, Some(0), Some(0), Some(0)), missing.clone()],
            SortOrder::ascending_sql(),
        );
        assert_eq!(got, None, "{missing:?}");
    }
}

/// Bounds leave `NaN` out, so a float zone that may hold `NaN` cannot be bounded.
#[test]
fn a_zone_that_may_hold_nan_drops_all_spans() {
    let float_zone = |nans: Option<u64>| {
        let mut zone = zone(4, Some(1), Some(9), Some(0));
        zone.values.push(nans.map(Scalar::from));
        zone
    };
    let order = SortOrder::ascending_sql();
    assert_eq!(
        spans(vec![float_zone(Some(0))], order),
        Some(vec![(0..4, bounded(1, 9, false))])
    );
    assert_eq!(
        spans(vec![float_zone(Some(0)), float_zone(Some(1))], order),
        None
    );
    assert_eq!(spans(vec![float_zone(None)], order), None);
}
