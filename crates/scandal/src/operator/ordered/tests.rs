use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ExecutionCtx, IntoArray};

use crate::compile::EvidenceEvaluator;
use crate::format::ZoneAnswers;
use crate::kernel::{SortDirection, SortOrder, ZoneKeySpan};

/// One zone's answers to `[lower, upper, null count]`, plus the `NaN` count for float keys.
#[derive(Clone, Debug)]
struct Zone {
    rows: u64,
    lower: Option<i64>,
    upper: Option<i64>,
    nulls: Option<u64>,
    nans: Option<Option<u64>>,
}

fn zone(rows: u64, lower: Option<i64>, upper: Option<i64>, nulls: Option<u64>) -> Zone {
    Zone {
        rows,
        lower,
        upper,
        nulls,
        nans: None,
    }
}

fn spans(
    zones: Vec<Zone>,
    order: SortOrder,
) -> Option<Vec<(std::ops::Range<u64>, ZoneKeySpan<i64>)>> {
    let mut columns = vec![
        PrimitiveArray::from_option_iter(zones.iter().map(|z| z.lower)).into_array(),
        PrimitiveArray::from_option_iter(zones.iter().map(|z| z.upper)).into_array(),
        PrimitiveArray::from_option_iter(zones.iter().map(|z| z.nulls)).into_array(),
    ];
    if zones.iter().any(|z| z.nans.is_some()) {
        columns.push(
            PrimitiveArray::from_option_iter(zones.iter().map(|z| z.nans.flatten())).into_array(),
        );
    }
    let answers = ZoneAnswers {
        zone_row_counts: zones.iter().map(|z| z.rows).collect(),
        columns,
        fine: false,
    };
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    ZoneKeySpan::from_answers(&answers, order, &mut ctx).expect("well-formed answers")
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

/// Bounds leave `NaN` out, so an integer-keyed zone reporting a possible `NaN` cannot be
/// stretched to cover it and leaves the file unbounded.
#[test]
fn a_zone_that_may_hold_nan_needs_a_nan_key() {
    let float_zone = |nans: Option<u64>| Zone {
        nans: Some(nans),
        ..zone(4, Some(1), Some(9), Some(0))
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

/// A float zone that may hold `NaN` keeps its span, stretched to `NaN` at the end the order puts
/// it, so the zone is still probed for `NaN` keys while its neighbours stay skippable.
#[test]
fn a_float_zone_that_may_hold_nan_stretches_to_nan() {
    let answers = ZoneAnswers {
        zone_row_counts: [4_u64, 4].into_iter().collect(),
        columns: vec![
            PrimitiveArray::from_option_iter([Some(1.0_f64), Some(10.0)]).into_array(),
            PrimitiveArray::from_option_iter([Some(9.0_f64), Some(19.0)]).into_array(),
            PrimitiveArray::from_option_iter([Some(0_u64), Some(0)]).into_array(),
            PrimitiveArray::from_option_iter([Some(0_u64), Some(2)]).into_array(),
        ],
        fine: false,
    };
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    for (order, nan_is_max) in [
        (SortOrder::ascending_sql(), true),
        (
            SortOrder {
                direction: SortDirection::Descending,
                ..SortOrder::ascending_sql()
            },
            false,
        ),
    ] {
        let spans = ZoneKeySpan::<f64>::from_answers(&answers, order, &mut ctx)
            .expect("well-formed answers")
            .expect("bounded");
        assert!(
            matches!(spans[0].1, ZoneKeySpan::Bounded { min, max, .. } if min.min(max) == 1.0 && min.max(max) == 9.0)
        );
        let ZoneKeySpan::Bounded { min, max, .. } = spans[1].1 else {
            panic!("zone 1 should be bounded");
        };
        let (nan_end, other) = if nan_is_max { (max, min) } else { (min, max) };
        assert!(nan_end.is_nan(), "{order:?}: {:?}", spans[1]);
        assert_eq!(other, 10.0);
    }
}
