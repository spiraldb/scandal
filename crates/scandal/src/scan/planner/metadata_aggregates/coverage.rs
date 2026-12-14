use roaring::RoaringTreemap;
use vortex_mask::Mask;

use super::*;

#[test]
fn differential_whole_and_residual_across_representations() -> Result<(), &'static str> {
    let count = 4097;
    let mut ragged = Vec::new();
    let mut start = 0;
    while start < count {
        let end = (start + 1 + start % 13).min(count);
        ragged.push(start..end);
        start = end;
    }
    let partitions = [
        ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: count,
        },
        ZoneBounds::Ragged(ragged.into()),
    ];
    for rate in [0, 1, 500, 999, 1000] {
        let selected = |r: u64| (r * 131 + 17) % 1000 < rate;
        let points: Vec<_> = (0..count).filter(|&r| selected(r)).collect();
        let tree = RoaringTreemap::from_iter(points.iter().copied());
        let sets = [
            RowSet::from_ranges(points.iter().map(|&r| r..r + 1)),
            RowSet::Bitmap {
                base: 0,
                mask: Mask::from_iter((0..count).map(selected)),
            },
            RowSet::Roaring(tree.into()),
            RowSet::Indices(points.into()),
        ];
        for bounds in &partitions {
            let mut expected = Vec::new();
            let mut residual_rows = Vec::new();
            let mut partial = false;
            for idx in 0..bounds.len() {
                let done = idx % 3 != 1;
                let zone = bounds.zone_row_range(idx).ok_or("missing zone")?;
                let full = zone.clone().all(selected);
                if full {
                    expected.push(idx);
                }
                partial |= !full && zone.clone().any(selected);
                if !full || !done {
                    residual_rows.extend(zone.filter(|&r| selected(r)));
                }
            }
            let remaining = RowSet::from_indices(residual_rows);
            for rows in &sets {
                let coverage = ZoneAggregateCoverage::selected(bounds, count, rows)
                    .ok_or("valid partition rejected")?;
                assert!(
                    coverage
                        .eligible_zones()
                        .ordinals()
                        .eq(expected.iter().copied())
                );
                let consumed_zones = expected.iter().map(|&i| i % 3 != 1).collect::<Vec<_>>();
                assert_eq!(coverage.has_eligible_zones(), !expected.is_empty());
                let all = vec![true; expected.len()];
                assert_eq!(coverage.residual_rows(&all).is_empty(), !partial);
                assert_eq!(coverage.residual_rows(&consumed_zones), remaining);
                assert_eq!(coverage.residual_rows(&[]), *rows);
            }
        }
    }
    Ok(())
}

#[test]
fn exact_noncontiguous_selection_crossing_32_bit_boundary() -> Result<(), &'static str> {
    let mid = 1_u64 << 32;
    let bounds = ZoneBounds::Ragged(
        [
            0..mid - 2,
            mid - 2..mid + 2,
            mid + 2..mid + 4,
            mid + 4..mid + 5,
        ]
        .into(),
    );
    let rows = RowSet::Bitmap {
        base: mid - 3,
        mask: Mask::from_iter([false, true, true, true, true, false, false, true]),
    };
    let coverage =
        ZoneAggregateCoverage::selected(&bounds, mid + 5, &rows).ok_or("valid partition")?;
    assert!(coverage.has_eligible_zones());
    assert!(coverage.eligible_zones().ordinals().eq([1, 3]));
    assert!(coverage.residual_rows(&[true, true]).is_empty());
    let consumed_zones = [true, false];
    assert_eq!(
        coverage.residual_rows(&consumed_zones),
        RowSet::from_range(mid + 4..mid + 5)
    );
    Ok(())
}

#[test]
fn rejects_invalid_domains_and_selections_before_aggregation() {
    let rows = RowSet::from_range(0..6);
    for bounds in [
        ZoneBounds::Fixed {
            rows_per_zone: 0,
            row_count: 6,
        },
        ZoneBounds::Ragged([0..2, 3..6].into()),
        ZoneBounds::Ragged([0..4, 3..6].into()),
        ZoneBounds::Ragged([0..3, 3..3, 3..6].into()),
        ZoneBounds::Ragged([0..2, 2..5].into()),
    ] {
        assert!(ZoneAggregateCoverage::selected(&bounds, 6, &rows).is_none());
    }
    let bounds = ZoneBounds::Ragged([0..3, 3..6].into());
    for invalid in [
        RowSet::from_range(0..7),
        RowSet::Runs([0..3, 2..5].into()),
        RowSet::Indices([0, 1, 1, 3, 4, 5].into()),
        RowSet::Bitmap {
            base: 5,
            mask: Mask::from_iter([false, true]),
        },
    ] {
        assert!(ZoneAggregateCoverage::selected(&bounds, 6, &invalid).is_none());
    }
    let high = ZoneBounds::Fixed {
        rows_per_zone: u64::MAX,
        row_count: u64::MAX,
    };
    let overflow = RowSet::Indices([u64::MAX].into());
    assert!(ZoneAggregateCoverage::selected(&high, u64::MAX, &overflow).is_none());
}
