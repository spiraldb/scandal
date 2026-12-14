//! Compare descendant pruning and telemetry with a physical-row oracle.

use roaring::RoaringTreemap;
use vortex_mask::Mask;

use super::ZoneWindow;
use crate::plan::{RowSet, ZoneBounds};

#[test]
fn sparse_children_seek_into_a_billion_zones() -> Result<(), &'static str> {
    let origin = u64::MAX - 1_000_000_000;
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 1,
        row_count: 1_000_000_000,
    };
    let proof = Mask::new_true(bounds.len());
    let tail = ZoneWindow::new(&bounds, &proof, origin, &(u64::MAX - 3..u64::MAX))
        .ok_or("tail outside partition")?;
    assert_eq!(tail.fully_pruned(), Some(3));

    let window = ZoneWindow::new(&bounds, &proof, origin, &(origin + 1..u64::MAX))
        .ok_or("child outside partition")?;
    let mut sparse = RowSet::Indices([0, 50_000_000, 999_999_998].into());
    assert_eq!(window.prune(&mut sparse, 0), 3);
    assert!(sparse.is_empty());
    let mut runs = RowSet::Runs([2..999_999_990, 999_999_995..999_999_999].into());
    assert_eq!(window.prune(&mut runs, 0), 999_999_992);
    assert!(runs.is_empty());
    Ok(())
}

#[test]
fn rejects_misplaced_descendants_and_misaligned_proofs() {
    let bounds = ZoneBounds::Ragged([0..1, 1..9].into());
    let proof = Mask::new_true(2);
    for invalid in [16..18, 17..27, 20..20] {
        assert!(ZoneWindow::new(&bounds, &proof, 17, &invalid).is_none());
    }
    assert!(ZoneWindow::new(&bounds, &Mask::new_true(1), 17, &(17..18)).is_none());
}

#[test]
fn split_zone_credits_follow_the_first_physical_row() -> Result<(), &'static str> {
    let bounds = ZoneBounds::Ragged([0..7, 7..9, 9..18, 18..22].into());
    let proof = Mask::from_iter([true, false, true, true]);
    for (rows, expected) in [
        (0..2, Some(1)),
        (2..7, Some(0)),
        (6..10, None),
        (9..22, Some(2)),
        (17..19, Some(1)),
    ] {
        let child = 300 + rows.start..300 + rows.end;
        let window = ZoneWindow::new(&bounds, &proof, 300, &child).ok_or("invalid child")?;
        assert_eq!(window.fully_pruned(), expected);
    }
    Ok(())
}

#[test]
fn fragmented_selections_match_physical_rows_across_generations() -> Result<(), &'static str> {
    let origin = 1_u64 << 40;
    let count = 8197;
    let child = 5..count - 2;
    let global = origin + child.start..origin + child.end;
    let len = child.end - child.start;
    let mut ragged = Vec::new();
    let mut start = 0;
    while start < count {
        let end = (start + 1 + start % 17).min(count);
        ragged.push(start..end);
        start = end;
    }
    for bounds in [
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: count,
        },
        ZoneBounds::Fixed {
            rows_per_zone: 13,
            row_count: count,
        },
        ZoneBounds::Ragged(ragged.into()),
    ] {
        assert!(bounds.covers(count));
        for rate in [0, 1, 500, 999, 1000] {
            let selected = |r: u64| (r * 131 + 17) % 1000 < rate;
            let mut points: Vec<_> = (0..len).filter(|&r| selected(r)).collect();
            let tree = RoaringTreemap::from_iter(points.iter().copied());
            let mut sets = [
                RowSet::from_ranges(points.iter().map(|&r| r..r + 1)),
                RowSet::Bitmap {
                    base: 0,
                    mask: Mask::from_iter((0..len).map(selected)),
                },
                RowSet::Roaring(tree.into()),
                RowSet::Indices(points.clone().into()),
            ];
            for step in [3, 2, 1] {
                let proof = Mask::from_iter((0..bounds.len()).map(|z| z % step == 0));
                let window =
                    ZoneWindow::new(&bounds, &proof, origin, &global).ok_or("invalid child")?;
                let mut residual = Vec::new();
                let mut credit = 0;
                for z in 0..bounds.len() {
                    let zone = bounds.zone_row_range(z).ok_or("missing zone")?;
                    let mut hit = false;
                    for row in zone.clone() {
                        if child.contains(&row)
                            && points.binary_search(&(row - child.start)).is_ok()
                        {
                            if proof.value(z) {
                                hit = true;
                            } else {
                                residual.push(row - child.start);
                            }
                        }
                    }
                    credit += u64::from(hit && child.contains(&zone.start));
                }
                let expected = RowSet::from_indices(residual.clone());
                for rows in &mut sets {
                    assert_eq!(window.prune(rows, 0), credit);
                    assert_eq!(*rows, expected);
                }
                points = residual;
            }
        }
    }
    Ok(())
}

#[test]
fn overlap_clips_spans_at_partition_edges() {
    let empty = ZoneBounds::Fixed {
        rows_per_zone: 0,
        row_count: 8,
    };
    assert!(empty.overlapping(0..1).is_empty());
    for bounds in [
        ZoneBounds::Fixed {
            rows_per_zone: 3,
            row_count: 8,
        },
        ZoneBounds::Ragged([0..3, 3..6, 6..8].into()),
    ] {
        assert!(bounds.overlapping(4..4).is_empty());
        assert!(bounds.overlapping(8..u64::MAX).is_empty());
        assert_eq!(bounds.overlapping(3..6), 1..2);
        assert_eq!(bounds.overlapping(5..u64::MAX), 1..3);
    }
}

#[test]
fn owner_relative_subtrees_credit_a_zone_only_at_its_start() -> Result<(), &'static str> {
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 8,
        row_count: 16,
    };
    let mask = Mask::new_true(2);
    let owner = ZoneWindow::new(&bounds, &mask, 100, &(100..116)).ok_or("invalid owner")?;
    let mut count = 0;
    for start in (0..8).rev().map(|i| i * 2) {
        let mut rows = RowSet::from_range(start..start + 2);
        count += owner.prune(&mut rows, start);
        assert!(rows.is_empty());
    }
    assert_eq!(count, 2);
    Ok(())
}
