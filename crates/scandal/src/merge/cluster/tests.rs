use std::sync::Arc;
use vortex_array::scalar::Scalar;

use crate::kernel::{SortDirection, SortOrder, ZoneKeySpan};
use crate::plan::{ConstantLeaf, Plan, RowSet};
use crate::split::ResolvedDeleteSource;

use super::{MergeRunCursor, ZoneClusterPlanner};

fn run(keys: impl IntoIterator<Item = i64>) -> MergeRunCursor<i64> {
    let zones: Vec<_> = (0_u64..)
        .zip(keys)
        .map(|(row, key)| {
            let span = ZoneKeySpan::Bounded {
                min: key,
                max: key,
                has_nulls: false,
            };
            (row..row + 1, Some(span))
        })
        .collect();
    MergeRunCursor {
        plan: ConstantLeaf::new(Scalar::from(0_i64), zones.len() as u64).into_plan(),
        zones,
        zone_cursor: 0,
    }
}

#[test]
fn disjoint_replay_matches_flat_sort_with_uneven_and_empty_runs() {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        let order = SortOrder {
            direction,
            ..SortOrder::ascending_sql()
        };
        let mut expected = Vec::new();
        let mut runs = Vec::new();
        for source in 0..37_i64 {
            let mut keys: Vec<_> = (0..source % 11).map(|i| i * 37 + source).collect();
            if direction == SortDirection::Descending {
                keys.reverse();
            }
            for (row, &key) in (0_u64..).zip(&keys) {
                expected.push((key, runs.len(), row..row + 1));
            }
            runs.push(run(keys));
        }
        expected.sort_unstable_by_key(|entry| entry.0);
        if direction == SortDirection::Descending {
            expected.reverse();
        }
        let mut cached = None;
        for (_, source, rows) in expected {
            let actual = ZoneClusterPlanner::try_pop_passthrough(&mut runs, &mut cached, order);
            assert_eq!(actual.map(|(s, _, r)| (s, r)), Some((source, rows)));
        }
        assert!(cached.is_some_and(|tree| tree.is_exhausted()));
    }
}

#[test]
fn equal_heads_and_deletes_force_overlap_then_rebuild() {
    let order = SortOrder::ascending_sql();
    let mut runs = [run([1, 3, 5]), run([3, 4, 6])];
    runs[0].plan = Arc::new(Plan::Deleted {
        data: Arc::clone(&runs[0].plan),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(2..3))),
    });
    let mut cached = None;
    for (winner, overlap) in [(0, [Some(1..2), Some(0..1)]), (1, [Some(2..3), None])] {
        let actual = ZoneClusterPlanner::try_pop_passthrough(&mut runs, &mut cached, order);
        assert_eq!(actual.map(|(s, _, _)| s), Some(winner));
        assert!(ZoneClusterPlanner::try_pop_passthrough(&mut runs, &mut cached, order).is_none());
        assert!(cached.is_none());
        assert_eq!(
            ZoneClusterPlanner::pop_connected_overlap_cluster(&mut runs, order),
            overlap
        );
    }
    let last = ZoneClusterPlanner::try_pop_passthrough(&mut runs, &mut cached, order);
    assert_eq!(last.map(|(s, _, r)| (s, r)), Some((1, 2..3)));
}

#[test]
fn uncertain_replacement_cannot_be_treated_as_an_exhausted_run() {
    for replacement in [
        None,
        Some(ZoneKeySpan::NullOnly),
        Some(ZoneKeySpan::Bounded {
            min: 3,
            max: 3,
            has_nulls: true,
        }),
    ] {
        let order = SortOrder::ascending_sql();
        let mut runs = [run([1, 3]), run([2])];
        let known = replacement.is_some();
        runs[0].zones[1].1 = replacement;
        let mut cached = None;
        let first = ZoneClusterPlanner::try_pop_passthrough(&mut runs, &mut cached, order);
        assert_eq!(first.map(|(s, _, _)| s), Some(0));
        let second = ZoneClusterPlanner::try_pop_passthrough(&mut runs, &mut cached, order);
        assert_eq!(second.map(|(s, _, _)| s), known.then_some(1));
        assert_eq!(runs.map(|r| r.zone_cursor), [1, usize::from(known)]);
    }
}

#[test]
fn nulls_last_does_not_seed_a_cluster_before_non_null_keys() {
    let mut runs = [run([0]), run([1, 3]), run([1, 4])];
    runs[0].zones[0].1 = Some(ZoneKeySpan::NullOnly);
    let order = SortOrder::ascending_sql();
    assert_eq!(
        ZoneClusterPlanner::pop_connected_overlap_cluster(&mut runs, order),
        [None, Some(0..1), Some(0..1)]
    );
    runs[2].zones[1].1 = None;
    assert_eq!(
        ZoneClusterPlanner::pop_connected_overlap_cluster(&mut runs, order),
        [Some(0..1), Some(1..2), Some(1..2)]
    );
}

#[test]
fn deletes_affect_only_their_own_physical_positions() {
    let leaf = ConstantLeaf::new(Scalar::from(11_i64), 10).into_plan();
    let masked = Arc::new(Plan::Deleted {
        data: Arc::clone(&leaf),
        deletes: Arc::new(ResolvedDeleteSource::new(RowSet::from_range(2..3))),
    });
    let run = Plan::from_partitions(leaf.dtype().clone(), vec![Arc::clone(&leaf), masked]);
    assert!(run.proves_visible_range(0..10));
    assert!(run.proves_visible_range(10..12));
    assert!(run.proves_visible_range(4..12));
    assert!(!run.proves_visible_range(4..13));
    assert!(!run.proves_visible_range(19..21));
    assert!(!run.proves_visible_range(10..13));
    assert!(run.proves_visible_range(13..20));
}
