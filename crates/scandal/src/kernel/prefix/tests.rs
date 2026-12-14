// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::cell::Cell;
use std::cmp::Ordering;

use super::safe_prefix;
use crate::kernel::{DuplicateKeyPolicy, NullsOrder, SortDirection, SortOrder};

type Key = Option<i32>;

fn physical(order: SortOrder, a: Key, b: Key) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => order.cmp_ord(&a, &b),
        _ if order.nulls == NullsOrder::First => a.cmp(&b),
        _ => b.cmp(&a),
    }
}

/// Merge one row or complete group at a time until the next head is missing.
fn oracle(
    runs: &[Vec<Key>],
    counts: &[usize],
    duplicate_key_policy: DuplicateKeyPolicy,
    order: SortOrder,
) -> Vec<usize> {
    let mut used = vec![0; runs.len()];
    loop {
        let mut heads = Vec::new();
        for (i, run) in runs.iter().enumerate() {
            if used[i] == run.len() {
                continue;
            }
            if used[i] == counts[i] {
                return used;
            }
            heads.push((i, run[used[i]]));
        }
        heads.sort_by(|a, b| physical(order, a.1, b.1));
        let Some(&(winner, key)) = heads.first() else {
            return used;
        };
        if duplicate_key_policy == DuplicateKeyPolicy::KeepAll {
            used[winner] += 1;
        } else {
            for (i, value) in heads {
                if value == key {
                    used[i] += 1;
                }
            }
        }
    }
}

#[test]
fn every_page_cut_matches_a_stable_streaming_merge() {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        for nulls in [NullsOrder::First, NullsOrder::Last] {
            let order = SortOrder {
                direction,
                nulls,
                ..SortOrder::ascending_total()
            };
            let mut runs = [
                vec![None, Some(3), Some(3), Some(4), Some(8)],
                vec![Some(1), Some(3), Some(5), None, None],
                vec![Some(1), Some(2), Some(3), Some(8), None],
                vec![],
            ];
            for run in &mut runs {
                run.sort_by(|&a, &b| physical(order, a, b));
            }
            for duplicate_key_policy in [
                DuplicateKeyPolicy::KeepAll,
                DuplicateKeyPolicy::LastWriteWins,
                DuplicateKeyPolicy::Combine,
            ] {
                if duplicate_key_policy != DuplicateKeyPolicy::KeepAll {
                    for run in &mut runs {
                        run.dedup();
                    }
                }
                check_cuts(&runs, order, duplicate_key_policy);
            }
        }
    }
}

fn check_cuts(runs: &[Vec<Key>; 4], order: SortOrder, duplicate_key_policy: DuplicateKeyPolicy) {
    for a in 0..=runs[0].len() {
        for b in 0..=runs[1].len() {
            for c in 0..=runs[2].len() {
                let counts = [a, b, c, 0];
                let tails: [bool; 4] = std::array::from_fn(|i| counts[i] < runs[i].len());
                let cuts = safe_prefix(&counts, &tails, duplicate_key_policy, |(i, r), (j, s)| {
                    physical(order, runs[i][..counts[i]][r], runs[j][..counts[j]][s])
                });
                assert_eq!(
                    cuts,
                    oracle(runs, &counts, duplicate_key_policy, order),
                    "{duplicate_key_policy:?} {order:?} {counts:?}"
                );
            }
        }
    }
}

#[test]
fn long_ties_block_only_later_sources_with_logarithmic_comparisons() {
    let n = 1 << 20;
    let calls = Cell::new(0);
    let cuts = safe_prefix(
        &[n, n, n, n],
        &[false, true, true, false],
        DuplicateKeyPolicy::KeepAll,
        |_, _| {
            calls.set(calls.get() + 1);
            Ordering::Equal
        },
    );
    assert_eq!(cuts, [n, n, 0, 0]);
    assert!(calls.get() <= 4 * 22);
}
