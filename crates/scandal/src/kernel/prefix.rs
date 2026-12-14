// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Bound a sorted merge by the exact keys visible in its current pages.

use std::cmp::Ordering;

use super::DuplicateKeyPolicy;

/// Return the maximal per-run counts that can be merged before refilling a page.
///
/// Runs are in source order. `compare` orders (run, page row) pairs by physical
/// key alone, including direction and null placement. A tail means that more
/// rows may follow this page in the same overlapping component.
///
/// Each unfinished run's last key bounds its unseen rows from below. For
/// `KeepAll`, more ties can follow in that run, ahead of later sources.
/// The other policies require unique keys per run, so all visible ties at
/// the minimum bound form a complete group.
pub(crate) fn safe_prefix(
    counts: &[usize],
    has_tail: &[bool],
    duplicate_key_policy: DuplicateKeyPolicy,
    compare: impl Fn((usize, usize), (usize, usize)) -> Ordering,
) -> Vec<usize> {
    assert_eq!(counts.len(), has_tail.len());
    let mut fence = None;
    for (run, (&count, &tail)) in counts.iter().zip(has_tail).enumerate() {
        if !tail {
            continue;
        }
        if count == 0 {
            return vec![0; counts.len()];
        }
        let last = (run, count - 1);
        // Keep the earliest source on ties.
        if fence.is_none_or(|current| compare(last, current).is_lt()) {
            fence = Some(last);
        }
    }

    let mut cuts = counts.to_vec();
    let Some(fence) = fence else {
        return cuts;
    };
    for (run, end) in cuts.iter_mut().enumerate() {
        if run == fence.0 {
            continue;
        }
        let include_equal = duplicate_key_policy != DuplicateKeyPolicy::KeepAll || run < fence.0;
        let mut start = 0;
        while start < *end {
            let mid = start + (*end - start) / 2;
            let order = compare((run, mid), fence);
            if order.is_lt() || (include_equal && order.is_eq()) {
                start = mid + 1;
            } else {
                *end = mid;
            }
        }
    }
    cuts
}

#[cfg(test)]
mod tests;
