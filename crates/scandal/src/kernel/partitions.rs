//! Divide a virtual sequence by cumulative candidate rows. Each boundary
//! takes a binary search, with no array indexed by physical child ordinal.

use std::ops::Range;

/// Candidate ranges must be sorted, disjoint and within the physical domain.
/// An unavailable or empty estimate defaults to uniform row cost.
pub(crate) fn balanced_groups(
    count: usize,
    parts: usize,
    row_count: u64,
    candidates: Option<&[Range<u64>]>,
    end: impl Fn(usize) -> u64,
) -> Vec<Range<usize>> {
    if count == 0 {
        return Vec::new();
    }
    let parts = parts.clamp(1, count);
    let mut groups = Vec::with_capacity(parts);
    let ranges = candidates.unwrap_or_default();
    let total = ranges
        .iter()
        .try_fold(0_u64, |prefix, range| {
            prefix.checked_add(range.end.checked_sub(range.start)?)
        })
        .filter(|&n| n > 0 && n <= row_count);
    let mut remaining = ranges.iter();
    let mut consumed = 0;
    let mut start = 0;
    for part in 1..parts {
        let share =
            (u128::from(total.unwrap_or(row_count)) * part as u128).div_ceil(parts as u128) as u64;
        // The targets increase monotonically. Walk each candidate range at
        // most once to map a rank in the selection back to a physical row.
        let mut target = share;
        if total.is_some() {
            while let Some(range) = remaining.as_slice().first() {
                let next = consumed + (range.end - range.start);
                if next >= share {
                    target = range.start.saturating_add(share - consumed);
                    break;
                }
                consumed = next;
                remaining.next();
            }
        }
        // Leave at least one region for each remaining run, even when the
        // target falls inside a single very large child or a run of empties.
        let mut lo = start;
        let mut hi = count - (parts - part) - 1;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if end(mid) < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        groups.push(start..lo + 1);
        start = lo + 1;
    }
    groups.push(start..count);
    groups
}

#[cfg(test)]
mod tests {
    use super::balanced_groups;

    #[test]
    fn cuts_match_a_linear_rank_scan_including_empty_children() {
        let ends = [0_u64, 3, 3, 6, 9, 10];
        for mask in 0..1024 {
            let selected: Vec<_> = (0..10)
                .filter(|&i| mask & (1 << i) != 0)
                .map(|i| i..i + 1)
                .collect();
            let rows: Vec<_> = if selected.is_empty() {
                (1..=10).collect()
            } else {
                selected.iter().map(|row| row.end).collect()
            };
            for parts in 1..=ends.len() {
                let got = balanced_groups(ends.len(), parts, 10, Some(&selected), |i| ends[i]);
                let mut start = 0;
                for (i, group) in got.iter().enumerate() {
                    let rank = (rows.len() * (i + 1)).div_ceil(parts);
                    let cut = ends.iter().position(|&end| end >= rows[rank - 1]).unwrap() + 1;
                    let expected = if i + 1 == parts {
                        ends.len()
                    } else {
                        cut.clamp(start + 1, ends.len() - (parts - i - 1))
                    };
                    assert_eq!(group, &(start..expected));
                    start = expected;
                }
                assert_eq!(start, ends.len());
            }
        }
    }
}
