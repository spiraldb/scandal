//! Seek directly in large, null-free integer segments.

use std::cmp::Ordering;
use std::ops::Range;

use super::{CompressedProbe, ProbeKey, SortOrder};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

impl CompressedProbe {
    /// Return matching physical ranges for sorted non-null keys. The point
    /// reader decodes an absolute row from already-resident segment bytes.
    pub fn probe_sparse_ord<T: ProbeKey + Ord>(
        range: Range<u64>,
        keys: &[T],
        order: SortOrder,
        mut point: impl FnMut(u64) -> VortexResult<Scalar>,
    ) -> VortexResult<Vec<Range<u64>>> {
        let mut runs = Vec::new();
        let mut start = range.start;
        for (i, key) in keys.iter().enumerate() {
            if i > 0 && keys[i - 1] == *key {
                continue;
            }
            let mut compare = |row| -> VortexResult<Ordering> {
                let value = T::from_scalar(&point(row)?)
                    .ok_or_else(|| vortex_err!("unexpected null or invalid sparse probe value"))?;
                Ok(order.cmp_ord(&value, key))
            };
            start = gallop(start, range.end, |row| Ok(compare(row)? == Ordering::Less))?;
            if start >= range.end {
                break;
            }
            if compare(start)? != Ordering::Equal {
                continue;
            }
            let first = start;
            start = gallop(first + 1, range.end, |row| {
                Ok(compare(row)? == Ordering::Equal)
            })?;
            runs.push(first..start);
        }
        Ok(runs)
    }
}

/// Bound point reads by the distance to the next key, including duplicate runs.
fn gallop(
    mut lo: u64,
    mut hi: u64,
    mut before: impl FnMut(u64) -> VortexResult<bool>,
) -> VortexResult<u64> {
    let mut step = 1u64;
    while lo < hi {
        let probe = lo.saturating_add(step - 1).min(hi - 1);
        if !before(probe)? {
            hi = probe;
            break;
        }
        lo = probe + 1;
        step = step.saturating_mul(2);
    }
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if before(mid)? {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::SortDirection;

    #[test]
    fn sparse_probes_bound_point_reads_and_keep_duplicate_runs() -> VortexResult<()> {
        for descending in [false, true] {
            let mut order = SortOrder::ascending_sql();
            if descending {
                order.direction = SortDirection::Descending;
            }
            let sign = if descending { -1i64 } else { 1 };
            let empty = std::ops::Range { start: 10, end: 5 };
            assert!(
                CompressedProbe::probe_sparse_ord(empty, &[1_i64], order, |_| unreachable!(
                    "empty range"
                ))
                .unwrap()
                .is_empty()
            );
            let mut reads = 0;
            let keys = [-1, 0, 17, 17, 40959, 40960].map(|k| k * sign);
            let runs = CompressedProbe::probe_sparse_ord(100..122980, &keys, order, |row| {
                reads += 1;
                Ok(Scalar::from(sign * ((row - 100) / 3) as i64))
            })?;
            assert_eq!(runs, [100..103, 151..154, 122977..122980]);
            assert!(reads < 200);
        }
        Ok(())
    }
}
