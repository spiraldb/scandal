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
        for key in keys {
            let mut compare = |row| -> VortexResult<Ordering> {
                let value = T::from_scalar(&point(row)?)
                    .ok_or_else(|| vortex_err!("unexpected null or invalid sparse probe value"))?;
                Ok(order.cmp_ord(&value, key))
            };
            let mut end = range.end;
            let mut hit = false;
            while start < end {
                let mid = start + (end - start) / 2;
                match compare(mid)? {
                    Ordering::Less => start = mid + 1,
                    ord => {
                        hit = ord == Ordering::Equal;
                        end = mid;
                    }
                }
            }
            if !hit {
                continue;
            }
            // A single successor read suffices for a unique key.
            let first = start;
            start += 1;
            if start < range.end && compare(start)? == Ordering::Equal {
                start += 1;
                end = range.end;
                while start < end {
                    let mid = start + (end - start) / 2;
                    if compare(mid)? == Ordering::Equal {
                        start = mid + 1;
                    } else {
                        end = mid;
                    }
                }
            }
            runs.push(first..start);
        }
        Ok(runs)
    }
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
