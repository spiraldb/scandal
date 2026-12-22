//! Monotone probes against a logical row accessor. Duplicate targets consume
//! their entire run on the first hit, including duplicate dictionary values.
use std::ops::Range;

use crate::kernel::{CompressedProbe, SortOrder, ZoneGallop};

impl CompressedProbe {
    #[inline]
    pub(in crate::kernel) fn gallop<T: Copy>(
        rows: Range<usize>,
        keys: impl IntoIterator<Item = T>,
        before: impl Fn(usize, T) -> bool,
        equal: impl Fn(usize, T) -> bool,
        out: &mut Vec<Range<u64>>,
    ) {
        let mut cursor = rows.start;
        for key in keys {
            if cursor >= rows.end {
                break;
            }
            cursor = ZoneGallop::partition_point_from(cursor, rows.end, |i| before(i, key));
            if cursor < rows.end && equal(cursor, key) {
                let lo = cursor;
                cursor = ZoneGallop::partition_point_from(lo + 1, rows.end, |i| equal(i, key));
                out.push(lo as u64..cursor as u64);
            }
        }
    }

    /// Return matching runs in the supplied row coordinates. Both the rows
    /// and the keys must be sorted in the requested order.
    #[inline]
    #[must_use]
    pub fn gallop_ord<T: Ord>(
        rows: Range<usize>,
        value: impl Fn(usize) -> T,
        keys: &[T],
        order: SortOrder,
    ) -> Vec<Range<u64>> {
        let mut runs = Vec::with_capacity(keys.len().min(rows.len()));
        Self::gallop(
            rows,
            keys,
            |i, k| order.cmp_ord(&value(i), k).is_lt(),
            |i, k| value(i) == *k,
            &mut runs,
        );
        runs
    }

    /// Float counterpart of [Self::gallop_ord], preserving SQL signed-zero
    /// equality and the selected NaN policy.
    #[inline]
    #[must_use]
    pub fn gallop_float(
        rows: Range<usize>,
        value: impl Fn(usize) -> f64,
        keys: &[f64],
        order: SortOrder,
    ) -> Vec<Range<u64>> {
        let mut runs = Vec::with_capacity(keys.len().min(rows.len()));
        Self::append_float_runs(rows, value, keys, order, &mut runs);
        runs
    }

    pub(in crate::kernel) fn append_float_runs(
        rows: Range<usize>,
        value: impl Fn(usize) -> f64,
        keys: &[f64],
        order: SortOrder,
        runs: &mut Vec<Range<u64>>,
    ) {
        Self::gallop(
            rows,
            keys.iter().copied().filter(|k| order.nan_eq || !k.is_nan()),
            |i, k| order.cmp_f64_order(value(i), k).is_lt(),
            |i, k| order.float_eq(value(i), k),
            runs,
        );
    }
}
