//! `CompressedProbe`: direct sorted probing over compressed encodings (`R10`, `S8`).
//!
//! Handles explicit `SortOrder { direction, nulls, null_eq, nan_eq }`, null-only zones,
//! `ALP` patch exclusion + `±0.0` patch probing (`ALP` stores `-0.0` in patches and leaves dummy
//! fill values at patched slots!), `FoR` key clamping before subtraction (preventing integer
//! underflow), `Dict` / `RunEnd` / `BitPacked` direct encoded probing, and `FSST` sparse scalar
//! decode vs dense L1 `VarBinView` decode (since `FSST` symbol codes are NOT order-preserving).

#[cfg(any(feature = "probe", test))]
pub(crate) mod dynamic_key;
mod fsst;
mod key;
#[cfg(any(feature = "merge", test))]
pub(crate) mod list_rows;
mod numeric;
mod order;
mod primitive;
mod sparse;

#[cfg(test)]
mod tests;

use std::ops::Range;

use vortex_mask::Mask;

pub use self::fsst::{FsstChunk, FsstSymbolTable};
#[cfg(feature = "probe")]
pub(crate) use self::key::vbv_bytes;
pub use self::key::{KeyEncode, ProbeKey};
pub use self::numeric::{AlpExponents, AlpF64Chunk, ForI64Chunk};
pub use self::order::{NullsOrder, SortDirection, SortOrder, SortedNullSpan};
use crate::kernel::row_set::RowSet;

/// Pure synchronous compressed sorted probe kernels (`R10`).
#[derive(Copy, Clone, Debug, Default)]
pub struct CompressedProbe;

impl CompressedProbe {
    /// Probes a plain sorted slice `values` with monotonic `keys` (sorted in `order`).
    #[must_use]
    pub fn probe_plain_ord<T: Ord>(
        values: &[T],
        nulls: SortedNullSpan,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        RowSet::from_ranges(Self::ordered_matches(
            nulls,
            keys,
            has_null_key,
            order,
            |i| &values[i],
        ))
    }

    /// Search one value per run. The strictly increasing cumulative row ends
    /// map matching run boundaries back to rows without expanding the values.
    #[must_use]
    pub fn probe_run_end_ord<T: Ord>(
        run_ends: &[u64],
        run_values: &[T],
        valid_runs: Option<&Mask>,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        debug_assert_eq!(run_ends.len(), run_values.len());
        let nulls = SortedNullSpan {
            row_count: run_ends.len(),
            null_count: valid_runs.map_or(0, Mask::false_count),
        };
        let matches = Self::ordered_matches(nulls, keys, has_null_key, order, |i| &run_values[i]);
        let rows = run_ends.last().copied().unwrap_or_default();
        Self::expand_runs(run_ends, 0..rows, matches)
    }

    /// Probe rows sorted by logical value. Dictionary entries may repeat and
    /// appear in any order. The `dict_sorted_asc` hint is retained for API
    /// compatibility and ignored because only visited codes are decoded.
    #[must_use]
    pub fn probe_dict_ord<T: Ord>(
        codes: &[u32],
        nulls: SortedNullSpan,
        dict_values: &[T],
        _dict_sorted_asc: bool,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let keys = if dict_values.is_empty() { &[] } else { keys };
        RowSet::from_ranges(Self::ordered_matches(
            nulls,
            keys,
            has_null_key,
            order,
            |i| &dict_values[codes[i] as usize],
        ))
    }

    /// Search in the accessor's coordinates (rows or runs). Null positions
    /// never reach `value`, so their physical contents can be arbitrary.
    fn ordered_matches<'a, T: Ord + 'a>(
        nulls: SortedNullSpan,
        keys: &[T],
        has_null_key: bool,
        order: SortOrder,
        value: impl Fn(usize) -> &'a T,
    ) -> Vec<Range<u64>> {
        let (null, valid) = nulls.split_ranges(order.nulls);
        let include_null = has_null_key && order.null_eq && !null.is_empty();
        let null = null.start as u64..null.end as u64;
        let mut matches =
            Vec::with_capacity(keys.len().min(valid.len()) + usize::from(include_null));
        if include_null && order.nulls == NullsOrder::First {
            matches.push(null.clone());
        }
        Self::gallop(
            valid,
            keys,
            |i, key| order.cmp_ord(value(i), key).is_lt(),
            |i, key| value(i) == key,
            &mut matches,
        );
        if include_null && order.nulls == NullsOrder::Last {
            matches.push(null);
        }
        matches
    }

    /// Map matches in the runs overlapping `window` to window-relative rows.
    /// The first and last run can extend beyond the window on either side.
    pub(in crate::kernel) fn expand_runs<T: Copy + Into<u64>>(
        ends: &[T],
        window: Range<u64>,
        mut matches: Vec<Range<u64>>,
    ) -> RowSet {
        let boundary = |i: u64| {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "gallop emits usize slice boundaries"
            )]
            let run = i as usize;
            if run == 0 {
                0
            } else {
                ends[run - 1].into().min(window.end) - window.start
            }
        };
        for range in &mut matches {
            *range = boundary(range.start)..boundary(range.end);
        }
        RowSet::from_ranges(matches)
    }
}
