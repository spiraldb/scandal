//! Parameterized pushdown aggregate accumulators (`R13`):
//! `SUM`, `MIN`/`MAX`, `FIRST`/`LAST`, `GROUP BY`, and `Dict` `D`-histogram.

use rustc_hash::FxHashMap;
use vortex_array::scalar::Scalar;

use crate::compile::{AggFloatOrder, SumEmpty, SumNanPolicy, SumOverflow};

/// Result of finalizing an integer `SumAccumulator`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumResult {
    Value(i128),
    Null,
    Overflow,
}

/// Parameterized `SUM` accumulator (`i64` / `i128` width, overflow, empty, and NaN policy).
#[derive(Clone, Debug)]
pub struct SumAccumulator {
    overflow: SumOverflow,
    empty: SumEmpty,
    nan_policy: SumNanPolicy,
    is_i64_width: bool,
    count: u64,
    sum_i64: i128,
    sum_f64: f64,
    has_nan: bool,
    overflowed: bool,
}

impl SumAccumulator {
    /// Creates a new `SumAccumulator`.
    #[must_use]
    pub fn new(
        overflow: SumOverflow,
        empty: SumEmpty,
        nan_policy: SumNanPolicy,
        is_i64_width: bool,
    ) -> Self {
        Self {
            overflow,
            empty,
            nan_policy,
            is_i64_width,
            count: 0,
            sum_i64: 0,
            sum_f64: 0.0,
            has_nan: false,
            overflowed: false,
        }
    }

    /// Accumulates a non-null `i64` value.
    pub fn push_i64(&mut self, v: i64) {
        self.count += 1;
        let next = self.sum_i64.checked_add(i128::from(v));
        match self.overflow {
            SumOverflow::Checked => {
                let Some(val) = next else {
                    self.overflowed = true;
                    return;
                };
                if self.is_i64_width && (val < i128::from(i64::MIN) || val > i128::from(i64::MAX)) {
                    self.overflowed = true;
                } else {
                    self.sum_i64 = val;
                }
            }
            SumOverflow::Wrapping => {
                if self.is_i64_width {
                    let cur = i64::try_from(self.sum_i64).unwrap_or(0);
                    self.sum_i64 = i128::from(cur.wrapping_add(v));
                } else {
                    self.sum_i64 = self.sum_i64.wrapping_add(i128::from(v));
                }
            }
            SumOverflow::Saturating => {
                if self.is_i64_width {
                    let cur = i64::try_from(self.sum_i64).unwrap_or(0);
                    self.sum_i64 = i128::from(cur.saturating_add(v));
                } else {
                    self.sum_i64 = self.sum_i64.saturating_add(i128::from(v));
                }
            }
        }
    }

    /// Accumulates a non-null `f64` value.
    pub fn push_f64(&mut self, v: f64) {
        if v.is_nan() {
            match self.nan_policy {
                SumNanPolicy::Propagate => {
                    self.has_nan = true;
                    self.count += 1;
                }
                SumNanPolicy::Skip => {}
            }
            return;
        }
        self.count += 1;
        self.sum_f64 += v;
    }

    /// Merges another `SumAccumulator` into `self`.
    pub fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.has_nan |= other.has_nan;
        self.overflowed |= other.overflowed;
        self.sum_f64 += other.sum_f64;
        if !self.overflowed {
            match self.overflow {
                SumOverflow::Checked => {
                    if let Some(val) = self.sum_i64.checked_add(other.sum_i64) {
                        if self.is_i64_width
                            && (val < i128::from(i64::MIN) || val > i128::from(i64::MAX))
                        {
                            self.overflowed = true;
                        } else {
                            self.sum_i64 = val;
                        }
                    } else {
                        self.overflowed = true;
                    }
                }
                SumOverflow::Wrapping => {
                    if self.is_i64_width {
                        let a = i64::try_from(self.sum_i64).unwrap_or(0);
                        let b = i64::try_from(other.sum_i64).unwrap_or(0);
                        self.sum_i64 = i128::from(a.wrapping_add(b));
                    } else {
                        self.sum_i64 = self.sum_i64.wrapping_add(other.sum_i64);
                    }
                }
                SumOverflow::Saturating => {
                    if self.is_i64_width {
                        let a = i64::try_from(self.sum_i64).unwrap_or(0);
                        let b = i64::try_from(other.sum_i64).unwrap_or(0);
                        self.sum_i64 = i128::from(a.saturating_add(b));
                    } else {
                        self.sum_i64 = self.sum_i64.saturating_add(other.sum_i64);
                    }
                }
            }
        }
    }

    /// Finalizes `i64`/`i128` sum.
    #[must_use]
    pub fn finish_i64(&self) -> SumResult {
        if self.overflowed {
            return SumResult::Overflow;
        }
        if self.count == 0 {
            match self.empty {
                SumEmpty::Null => SumResult::Null,
                SumEmpty::Zero => SumResult::Value(0),
            }
        } else {
            SumResult::Value(self.sum_i64)
        }
    }

    /// Finalizes `f64` sum.
    #[must_use]
    pub fn finish_f64(&self) -> Option<f64> {
        if self.has_nan {
            return Some(f64::NAN);
        }
        if self.count == 0 {
            match self.empty {
                SumEmpty::Null => None,
                SumEmpty::Zero => Some(0.0),
            }
        } else {
            Some(self.sum_f64)
        }
    }
}

/// Parameterized `MIN`/`MAX` accumulator with `AggFloatOrder`.
#[derive(Clone, Debug)]
pub struct MinMaxAccumulator {
    is_min: bool,
    order: AggFloatOrder,
    best: Option<f64>,
}

impl MinMaxAccumulator {
    /// Creates a new `MinMaxAccumulator`.
    #[must_use]
    pub fn new(is_min: bool, order: AggFloatOrder) -> Self {
        Self {
            is_min,
            order,
            best: None,
        }
    }

    /// Pushes a non-null `f64` value.
    pub fn push_f64(&mut self, v: f64) {
        if v.is_nan() && self.order == AggFloatOrder::SkipNaN {
            return;
        }
        self.best = Some(match self.best {
            None => v,
            Some(cur) => {
                let ord = match self.order {
                    AggFloatOrder::TotalOrderNaNHigh => v.total_cmp(&cur),
                    AggFloatOrder::SkipNaN => {
                        v.partial_cmp(&cur).unwrap_or(std::cmp::Ordering::Equal)
                    }
                };
                let take_new = if self.is_min {
                    ord == std::cmp::Ordering::Less
                } else {
                    ord == std::cmp::Ordering::Greater
                };
                if take_new { v } else { cur }
            }
        });
    }

    /// Merges another `MinMaxAccumulator` into `self`.
    pub fn merge(&mut self, other: &Self) {
        if let Some(v) = other.best {
            self.push_f64(v);
        }
    }

    /// Returns the accumulated extremal value.
    #[must_use]
    pub fn finish(&self) -> Option<f64> {
        self.best
    }
}

/// `FIRST`/`LAST` accumulator tracking `(row_ordinal, Scalar)`.
#[derive(Clone, Debug)]
pub struct FirstLastAccumulator {
    is_first: bool,
    best: Option<(u64, Scalar)>,
}

impl FirstLastAccumulator {
    /// Creates a new `FirstLastAccumulator`.
    #[must_use]
    pub fn new(is_first: bool) -> Self {
        Self {
            is_first,
            best: None,
        }
    }

    /// Pushes `(row_ordinal, val)`.
    pub fn push(&mut self, row_ordinal: u64, val: Scalar) {
        let replace = match &self.best {
            None => true,
            Some((best_ord, _)) => {
                if self.is_first {
                    row_ordinal < *best_ord
                } else {
                    row_ordinal > *best_ord
                }
            }
        };
        if replace {
            self.best = Some((row_ordinal, val));
        }
    }

    /// Merges another `FirstLastAccumulator` into `self`.
    pub fn merge(&mut self, other: Self) {
        if let Some((ord, val)) = other.best {
            self.push(ord, val);
        }
    }

    /// Returns the winning `(row_ordinal, Scalar)`.
    #[must_use]
    pub fn finish(self) -> Option<(u64, Scalar)> {
        self.best
    }
}

/// `GROUP BY` key normalizer (`-0.0 -> +0.0`, canonical NaN, and explicit `null_code`).
#[derive(Debug, Default)]
pub struct GroupByKeyNormalizer;

impl GroupByKeyNormalizer {
    /// Normalizes `f64` bits for `GROUP BY` hashing (`-0.0 -> +0.0`, all NaN payloads -> canonical NaN).
    #[must_use]
    pub fn normalize_f64_bits(v: f64) -> u64 {
        if v.is_nan() {
            f64::NAN.to_bits()
        } else if v == 0.0 {
            0.0_f64.to_bits()
        } else {
            v.to_bits()
        }
    }
}

/// `D`-sized code histogram for `Plan::Dict` `SUM` / `GROUP BY` pushdown.
#[derive(Clone, Debug)]
pub struct DictHistogram {
    counts: Vec<u64>,
    null_count: u64,
}

impl DictHistogram {
    /// Creates a histogram for `dict_len` dictionary entries plus an explicit `null_code` slot.
    #[must_use]
    pub fn new(dict_len: usize) -> Self {
        Self {
            counts: vec![0; dict_len],
            null_count: 0,
        }
    }

    /// Records a dictionary code (or `None` for null).
    pub fn record(&mut self, code: Option<usize>) {
        match code {
            Some(idx) if idx < self.counts.len() => self.counts[idx] += 1,
            Some(_) => {}
            None => self.null_count += 1,
        }
    }

    /// Returns the per-code counts.
    #[must_use]
    pub fn counts(&self) -> &[u64] {
        &self.counts
    }

    /// Returns the null count.
    #[must_use]
    pub fn null_count(&self) -> u64 {
        self.null_count
    }

    /// Folds into a `FxHashMap<usize, u64>` of non-zero codes.
    #[must_use]
    pub fn non_zero_map(&self) -> FxHashMap<usize, u64> {
        self.counts
            .iter()
            .enumerate()
            .filter(|&(_, &c)| c > 0)
            .map(|(i, &c)| (i, c))
            .collect()
    }
}
