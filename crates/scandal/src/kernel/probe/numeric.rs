//! Probe ALP floating-point and bit-packed frame-of-reference integer chunks.

use std::cmp::Ordering;
use std::ops::Range;

use alp::{ALPFloat, Exponents};

use super::{CompressedProbe, SortDirection, SortOrder, SortedNullSpan};
use crate::kernel::gallop::ZoneGallop;
use crate::kernel::row_set::RowSet;

/// ALP power-of-ten exponent pair `(e, f)` where `encoded = round(v * 10^e * 10^-f)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct AlpExponents {
    pub e: u8,
    pub f: u8,
}

impl AlpExponents {
    /// Creates a new `AlpExponents { e, f }`.
    #[must_use]
    pub const fn new(e: u8, f: u8) -> Self {
        Self { e, f }
    }

    #[inline]
    const fn to_alp(self) -> Exponents {
        Exponents {
            e: self.e,
            f: self.f,
        }
    }

    /// Decodes a single `i64` back to `f64` using [`alp::decode_single`].
    #[must_use]
    #[inline]
    pub fn decode_f64(self, encoded: i64) -> f64 {
        if usize::from(self.e) >= f64::IF10.len() || usize::from(self.f) >= f64::F10.len() {
            return f64::NAN;
        }
        alp::decode_single::<f64>(encoded, self.to_alp())
    }

    /// Attempts to losslessly ALP-encode `value` via [`alp::encode_single`] (returning `None`
    /// when `value` is `-0.0`, `NaN`, out of `i64` range, or fails bit-exact roundtrip).
    #[must_use]
    #[inline]
    pub fn encode_f64_lossless(self, value: f64) -> Option<i64> {
        if !value.is_finite()
            || usize::from(self.e) >= f64::F10.len()
            || usize::from(self.f) >= f64::IF10.len()
        {
            return None;
        }
        let scaled = value * f64::F10[self.e as usize] * f64::IF10[self.f as usize];
        if !(i64::MIN as f64..(i64::MAX as f64)).contains(&scaled) {
            return None;
        }
        alp::encode_single::<f64>(value, self.to_alp())
    }

    /// Encodes a slice of `f64`s into `(encoded, patch_indices, patch_values)` using [`alp::encode`].
    #[must_use]
    pub fn encode_f64_slice(self, values: &[f64]) -> (Vec<i64>, Vec<u64>, Vec<f64>) {
        if usize::from(self.e) >= f64::F10.len() || usize::from(self.f) >= f64::IF10.len() {
            let patch_indices = (0..values.len() as u64).collect();
            return (vec![0; values.len()], patch_indices, values.to_vec());
        }
        let (_, encoded, patch_indices, patch_values, _) =
            alp::encode::<f64>(values, Some(self.to_alp()));
        (encoded, patch_indices, patch_values)
    }
}

/// Borrowed view of an ALP-encoded `f64` leaf chunk (`encoded: &[i64]` + exception patches).
#[derive(Copy, Clone, Debug)]
pub struct AlpF64Chunk<'a> {
    pub encoded: &'a [i64],
    pub exponents: AlpExponents,
    /// Sorted row indices (within `0..encoded.len()`) whose values were stored as patches.
    pub patch_indices: &'a [u64],
    /// Exact `f64` values corresponding 1-to-1 with `patch_indices` (e.g. `-0.0`, `NaN`, outliers).
    pub patch_values: &'a [f64],
    pub nulls: SortedNullSpan,
}

/// Borrowed view of a Frame-of-Reference (`FoR`) + unsigned delta / bit-packed integer chunk.
#[derive(Copy, Clone, Debug)]
pub struct ForI64Chunk<'a> {
    pub reference: i64,
    /// Bit width `0..=64` of each unsigned residual `u64` in `packed_words`.
    pub bit_width: u8,
    /// Packed little-endian residual words (`len` elements starting at bit 0).
    pub packed_words: &'a [u64],
    pub nulls: SortedNullSpan,
}

impl CompressedProbe {
    /// Probes an `ALP`-encoded `f64` chunk (`R10`):
    /// 1. Handles null-only / leading-or-trailing null spans cleanly.
    /// 2. Maps each probe `key` into its exact ALP integer range `[int_lo..int_hi)` (or skips
    ///    the encoded array when `key` does not round-trip losslessly and cannot equal any
    ///    `decode_single(i, exp)`).
    /// 3. **Excludes `patch_indices`** from encoded-integer matches (ALP leaves dummy fill values
    ///    at patched positions!).
    /// 4. **Always probes `patch_values`**, including on `+0.0` / `-0.0` (`ALP` encodes `+0.0` as
    ///    integer `0`, but `is_eq(-0.0, +0.0)` is bitwise `false` so `-0.0` lives in `patches`,
    ///    whereas SQL/IEEE `±0.0` equality requires matching BOTH `+0.0` in `encoded` AND `-0.0`
    ///    in `patches`!).
    #[must_use]
    pub fn probe_alp_f64(
        chunk: &AlpF64Chunk<'_>,
        keys: &[f64],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
        let mut base_runs: Vec<Range<u64>> = Vec::new();

        if has_null_key && order.null_eq && !null_range.is_empty() {
            base_runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return RowSet::from_ranges(base_runs);
        }

        // Valid non-patched positions in `encoded` are monotonic! However, patched slots hold
        // arbitrary dummy fill integers (typically the first valid integer in the 1024-value block),
        // which could break naive binary search if a probe lands on a patched index!
        // `valid_cmp_at(idx)` resolves the true logical float at `idx` in O(log P) only if needed,
        // or even faster: `decode_single(encoded[idx])` except at `patch_indices`.
        let float_at = |idx: usize| -> f64 {
            if let Ok(p_pos) = chunk.patch_indices.binary_search(&(idx as u64)) {
                chunk.patch_values[p_pos]
            } else {
                chunk.exponents.decode_f64(chunk.encoded[idx])
            }
        };

        Self::append_float_runs(valid_range, float_at, keys, order, &mut base_runs);
        RowSet::from_ranges(base_runs)
    }

    /// Fast direct integer-domain ALP probe for unpatched regions + patch fixup (`R10`).
    /// Uses `encode_f64_lossless` when `patch_indices` is empty (converting `-0.0` probe keys to
    /// `+0.0` so integer `0` matches cleanly in 100% `i64` domain when no `-0.0` patches exist!),
    /// falling back to `probe_alp_f64` when patches exist or `NaN` keys are probed.
    #[must_use]
    pub fn probe_alp_f64_fast(
        chunk: &AlpF64Chunk<'_>,
        keys: &[f64],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        if chunk.patch_indices.is_empty() && keys.iter().all(|k| k.is_finite()) {
            let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
            let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
            let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);
            if has_null_key && order.null_eq && !null_range.is_empty() {
                runs.push(null_range.start as u64..null_range.end as u64);
            }
            if valid_range.is_empty() || keys.is_empty() {
                return RowSet::from_ranges(runs);
            }
            let mut cursor = valid_range.start;
            for &raw_key in keys {
                if cursor >= valid_range.end {
                    break;
                }
                // Normalize `-0.0 -> +0.0` since `patch_indices` is empty (no `-0.0` patches exist,
                // and `+0.0` encodes losslessly to integer `0` while matching `-0.0` under IEEE `==`).
                let key = if raw_key == 0.0 { 0.0 } else { raw_key };
                if let Some(target_int) = chunk.exponents.encode_f64_lossless(key) {
                    let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                        order.cmp_ord(&chunk.encoded[idx], &target_int) == Ordering::Less
                    });
                    cursor = lo;
                    if lo < valid_range.end && chunk.encoded[lo] == target_int {
                        let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                            chunk.encoded[idx] == target_int
                        });
                        runs.push(lo as u64..hi as u64);
                        cursor = hi;
                    }
                } else {
                    // Key cannot equal any ALP-encoded value; advance cursor to insertion point.
                    cursor = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                        let decoded = chunk.exponents.decode_f64(chunk.encoded[idx]);
                        order.cmp_f64_order(decoded, key) == Ordering::Less
                    });
                }
            }
            return RowSet::from_ranges(runs);
        }

        Self::probe_alp_f64(chunk, keys, has_null_key, order)
    }

    /// Probes a Frame-of-Reference (`FoR`) + bit-packed chunk (`R10`):
    /// Clamps / range-checks every probe key against `[reference ..= reference + max_delta]`
    /// **before** subtracting `reference` so `key < reference` (e.g. `i64::MIN` against positive
    /// `reference`) NEVER underflows or wraps!
    #[must_use]
    pub fn probe_for_bitpacked_i64(
        chunk: &ForI64Chunk<'_>,
        keys: &[i64],
        has_null_key: bool,
        order: SortOrder,
    ) -> RowSet {
        let (null_range, valid_range) = chunk.nulls.split_ranges(order.nulls);
        let extra = usize::from(has_null_key && order.null_eq && !null_range.is_empty());
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(keys.len() + extra);

        if has_null_key && order.null_eq && !null_range.is_empty() {
            runs.push(null_range.start as u64..null_range.end as u64);
        }
        if valid_range.is_empty() || keys.is_empty() {
            return RowSet::from_ranges(runs);
        }

        let max_delta: u64 = match chunk.bit_width {
            0 => 0,
            64 => u64::MAX,
            bw if bw < 64 => (1u64 << bw) - 1,
            _ => u64::MAX,
        };

        let mut cursor = valid_range.start;
        for &key in keys {
            if cursor >= valid_range.end {
                break;
            }

            // Clamp / range-check BEFORE subtracting `chunk.reference` (`R10`)!
            if key < chunk.reference {
                match order.direction {
                    SortDirection::Ascending => {
                        // All valid values are >= reference > key; key cannot match and cursor stays!
                        continue;
                    }
                    SortDirection::Descending => {
                        // All remaining values in descending order were >= reference > key; done!
                        break;
                    }
                }
            }

            // Safe non-underflowing unsigned distance: `key >= chunk.reference`.
            let delta = key.abs_diff(chunk.reference);
            if delta > max_delta {
                match order.direction {
                    SortDirection::Ascending => {
                        // All valid values are <= reference + max_delta < key; exhausted!
                        break;
                    }
                    SortDirection::Descending => {
                        // Key is above the largest representable value; skip without advancing cursor!
                        continue;
                    }
                }
            }

            let lo = ZoneGallop::partition_point_from(cursor, valid_range.end, |idx| {
                let v = Self::unpack_u64_at(chunk.packed_words, chunk.bit_width, idx);
                order.cmp_ord(&v, &delta) == Ordering::Less
            });
            cursor = lo;
            if lo < valid_range.end
                && Self::unpack_u64_at(chunk.packed_words, chunk.bit_width, lo) == delta
            {
                let hi = ZoneGallop::partition_point_from(lo, valid_range.end, |idx| {
                    Self::unpack_u64_at(chunk.packed_words, chunk.bit_width, idx) == delta
                });
                runs.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }

        RowSet::from_ranges(runs)
    }

    #[inline]
    fn unpack_u64_at(words: &[u64], bit_width: u8, idx: usize) -> u64 {
        match bit_width {
            0 => 0,
            64 => words[idx],
            bw => {
                let bw_usize = bw as usize;
                let bit_offset = idx * bw_usize;
                let word_idx = bit_offset / 64;
                let bit_in_word = bit_offset % 64;
                let mask = (1u64 << bw_usize) - 1;
                let lo = words[word_idx] >> bit_in_word;
                if bit_in_word + bw_usize <= 64 {
                    lo & mask
                } else {
                    let hi_bits = words[word_idx + 1] << (64 - bit_in_word);
                    (lo | hi_bits) & mask
                }
            }
        }
    }
}
