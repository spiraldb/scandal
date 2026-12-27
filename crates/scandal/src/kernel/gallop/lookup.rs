//! Intersect two sorted streams. Key ordinals run in row order, including
//! for descending input. On equality consume rows, so ties are never lost.
use std::cmp::Ordering;
use vortex_buffer::BitBufferMut;
use vortex_mask::Mask;

use super::ZoneGallop;

/// Intersect a validated integer progression with ascending distinct keys.
/// Endpoints and differences of any two machine integers fit in i128.
pub fn sequence_mask<T: Copy + Into<i128>>(base: i128, step: i128, len: usize, keys: &[T]) -> Mask {
    if len == 0 {
        return Mask::new_false(0);
    }
    let last = base + step * (len - 1) as i128;
    let lo = keys.partition_point(|&x| x.into() < base.min(last));
    let hi = keys.partition_point(|&x| x.into() <= base.max(last));
    if lo == hi {
        return Mask::new_false(len);
    }
    if step == 0 {
        return Mask::new_true(len);
    }
    // All differences within one integer column fit in u64, even
    // from i64::MIN to i64::MAX. Emit directly in either direction.
    let stride = step.unsigned_abs() as u64;
    let mut bits = BitBufferMut::new_unset(len);
    for &key in &keys[lo..hi] {
        let distance = base.abs_diff(key.into()) as u64;
        if distance.is_multiple_of(stride) {
            bits.set((distance / stride) as usize);
        }
    }
    Mask::from_buffer(bits.freeze())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Walk {
    Merge,
    Gallop,
}

impl Walk {
    /// Comparison work for a merge, or for doubling then bisecting
    /// the average gap. The caller measures the cost per unit.
    #[must_use]
    pub fn work(self, rows: usize, keys: usize) -> f64 {
        let (r, k) = (rows as f64, keys.max(1) as f64);
        match self {
            Self::Merge => r + k,
            Self::Gallop => k * (1. + 2. * (1. + r / k).log2()),
        }
    }

    /// `compare(row, key)` compares in physical order.
    pub fn hits(
        self,
        rows: usize,
        keys: usize,
        mut compare: impl FnMut(usize, usize) -> Ordering,
        mut emit: impl FnMut(usize),
    ) {
        let (mut i, mut j) = (0, 0);
        while i < rows && j < keys {
            match compare(i, j) {
                Ordering::Equal => {
                    emit(i);
                    i += 1;
                }
                Ordering::Less => {
                    i += 1;
                    if self == Self::Gallop {
                        i = ZoneGallop::partition_point_from(i, rows, |x| compare(x, j).is_lt());
                    }
                }
                Ordering::Greater => {
                    j += 1;
                    if self == Self::Gallop {
                        j = ZoneGallop::partition_point_from(j, keys, |x| compare(i, x).is_gt());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gaps_and_ties_in_both_directions() {
        for n in [0, 1, 31, 1024, 65_537] {
            let mut rows: Vec<_> = (0..n).map(|i| (i / 7) * 3).collect();
            for descending in [false, true] {
                if descending {
                    rows.reverse()
                }
                for step in [1, 2, 1000, 100_000] {
                    let mut keys: Vec<_> = (0..n).step_by(step).map(|i| (i / 2) * 2).collect();
                    let expected: Vec<_> = rows
                        .iter()
                        .enumerate()
                        .filter_map(|(i, x)| keys.binary_search(x).is_ok().then_some(i))
                        .collect();
                    if descending {
                        keys.reverse()
                    }
                    for walk in [Walk::Merge, Walk::Gallop] {
                        let mut got = vec![];
                        walk.hits(
                            rows.len(),
                            keys.len(),
                            |i, j| {
                                let order = rows[i].cmp(&keys[j]);
                                if descending { order.reverse() } else { order }
                            },
                            |i| got.push(i),
                        );
                        assert_eq!(got, expected);
                    }
                }
            }
        }
    }
}
