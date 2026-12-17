//! Dense and validity-masked integer reductions. Callers choose the
//! accumulator width once per batch.

use vortex_mask::Mask;

// Both kernels avoid building a dense temporary or an index vector.
pub(crate) fn reduce<T: Copy, S: Copy + Default>(
    values: &[T],
    valid: &Mask,
    widen: impl Fn(T) -> S,
    add: impl Fn(S, S) -> S,
) -> Option<S> {
    match valid {
        Mask::AllFalse(_) => None,
        Mask::AllTrue(_) => Some(values.iter().copied().map(widen).fold(S::default(), add)),
        Mask::Values(mask) => {
            let mut sum = S::default();
            for (chunk, bits) in values
                .chunks(64)
                .zip(mask.bit_buffer().chunks().iter_padded())
            {
                for (i, &value) in chunk.iter().enumerate() {
                    sum = add(
                        sum,
                        if bits & (1 << i) != 0 {
                            widen(value)
                        } else {
                            S::default()
                        },
                    );
                }
            }
            Some(sum)
        }
    }
}

/// A sorted integer set misses a closed interval if its first possible
/// match is beyond the upper bound. Inverted statistics prove nothing.
pub(crate) fn misses_interval(keys: &[i128], min: i128, max: i128) -> bool {
    min <= max
        && keys
            .get(keys.partition_point(|&key| key < min))
            .is_none_or(|&key| key > max)
}
