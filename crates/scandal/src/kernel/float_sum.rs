//! Shared 16-lane interleaved `f64` sum kernel matching Vortex `sum_float_all` tree-reduction
//! order across scalar widened aggregates (`scan/agg/widen.rs`) and grouped sums (`scan/group_by/sums.rs`).

/// Lane width matching Vortex's `sum_float_all` interleaved float reduction.
pub(crate) const FLOAT_SUM_LANES: usize = 16;

/// Tree-reduces 16 interleaved `f64` accumulator lanes by halving the active lane width.
#[inline]
pub(crate) fn reduce_lanes_16(lanes: &mut [f64; FLOAT_SUM_LANES]) -> f64 {
    let mut width = FLOAT_SUM_LANES;
    while width > 1 {
        width /= 2;
        for i in 0..width {
            lanes[i] += lanes[i + width];
        }
    }
    lanes[0]
}

/// Sums `values` mapped to `f64` using 16 interleaved lanes (or sequential left-fold when
/// `values.len() < 16`), matching Vortex `sum_float_all` lane-reduction order.
#[inline]
pub(crate) fn sum_slice_as_f64<T: Copy>(values: &[T], to_f64: impl Fn(T) -> f64) -> f64 {
    if values.len() < FLOAT_SUM_LANES {
        let mut sum = 0.0_f64;
        for &v in values {
            sum += to_f64(v);
        }
        return sum;
    }
    let mut lanes = [0.0_f64; FLOAT_SUM_LANES];
    let (chunks, remainder) = values.as_chunks::<FLOAT_SUM_LANES>();
    for chunk in chunks {
        for (lane, &v) in lanes.iter_mut().zip(chunk.iter()) {
            *lane += to_f64(v);
        }
    }
    for (lane, &v) in lanes.iter_mut().zip(remainder.iter()) {
        *lane += to_f64(v);
    }
    reduce_lanes_16(&mut lanes)
}
