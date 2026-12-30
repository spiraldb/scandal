//! Compare unaligned little-endian values in their physical type.
use std::cmp::Ordering;

use vortex_array::dtype::NativePType;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use crate::plan::{CompareOperator, FloatOrder};
use vortex_buffer::{BitBuffer, BufferAllocatorRef};

/// Apply one comparison or the conjunction of two comparisons (a range).
/// Each bound has the value from the page on the left.
pub fn compare_plain<T: NativePType>(
    bytes: &[u8],
    first: (CompareOperator, T),
    second: Option<(CompareOperator, T)>,
    order: FloatOrder,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    let width = size_of::<T>();
    vortex_ensure!(
        bytes.len().is_multiple_of(width),
        "partial fixed-width value"
    );
    let cmp = match order {
        FloatOrder::TotalOrder
        | FloatOrder::ZerosEqual
        | FloatOrder::Canonical
        | FloatOrder::Ieee754 => |a: T, b: T| {
            if order == FloatOrder::Ieee754 && (a.is_nan() || b.is_nan()) {
                None
            } else if order == FloatOrder::Canonical && (a.is_nan() || b.is_nan()) {
                Some(a.is_nan().cmp(&b.is_nan()))
            } else if order != FloatOrder::TotalOrder && a == b {
                Some(Ordering::Equal)
            } else {
                Some(a.total_compare(b))
            }
        },
        _ => vortex_bail!("unsupported float order"),
    };
    let test = |value, (op, bound)| {
        let Some(ord) = cmp(value, bound) else {
            return op == CompareOperator::NotEq;
        };
        match op {
            CompareOperator::Eq => ord.is_eq(),
            CompareOperator::NotEq => ord.is_ne(),
            CompareOperator::Lt => ord.is_lt(),
            CompareOperator::Lte => ord.is_le(),
            CompareOperator::Gt => ord.is_gt(),
            CompareOperator::Gte => ord.is_ge(),
        }
    };
    Ok(BitBuffer::collect_bool_in(
        bytes.len() / width,
        |i| {
            let value = T::try_from_le_bytes(&bytes[i * width..(i + 1) * width])
                .expect("one complete native value");
            test(value, first) && second.is_none_or(|bound| test(value, bound))
        },
        alloc.clone(),
    ))
}
