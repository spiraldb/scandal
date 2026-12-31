//! Compare unaligned little-endian values in their physical type.
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;
use std::cmp::Ordering;

use vortex_array::dtype::NativePType;
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
#[cfg(target_arch = "x86_64")]
use vortex_buffer::{BufferMut, collect_bool_words_avx2};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};

use scandal::plan::{CompareOperator, FloatOrder};

#[cfg(test)]
thread_local! {
    static EQUALITY: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Apply one comparison or the conjunction of two comparisons (a range).
/// Each bound has the value from the page on the left.
pub(crate) fn compare_plain<T: NativePType>(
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
    // Resolve the operator before packing the bits, so the compiler can
    // compare a vector of physical integers with one broadcast literal.
    if T::PTYPE.is_int() && second.is_none() {
        let bound = first.1;
        #[cfg(target_arch = "x86_64")]
        if matches!(first.0, CompareOperator::Eq | CompareOperator::NotEq)
            && matches!(width, 4 | 8)
            && is_x86_feature_detected!("avx2")
        {
            #[cfg(test)]
            EQUALITY.set(EQUALITY.get() + 1);
            // SAFETY: AVX2 is available and each integer is a full 32- or 64-bit lane.
            return Ok(unsafe { equality(bytes, bound, first.0 == CompareOperator::NotEq, alloc) });
        }
        macro_rules! test {
            ($method:ident) => {
                pack(bytes, alloc, |v: T| v.total_compare(bound).$method())
            };
        }
        return Ok(match first.0 {
            CompareOperator::Eq => pack(bytes, alloc, |v: T| v == bound),
            CompareOperator::NotEq => pack(bytes, alloc, |v: T| v != bound),
            CompareOperator::Lt => test!(is_lt),
            CompareOperator::Lte => test!(is_le),
            CompareOperator::Gt => test!(is_gt),
            CompareOperator::Gte => test!(is_ge),
        });
    }
    let zeros_equal = |a: T, b: T| {
        if a == b {
            Ordering::Equal
        } else {
            a.total_compare(b)
        }
    };
    let hits = match order {
        FloatOrder::TotalOrder => {
            collect(bytes, first, second, alloc, |a, b| Some(a.total_compare(b)))
        }
        FloatOrder::ZerosEqual => {
            collect(bytes, first, second, alloc, |a, b| Some(zeros_equal(a, b)))
        }
        FloatOrder::Canonical => collect(bytes, first, second, alloc, |a, b| {
            Some(if a.is_nan() || b.is_nan() {
                a.is_nan().cmp(&b.is_nan())
            } else {
                zeros_equal(a, b)
            })
        }),
        FloatOrder::Ieee754 => collect(bytes, first, second, alloc, |a, b| {
            (!a.is_nan() && !b.is_nan()).then(|| zeros_equal(a, b))
        }),
        _ => vortex_bail!("unsupported float order"),
    };
    Ok(hits)
}

// Extract one sign bit per lane directly. Packing through byte booleans
// would narrow each comparison result and then shuffle it into lane order.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn equality<T: NativePType>(
    bytes: &[u8],
    bound: T,
    invert: bool,
    alloc: &BufferAllocatorRef,
) -> BitBuffer {
    let width = size_of::<T>();
    let len = bytes.len() / width;
    let mut out = BufferMut::<u8>::with_capacity_in(len.div_ceil(8), alloc.clone());
    let mut groups = bytes.chunks_exact(8 * width);
    let ptr = std::ptr::from_ref(&bound);
    // SAFETY: T is a physical integer. Each group holds eight lanes,
    // so the second vector load is needed only for 64-bit integers.
    unsafe {
        let mask = if invert { u8::MAX } else { 0 };
        if width == 8 {
            let literal = _mm256_set1_epi64x(ptr.cast::<i64>().read_unaligned());
            let compare = |p| {
                let eq = _mm256_cmpeq_epi64(_mm256_loadu_si256(p), literal);
                _mm256_movemask_pd(_mm256_castsi256_pd(eq)).to_le_bytes()[0]
            };
            for group in groups.by_ref() {
                let p = group.as_ptr().cast::<__m256i>();
                out.push((compare(p) | (compare(p.add(1)) << 4)) ^ mask);
            }
        } else {
            let literal = _mm256_set1_epi32(ptr.cast::<i32>().read_unaligned());
            for group in groups.by_ref() {
                let eq = _mm256_cmpeq_epi32(_mm256_loadu_si256(group.as_ptr().cast()), literal);
                out.push(_mm256_movemask_ps(_mm256_castsi256_ps(eq)).to_le_bytes()[0] ^ mask);
            }
        }
    }
    if !groups.remainder().is_empty() {
        let mut last = 0;
        for (i, value) in groups.remainder().chunks_exact(width).enumerate() {
            // SAFETY: the last group still contains only complete integers.
            let v = unsafe { value.as_ptr().cast::<T>().read_unaligned() };
            last |= u8::from((v == bound) ^ invert) << i;
        }
        out.push(last);
    }
    BitBuffer::new(out.freeze(), len)
}

fn collect<T: NativePType>(
    bytes: &[u8],
    first: (CompareOperator, T),
    second: Option<(CompareOperator, T)>,
    alloc: &BufferAllocatorRef,
    cmp: impl Fn(T, T) -> Option<Ordering>,
) -> BitBuffer {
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
    pack(bytes, alloc, |value| {
        test(value, first) && second.is_none_or(|bound| test(value, bound))
    })
}

fn pack<T: NativePType>(
    bytes: &[u8],
    alloc: &BufferAllocatorRef,
    test: impl Fn(T) -> bool,
) -> BitBuffer {
    let width = size_of::<T>();
    let len = bytes.len() / width;
    let compare = |i: usize| {
        // SAFETY: each index names one complete word. NativePType is
        // sealed to integers and floats, for which all bits are valid.
        #[cfg(target_endian = "little")]
        let value = unsafe { bytes.as_ptr().cast::<T>().add(i).read_unaligned() };
        #[cfg(target_endian = "big")]
        let value = T::try_from_le_bytes(&bytes[i * width..(i + 1) * width])
            .expect("one complete native value");
        test(value)
    };
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        let mut words = BufferMut::<u64>::zeroed_in(len.div_ceil(64), alloc.clone());
        // SAFETY: AVX2 is available and the output holds every packed word.
        unsafe { collect_bool_words_avx2(&mut words, len, compare) };
        let mut bytes = words.into_byte_buffer();
        bytes.truncate(len.div_ceil(8));
        return BitBuffer::new(bytes.freeze(), len);
    }
    BitBuffer::collect_bool_in(len, compare, alloc.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use scandal::ArrayExprExt;
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
    use vortex_array::scalar_fn::builtin::operators::CompareMode;
    use vortex_array::scalar_fn::builtin::operators::CompareOperator::{
        Eq, Gt, Gte, Lt, Lte, NotEq,
    };
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_expr::{col, compare_with_mode, lit};
    use vortex_mask::Mask;

    #[test]
    fn unaligned_ranges() -> VortexResult<()> {
        let alloc = BufferAllocatorRef::static_ref();
        macro_rules! check {
            ($t:ty) => {{
                let values = [<$t>::MIN, 0, 1, 2, <$t>::MAX];
                let mut bytes = vec![42];
                bytes.extend(
                    values
                        .iter()
                        .cycle()
                        .take(257)
                        .flat_map(|v| v.to_le_bytes()),
                );
                for n in [0, 63, 64, 65, 255, 256, 257] {
                    let slice = &bytes[1..1 + n * size_of::<$t>()];
                    for op in [Eq, NotEq, Lt, Lte, Gt, Gte] {
                        let got = compare_plain(
                            slice,
                            (op, 1),
                            Some((Lt, <$t>::MAX)),
                            FloatOrder::TotalOrder,
                            alloc,
                        )?;
                        let pred = op.to_predicate::<$t>();
                        EQUALITY.set(0);
                        let single = compare_plain(
                            slice,
                            (op, 1 as $t),
                            None,
                            FloatOrder::TotalOrder,
                            alloc,
                        )?;
                        #[cfg(target_arch = "x86_64")]
                        assert_eq!(
                            EQUALITY.take() == 1,
                            matches!(op, Eq | NotEq)
                                && size_of::<$t>() >= 4
                                && is_x86_feature_detected!("avx2")
                        );
                        assert!(
                            single.iter().eq(values
                                .into_iter()
                                .cycle()
                                .take(n)
                                .map(|v| pred(v, 1)))
                        );
                        assert!(
                            got.iter().eq(values
                                .into_iter()
                                .cycle()
                                .take(n)
                                .map(|v| pred(v, 1) && v < <$t>::MAX))
                        );
                    }
                }
            }};
        }
        check!(i8);
        check!(u8);
        check!(i16);
        check!(u16);
        check!(i32);
        check!(u32);
        check!(i64);
        check!(u64);
        assert!(compare_plain(&[0; 7], (Eq, 1i64), None, FloatOrder::TotalOrder, alloc).is_err());
        Ok(())
    }

    #[test]
    fn float_orders_match_vortex() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
        macro_rules! check {
            ($t:ty) => {{
                let values = [
                    -<$t>::NAN,
                    -<$t>::INFINITY,
                    -1.,
                    -0.,
                    0.,
                    1.,
                    <$t>::INFINITY,
                    <$t>::NAN,
                    <$t>::from_bits(<$t>::NAN.to_bits() + 1),
                ];
                let mut bytes = vec![0; 3];
                bytes.extend(values.iter().flat_map(|v| v.to_le_bytes()));
                let rows = StructArray::from_fields(&[(
                    "x",
                    PrimitiveArray::from_iter(values).into_array(),
                )])?
                .into_array();
                for order in [
                    FloatOrder::TotalOrder,
                    FloatOrder::Ieee754,
                    FloatOrder::ZerosEqual,
                    FloatOrder::Canonical,
                ] {
                    for op in [Eq, NotEq, Lt, Lte, Gt, Gte] {
                        for bound in values {
                            let expr = compare_with_mode(
                                op,
                                CompareMode::new(order),
                                col("x"),
                                lit(bound),
                            )
                            .bind(rows.dtype())?;
                            let want = rows
                                .clone()
                                .apply_bound(&expr)?
                                .execute::<BoolArray>(&mut ctx)?
                                .to_mask_fill_null_false(&mut ctx)?;
                            let got = compare_plain(
                                &bytes[3..],
                                (op, bound),
                                None,
                                order,
                                ctx.allocator(),
                            )?;
                            assert_eq!(Mask::from_buffer(got), want, "{op:?} {order:?} {bound}");
                        }
                    }
                }
            }};
        }
        check!(f32);
        check!(f64);
        Ok(())
    }
}
