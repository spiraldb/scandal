//! Each input row is its own group. Construct columns directly, retaining
//! original buffers for identity operations.
use super::*;
use vortex_array::buffer::BufferHandle;
use vortex_array::match_each_signed_integer_ptype;

fn counts(alloc: &BufferAllocatorRef, valid: &Mask) -> ArrayRef {
    if valid.all_true() || valid.all_false() {
        ConstantArray::new(Scalar::from(u64::from(valid.all_true())), valid.len()).into_array()
    } else {
        output::primitive(alloc, valid.iter().map(u64::from)).into_array()
    }
}

fn empty(alloc: &BufferAllocatorRef, valid: &Mask) -> ArrayRef {
    if valid.all_true() || valid.all_false() {
        ConstantArray::new(Scalar::from(valid.all_false()), valid.len()).into_array()
    } else {
        output::booleans(
            alloc,
            valid.iter().map(|v| Some(!v)),
            Nullability::NonNullable,
        )
        .into_array()
    }
}
pub(in crate::kernel::group_by) fn singleton_sum(
    kind: SumKind,
    input: ArrayRef,
    out: &DType,
    widen_to_f64: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = input.len();
    if input.dtype().is_decimal() {
        let dec = input.execute::<DecimalArray>(ctx)?;
        return singleton_sum_decimal(kind, &dec, out, ctx);
    }
    let prim = input.execute::<PrimitiveArray>(ctx)?;
    let valid = prim.validity()?.execute_mask(n, ctx)?;

    match kind {
        SumKind::Nullable { skip_nans } => {
            // Adding to the host's positive zero changes only negative zero.
            // Keep the original buffer when every value already has its sum.
            if !skip_nans
                && prim.ptype() == PType::F64
                && !prim.as_slice::<f64>().iter().fold(false, |found, v| {
                    found | (v.to_bits() == (-0.0f64).to_bits())
                })
            {
                return prim.into_array().cast(out.clone());
            }
            if prim.dtype().is_float() {
                let values =
                    singleton_sum_v2_f64(ctx.allocator(), &prim, &valid, widen_to_f64, skip_nans)?;
                return values.mask(prim.validity()?.to_array(n));
            }
            prim.into_array().cast(out.clone())
        }
        SumKind::Wide => {
            let decimal = out
                .as_decimal_opt()
                .ok_or_else(|| vortex_err!("expected wide decimal"))?;
            let validity = match prim.validity()? {
                Validity::NonNullable => Validity::AllValid,
                v => v,
            };
            // Only signed inputs have a wide sum.
            match_each_signed_integer_ptype!(prim.ptype(), |T| {
                narrow::wide_decimal(
                    ctx.allocator(),
                    prim.as_slice::<T>().iter().copied(),
                    *decimal,
                    validity,
                )
            })
        }
        SumKind::Legacy { .. } | SumKind::Mean { .. } | SumKind::SumV2 { .. } => {
            let (skip_sum, skip_count) = Slots::float_nan_flags(kind);
            let floating = prim.dtype().is_float();
            let sum = if widen_to_f64 || floating {
                singleton_sum_v2_f64(ctx.allocator(), &prim, &valid, widen_to_f64, skip_sum)?
            } else {
                singleton_sum_int(ctx.allocator(), &prim, &valid)?
            };
            if matches!(kind, SumKind::Legacy { .. }) {
                return sum.cast(out.clone());
            }
            if matches!(kind, SumKind::SumV2 { .. }) {
                return SumKind::v2(
                    sum,
                    ConstantArray::new(Scalar::from(false), n).into_array(),
                    empty(ctx.allocator(), &valid),
                );
            }
            let count = if floating && skip_count {
                macro_rules! count {
                    ($t:ty) => {
                        output::primitive(
                            ctx.allocator(),
                            prim.as_slice::<$t>()
                                .iter()
                                .enumerate()
                                .map(|(i, x)| u64::from(valid.value(i) && !x.is_nan())),
                        )
                        .into_array()
                    };
                }
                match prim.ptype() {
                    PType::F32 => count!(f32),
                    PType::F64 => count!(f64),
                    other => vortex_bail!("unsupported float mean input {other}"),
                }
            } else {
                counts(ctx.allocator(), &valid)
            };
            let sum = sum.cast(sum.dtype().as_nullable())?;
            SumKind::mean(sum, count)
        }
    }
}

fn singleton_sum_v2_f64(
    alloc: &BufferAllocatorRef,
    prim: &PrimitiveArray,
    valid: &Mask,
    widen_to_f64: bool,
    skip_nans: bool,
) -> VortexResult<ArrayRef> {
    let n = prim.len();
    if valid.all_false() {
        return Ok(ConstantArray::new(Scalar::from(0.0_f64), n).into_array());
    }
    if widen_to_f64 {
        return match_each_integer_ptype!(prim.ptype(), |T| {
            let slice = prim.as_slice::<T>();
            let all_valid = valid.all_true();
            let mut sums = alloc.with_capacity::<f64>(n);
            for (row, &v) in slice.iter().enumerate() {
                sums.push(if all_valid || valid.value(row) {
                    v as f64
                } else {
                    0.0
                });
            }
            Ok(PrimitiveArray::new(sums.freeze(), Validity::NonNullable).into_array())
        });
    }
    macro_rules! build_float_sum {
        ($t:ty, $to_f64:expr) => {{
            let slice = prim.as_slice::<$t>();
            let all_valid = valid.all_true();
            let mut sums = alloc.with_capacity::<f64>(n);
            for (row, &v) in slice.iter().enumerate() {
                if all_valid || valid.value(row) {
                    let x = $to_f64(v);
                    sums.push(if skip_nans && x.is_nan() {
                        0.0
                    } else {
                        0.0 + x
                    });
                } else {
                    sums.push(0.0);
                }
            }
            Ok(PrimitiveArray::new(sums.freeze(), Validity::NonNullable).into_array())
        }};
    }
    match prim.ptype() {
        PType::F32 => build_float_sum!(f32, f64::from),
        PType::F64 => build_float_sum!(f64, |v: f64| v),
        other => vortex_bail!("unsupported float singleton sum input {other}"),
    }
}

fn singleton_sum_int(
    alloc: &BufferAllocatorRef,
    prim: &PrimitiveArray,
    valid: &Mask,
) -> VortexResult<ArrayRef> {
    let n = prim.len();
    macro_rules! build_int_sum {
        ($t:ty, $s:ty) => {{
            if valid.all_false() {
                return Ok(ConstantArray::new(Scalar::from(0 as $s), n).into_array());
            }
            if valid.all_true() && prim.ptype() == <$s as NativePType>::PTYPE {
                return Ok(PrimitiveArray::new(
                    prim.clone().into_buffer::<$s>(),
                    Validity::NonNullable,
                )
                .into_array());
            }
            let slice = prim.as_slice::<$t>();
            let all_valid = valid.all_true();
            let mut sums = alloc.with_capacity::<$s>(n);
            for (row, &v) in slice.iter().enumerate() {
                sums.push(if all_valid || valid.value(row) {
                    <$s as From<$t>>::from(v)
                } else {
                    0 as $s
                });
            }
            Ok(PrimitiveArray::new(sums.freeze(), Validity::NonNullable).into_array())
        }};
    }
    match prim.ptype() {
        PType::I8 => build_int_sum!(i8, i64),
        PType::I16 => build_int_sum!(i16, i64),
        PType::I32 => build_int_sum!(i32, i64),
        PType::I64 => build_int_sum!(i64, i64),
        PType::U8 => build_int_sum!(u8, u64),
        PType::U16 => build_int_sum!(u16, u64),
        PType::U32 => build_int_sum!(u32, u64),
        PType::U64 => build_int_sum!(u64, u64),
        other => vortex_bail!("unsupported integer singleton sum input {other}"),
    }
}

fn singleton_sum_decimal(
    kind: SumKind,
    dec: &DecimalArray,
    out: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = dec.len();
    let out_dec = decimal_sum_out_dtype(out)?;
    let valid = dec.validity()?.execute_mask(n, ctx)?;

    if matches!(kind, SumKind::Nullable { .. }) {
        return dec.clone().into_array().cast(out.clone());
    }
    // SUM and the sum component of Mean widen without rescaling. A valid
    // coefficient fits by construction. Null inputs add zero.
    if dec.decimal_dtype().precision() > out_dec.precision()
        || dec.decimal_dtype().scale() != out_dec.scale()
    {
        vortex_bail!("invalid decimal aggregate width")
    }
    let sql = matches!(kind, SumKind::SumV2 { .. });
    let validity = if sql {
        Validity::NonNullable
    } else {
        Validity::AllValid
    };
    let width = out_dec.canonical_values_type();
    let buffer = if valid.all_true() && dec.values_type() == width {
        dec.buffer_handle().clone()
    } else {
        let all = valid.all_true();
        match_each_decimal_value_type!(dec.values_type(), |T| {
            let input = dec.buffer::<T>();
            match_each_decimal_value_type!(width, |I| {
                let mut sums = ctx.allocator().with_capacity::<I>(n);
                for (row, &value) in input.iter().enumerate() {
                    sums.push(if all || valid.value(row) {
                        <I as vortex_array::dtype::BigCast>::from(value)
                            .ok_or_else(|| vortex_err!("decimal sum overflow"))?
                    } else {
                        I::default()
                    });
                }
                BufferHandle::new_host(sums.freeze().into_byte_buffer())
            })
        })
    };
    let sum = DecimalArray::try_new_handle_from_trusted_values(buffer, width, out_dec, validity)?
        .into_array();
    if sql {
        SumKind::v2(
            sum,
            ConstantArray::new(Scalar::from(false), n).into_array(),
            empty(ctx.allocator(), &valid),
        )
    } else if matches!(kind, SumKind::Legacy { .. }) {
        Ok(sum)
    } else {
        SumKind::mean(sum, counts(ctx.allocator(), &valid))
    }
}
