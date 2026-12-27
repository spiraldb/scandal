//! One pass over the rows, emitting mergeable partials in active-slot order.

use super::*;
use crate::kernel::float_sum::{FLOAT_SUM_LANES, reduce_lanes_16};
use crate::plan::{IntegerSum, SumWidth};
use vortex_array::aggregate_fn::combined::Combined;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::{BoolArray, DecimalArray};
use vortex_array::dtype::{
    DecimalDType, DecimalType, NativeDecimalType, NativePType, Nullability, i256,
};
use vortex_array::match_each_decimal_value_type;
use vortex_buffer::BufferMut;
use vortex_mask::Mask;

trait DecimalAdd: NativeDecimalType {
    fn checked_add_dec(self, rhs: Self) -> Option<Self>;
}

macro_rules! impl_decimal_add {
    ($($t:ty),+ $(,)?) => {
        $(
            impl DecimalAdd for $t {
                #[inline]
                fn checked_add_dec(self, rhs: Self) -> Option<Self> {
                    self.checked_add(rhs)
                }
            }
        )+
    };
}

impl_decimal_add!(i8, i16, i32, i64, i128);

impl DecimalAdd for i256 {
    #[inline]
    fn checked_add_dec(self, rhs: Self) -> Option<Self> {
        let sum = self.wrapping_add(rhs);
        let zero = Self::default();
        if (self < zero) == (rhs < zero) && (sum < zero) != (self < zero) {
            None
        } else {
            Some(sum)
        }
    }
}

pub(super) fn decimal_sum_out_dtype(out: &DType) -> VortexResult<DecimalDType> {
    if let Some(&dt) = out.as_decimal_opt() {
        return Ok(dt);
    }
    out.as_struct_fields_opt()
        .and_then(|sf| sf.field("sum"))
        .and_then(|dt| dt.as_decimal_opt().copied())
        .ok_or_else(|| vortex_err!("expected decimal sum field in partial dtype {out}"))
}

#[inline]
fn decimal_fits_precision<I: NativeDecimalType>(value: I, out_dec: DecimalDType) -> bool {
    let p = usize::from(out_dec.precision());
    value >= I::MIN_BY_PRECISION[p] && value <= I::MAX_BY_PRECISION[p]
}

#[derive(Clone, Copy, Debug)]
pub(super) enum SlotSum {
    CheckedInteger,
    Nullable {
        skip_nans: bool,
    },
    Wide,
    SumV2 {
        skip_nans: bool,
    },
    Mean {
        skip_nans: bool,
        skip_count_nans: bool,
    },
}

impl SlotSum {
    pub(super) fn classify(req: &AggRequest, dtype: &DType) -> Option<Self> {
        if dtype.is_int() && req.func().is::<Sum>() {
            return Some(Self::CheckedInteger);
        }
        if req.func().as_opt::<IntegerSum>() == Some(&SumWidth::Wide) && dtype.is_signed_int() {
            return Some(Self::Wide);
        }
        if !dtype.is_int()
            && !matches!(dtype, DType::Primitive(PType::F32 | PType::F64, _))
            && !dtype.is_decimal()
        {
            return None;
        }
        if let Some(opts) = req.func().as_opt::<crate::plan::NullableSum>() {
            return Some(Self::Nullable {
                skip_nans: opts.skip_nans,
            });
        }
        if let Some(opts) = req.func().as_opt::<SumV2>() {
            return Some(Self::SumV2 {
                skip_nans: opts.skip_nans,
            });
        }
        req.func()
            .as_opt::<Combined<Mean>>()
            .map(|opts| Self::Mean {
                skip_nans: opts.0.skip_nans,
                skip_count_nans: opts.1.skip_nans,
            })
    }
}

#[inline]
fn dict_code_index<C>(code: C, values_len: usize) -> VortexResult<usize>
where
    usize: TryFrom<C>,
{
    let idx = usize::try_from(code).map_err(|_| vortex_err!("dictionary code out of range"))?;
    if idx >= values_len {
        vortex_bail!("dictionary code {idx} out of range for values len {values_len}");
    }
    Ok(idx)
}

#[derive(Default, Clone, Copy)]
struct Partial<S> {
    sum: S,
    count: u64,
    overflow: bool,
}

impl Slots<'_> {
    // Bound every possible subtotal, including those formed in separate
    // floating lanes. Only then can we widen once per populated slot.
    fn exact_double(ptype: PType, rows: usize) -> bool {
        ptype.is_signed_int()
            && ptype.byte_width() <= 4
            && ((rows as u128) << (8 * ptype.byte_width() - 1)) <= (1 << f64::MANTISSA_DIGITS)
    }

    fn finish_double(&self, kind: SlotSum, sums: &[i64]) -> VortexResult<ArrayRef> {
        let states = sums
            .iter()
            .zip(self.counts)
            .map(|(&sum, &count)| Partial {
                sum: sum as f64,
                count,
                overflow: false,
            })
            .collect::<Vec<_>>();
        self.finish_sum(kind, &states)
    }

    /// Strict masked SumV2 uses the grouped kernel to preserve validity-run order.
    pub(super) fn sum(
        &self,
        kind: SlotSum,
        input: &PrimitiveArray,
        out: &DType,
        widen_to_f64: bool,
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let valid = input.validity()?.execute_mask(input.len(), ctx)?;
        if widen_to_f64 {
            if valid.all_true() && Self::exact_double(input.ptype(), input.len()) {
                match_each_integer_ptype!(input.ptype(), |T| {
                    self.try_narrow(input.as_slice::<T>(), true, sums);
                });
                return self.finish_double(kind, sums);
            }
            return match_each_integer_ptype!(input.ptype(), |T| {
                self.floats_with_valid(
                    kind,
                    input.as_slice::<T>().iter().map(|&v| v as f64),
                    &valid,
                )
            });
        }
        match input.ptype() {
            PType::F32 => {
                return self.floats_with_valid(
                    kind,
                    input.as_slice::<f32>().iter().map(|&v| f64::from(v)),
                    &valid,
                );
            }
            PType::F64 => {
                return self.floats_with_valid(
                    kind,
                    input.as_slice::<f64>().iter().copied(),
                    &valid,
                );
            }
            _ => {}
        }
        if valid.all_true() && input.ptype().is_signed_int() {
            let proven = SumWidth::Wide.narrow(input.as_ref());
            if match_each_integer_ptype!(input.ptype(), |T| {
                self.try_narrow(input.as_slice::<T>(), proven, sums)
            }) {
                return self.finish_narrow(kind, sums, out.as_decimal_opt().copied());
            }
        }
        if let SlotSum::Wide = kind {
            // At most usize::MAX signed 64-bit inputs fit in i128.
            let mut sums = vec![None; self.counts.len()];
            match_each_integer_ptype!(input.ptype(), |T| {
                self.visit(input.as_slice::<T>(), &valid, |slot, value| {
                    *sums[slot].get_or_insert(0i128) += i128::from(value);
                });
            });
            let decimal = out
                .as_decimal_opt()
                .ok_or_else(|| vortex_err!("expected wide decimal"))?;
            return Ok(DecimalArray::from_option_iter(
                self.active.iter().map(|&s| sums[s]),
                *decimal,
            )
            .into_array());
        }
        macro_rules! reduce {
            ($t:ty, $s:ty) => {
                self.reduce(kind, input.as_slice::<$t>(), &valid, <$s>::checked_add)
            };
        }
        match input.ptype() {
            PType::I8 => reduce!(i8, i64),
            PType::I16 => reduce!(i16, i64),
            PType::I32 => reduce!(i32, i64),
            PType::I64 => reduce!(i64, i64),
            PType::U8 => reduce!(u8, u64),
            PType::U16 => reduce!(u16, u64),
            PType::U32 => reduce!(u32, u64),
            PType::U64 => reduce!(u64, u64),
            _ => vortex_bail!("unsupported slot sum input"),
        }
    }

    /// Zero-expansion `DictArray` accumulation: indexes `values[code]` directly per group slot
    /// without materializing an expanded row-length `PrimitiveArray`.
    pub(super) fn sum_dict(
        &self,
        kind: SlotSum,
        codes: &PrimitiveArray,
        values: &PrimitiveArray,
        out: &DType,
        widen_to_f64: bool,
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let code_valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
        let val_valid = values.validity()?.execute_mask(values.len(), ctx)?;
        let all_valid = code_valid.all_true() && val_valid.all_true();
        macro_rules! sum_float_dict {
            ($vals:expr, $conv:expr) => {{
                let vals = $vals;
                match_each_integer_ptype!(codes.ptype(), |C| {
                    let code_slice = codes.as_slice::<C>();
                    let mut all_refs_valid = code_valid.all_true();
                    if all_refs_valid {
                        if val_valid.all_true() {
                            for &c in code_slice {
                                dict_code_index(c, vals.len())?;
                            }
                        } else {
                            for &c in code_slice {
                                let idx = dict_code_index(c, vals.len())?;
                                if !val_valid.value(idx) {
                                    all_refs_valid = false;
                                }
                            }
                        }
                    }
                    if all_refs_valid {
                        // All referenced rows are valid (including when `dict.values()` contains
                        // only unreferenced nulls): preserve the exact 16-lane reduction order.
                        self.floats_with_valid(
                            kind,
                            code_slice.iter().map(|&c| $conv(vals[c as usize])),
                            &code_valid,
                        )
                    } else {
                        let (skip_sum, skip_count) = Self::float_nan_flags(kind);
                        let mut states = vec![Partial::<f64>::default(); self.counts.len()];
                        for (row, (&c, &slot)) in code_slice.iter().zip(self.rows).enumerate() {
                            if !code_valid.value(row) {
                                continue;
                            }
                            let idx = dict_code_index(c, vals.len())?;
                            if !val_valid.value(idx) {
                                continue;
                            }
                            let x: f64 = $conv(vals[idx]);
                            let state = &mut states[slot as usize];
                            let nan = x.is_nan();
                            state.count += u64::from(!skip_count || !nan);
                            state.sum += if nan && skip_sum { 0.0 } else { x };
                        }
                        self.finish_sum(kind, &states)
                    }
                })
            }};
        }
        let narrow = all_valid
            && codes.len() <= u32::MAX as usize
            && matches!(values.ptype(), PType::I8 | PType::I16 | PType::I32);
        if widen_to_f64 && !(narrow && Self::exact_double(values.ptype(), codes.len())) {
            return match_each_integer_ptype!(values.ptype(), |T| {
                sum_float_dict!(values.as_slice::<T>(), |v: T| v as f64)
            });
        }
        // At most u32::MAX terms, each signed and at most 32 bits,
        // fit every prefix in i64. Use the population as the count.
        if narrow {
            sums.clear();
            sums.resize(self.counts.len(), 0);
            macro_rules! scatter {
                ($t:ty) => {{
                    let vals = values.as_slice::<$t>();
                    match_each_integer_ptype!(codes.ptype(), |C| {
                        for (&code, &slot) in codes.as_slice::<C>().iter().zip(self.rows) {
                            let value = vals.get(code as usize).ok_or_else(|| {
                                vortex_err!("dictionary code {code} out of range")
                            })?;
                            sums[slot as usize] += i64::from(*value);
                        }
                    });
                }};
            }
            match values.ptype() {
                PType::I8 => scatter!(i8),
                PType::I16 => scatter!(i16),
                PType::I32 => scatter!(i32),
                _ => unreachable!(),
            }
            if widen_to_f64 {
                return self.finish_double(kind, sums);
            }
            return self.finish_narrow(kind, sums, out.as_decimal_opt().copied());
        }
        match values.ptype() {
            PType::F32 => sum_float_dict!(values.as_slice::<f32>(), f64::from),
            PType::F64 => sum_float_dict!(values.as_slice::<f64>(), |v| v),
            _ => {
                if let SlotSum::Wide = kind {
                    let mut sums = vec![None; self.counts.len()];
                    match_each_integer_ptype!(values.ptype(), |T| {
                        let vals = values.as_slice::<T>();
                        match_each_integer_ptype!(codes.ptype(), |C| {
                            let code_slice = codes.as_slice::<C>();
                            for (row, (&c, &slot)) in code_slice.iter().zip(self.rows).enumerate() {
                                if !all_valid && !code_valid.value(row) {
                                    continue;
                                }
                                let idx = dict_code_index(c, vals.len())?;
                                if all_valid || val_valid.value(idx) {
                                    *sums[slot as usize].get_or_insert(0i128) +=
                                        i128::from(vals[idx]);
                                }
                            }
                        });
                    });
                    let decimal = out
                        .as_decimal_opt()
                        .ok_or_else(|| vortex_err!("expected wide decimal"))?;
                    return Ok(DecimalArray::from_option_iter(
                        self.active.iter().map(|&s| sums[s]),
                        *decimal,
                    )
                    .into_array());
                }
                macro_rules! reduce_dict {
                    ($t:ty, $s:ty) => {{
                        let vals = values.as_slice::<$t>();
                        let mut states = vec![Partial::<$s>::default(); self.counts.len()];
                        match_each_integer_ptype!(codes.ptype(), |C| {
                            let code_slice = codes.as_slice::<C>();
                            for (row, (&c, &slot)) in code_slice.iter().zip(self.rows).enumerate() {
                                if !all_valid && !code_valid.value(row) {
                                    continue;
                                }
                                let idx = dict_code_index(c, vals.len())?;
                                if all_valid || val_valid.value(idx) {
                                    let state = &mut states[slot as usize];
                                    let value = <$s as From<$t>>::from(vals[idx]);
                                    state.count += 1;
                                    if !state.overflow {
                                        match <$s>::checked_add(state.sum, value) {
                                            Some(sum) => state.sum = sum,
                                            None => state.overflow = true,
                                        }
                                    }
                                }
                            }
                        });
                        self.finish_sum(kind, &states)
                    }};
                }
                match values.ptype() {
                    PType::I8 => reduce_dict!(i8, i64),
                    PType::I16 => reduce_dict!(i16, i64),
                    PType::I32 => reduce_dict!(i32, i64),
                    PType::I64 => reduce_dict!(i64, i64),
                    PType::U8 => reduce_dict!(u8, u64),
                    PType::U16 => reduce_dict!(u16, u64),
                    PType::U32 => reduce_dict!(u32, u64),
                    PType::U64 => reduce_dict!(u64, u64),
                    _ => vortex_bail!("unsupported slot sum dict input"),
                }
            }
        }
    }

    fn visit<T: Copy>(&self, values: &[T], valid: &Mask, mut f: impl FnMut(usize, T)) {
        let all = valid.all_true();
        for (row, (&value, &slot)) in values.iter().zip(self.rows).enumerate() {
            if all || valid.value(row) {
                f(slot as usize, value);
            }
        }
    }

    fn reduce<T: Copy, S: NativePType + From<T>>(
        &self,
        kind: SlotSum,
        values: &[T],
        valid: &Mask,
        add: impl Fn(S, S) -> Option<S>,
    ) -> VortexResult<ArrayRef> {
        let mut states = vec![Partial::<S>::default(); self.counts.len()];
        self.visit(values, valid, |slot, value| {
            let state = &mut states[slot];
            let value = <S as From<T>>::from(value);
            state.count += 1;
            if !state.overflow {
                match add(state.sum, value) {
                    Some(sum) => state.sum = sum,
                    None => state.overflow = true,
                }
            }
        });
        self.finish_sum(kind, &states)
    }

    #[inline]
    fn float_nan_flags(kind: SlotSum) -> (bool, bool) {
        match kind {
            // A skipped NaN still makes a SumV2 partial nonempty.
            SlotSum::SumV2 { skip_nans } | SlotSum::Nullable { skip_nans } => (skip_nans, false),
            SlotSum::Mean {
                skip_nans,
                skip_count_nans,
            } => (skip_nans, skip_count_nans),
            SlotSum::Wide | SlotSum::CheckedInteger => unreachable!(),
        }
    }

    fn floats_with_valid(
        &self,
        kind: SlotSum,
        values: impl Iterator<Item = f64>,
        valid: &Mask,
    ) -> VortexResult<ArrayRef> {
        // Vortex Mean uses masked lanes even for short groups with
        // nulls. Nulls consume their position without increasing COUNT.
        let mut masked = vec![false; self.counts.len()];
        if !valid.all_true() {
            for (i, &slot) in self.rows.iter().enumerate() {
                masked[slot as usize] |= !valid.value(i);
            }
        }
        let (skip_sum, skip_count) = Self::float_nan_flags(kind);
        let mut states = vec![Partial::<f64>::default(); self.counts.len()];
        let mut index = vec![usize::MAX; self.counts.len()];
        let mut lanes = Vec::new();
        for &slot in self.active {
            if self.counts[slot] >= FLOAT_SUM_LANES as u64
                || (masked[slot] && self.counts[slot] > 2)
            {
                index[slot] = lanes.len();
                lanes.push(([0.0; FLOAT_SUM_LANES], 0usize));
            }
        }
        for (i, (&slot, x)) in self.rows.iter().zip(values).enumerate() {
            let slot = slot as usize;
            let state = &mut states[slot];
            let nan = x.is_nan();
            let present = valid.value(i);
            state.count += u64::from(present && (!skip_count || !nan));
            let x = if !present || (nan && skip_sum) {
                0.0
            } else {
                x
            };
            if let Some((sums, next)) = lanes.get_mut(index[slot]) {
                sums[*next] += x;
                *next = (*next + 1) % FLOAT_SUM_LANES;
            } else {
                state.sum += x;
            }
        }
        for &slot in self.active {
            if let Some((sums, _)) = lanes.get_mut(index[slot]) {
                states[slot].sum = reduce_lanes_16(sums);
            }
        }
        self.finish_sum(kind, &states)
    }

    fn finish_sum<S: NativePType>(
        &self,
        kind: SlotSum,
        states: &[Partial<S>],
    ) -> VortexResult<ArrayRef> {
        let active = || self.active.iter().map(|&s| states[s]);
        let n = self.active.len();
        let partials = match kind {
            // Sum uses the same checked additions as SumV2, but its partial
            // is the sum itself. An empty group gives zero and overflow gives null.
            SlotSum::CheckedInteger => {
                return Ok(PrimitiveArray::from_option_iter(
                    active().map(|p| (!p.overflow).then_some(p.sum)),
                )
                .into_array());
            }
            SlotSum::Nullable { .. } => {
                if active().any(|p| p.overflow) {
                    vortex_bail!("grouped sum overflow");
                }
                return Ok(PrimitiveArray::from_option_iter(
                    active().map(|p| (p.count != 0).then_some(p.sum)),
                )
                .into_array());
            }
            SlotSum::SumV2 { .. } => StructArray::try_new(
                FieldNames::from(["sum", "is_overflow", "is_empty"]),
                vec![
                    PrimitiveArray::from_iter(active().map(|p| p.sum)).into_array(),
                    BoolArray::from_iter(active().map(|p| p.overflow)).into_array(),
                    BoolArray::from_iter(active().map(|p| p.count == 0)).into_array(),
                ],
                n,
                Validity::AllValid,
            )?,
            SlotSum::Mean { .. } => StructArray::try_new(
                FieldNames::from(["sum", "count"]),
                vec![
                    PrimitiveArray::from_option_iter(
                        active().map(|p| (!p.overflow).then_some(p.sum)),
                    )
                    .into_array(),
                    PrimitiveArray::from_iter(active().map(|p| p.count)).into_array(),
                ],
                n,
                Validity::NonNullable,
            )?,
            SlotSum::Wide => unreachable!(),
        };
        Ok(partials.into_array())
    }

    pub(super) fn sum_decimal(
        &self,
        kind: SlotSum,
        input: &DecimalArray,
        out: &DType,
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let out_dec = decimal_sum_out_dtype(out)?;
        let valid = input.validity()?.execute_mask(input.len(), ctx)?;
        // At precision 19 and above every i64 result fits the declared
        // decimal precision, including i64::MIN.
        if valid.all_true() && out_dec.precision() >= 19 {
            let proven = SumWidth::Wide.narrow(input.as_ref());
            let fits = match input.values_type() {
                DecimalType::I64 => self.try_narrow(input.buffer::<i64>().as_slice(), proven, sums),
                DecimalType::I128 => {
                    self.try_narrow(input.buffer::<i128>().as_slice(), proven, sums)
                }
                _ => false,
            };
            if fits {
                return self.finish_narrow(kind, sums, Some(out_dec));
            }
        }
        match_each_decimal_value_type!(input.values_type(), |T| {
            let values = input.buffer::<T>();
            match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                self.reduce_decimal::<T, I>(kind, values.as_slice(), &valid, out_dec, ctx)
            })
        })
    }

    pub(super) fn sum_decimal_dict(
        &self,
        kind: SlotSum,
        codes: &PrimitiveArray,
        values: &DecimalArray,
        out: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let out_dec = decimal_sum_out_dtype(out)?;
        let code_valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
        let val_valid = values.validity()?.execute_mask(values.len(), ctx)?;
        let all_valid = code_valid.all_true() && val_valid.all_true();
        match_each_decimal_value_type!(values.values_type(), |T| {
            let val_buf = values.buffer::<T>();
            let vals = val_buf.as_slice();
            match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                let mut states = vec![Partial::<I>::default(); self.counts.len()];
                match_each_integer_ptype!(codes.ptype(), |C| {
                    let code_slice = codes.as_slice::<C>();
                    for (row, (&c, &slot)) in code_slice.iter().zip(self.rows).enumerate() {
                        if !all_valid && !code_valid.value(row) {
                            continue;
                        }
                        let idx = dict_code_index(c, vals.len())?;
                        if all_valid || val_valid.value(idx) {
                            let state = &mut states[slot as usize];
                            state.count += 1;
                            if !state.overflow {
                                match <I as vortex_array::dtype::BigCast>::from(vals[idx])
                                    .and_then(|x| state.sum.checked_add_dec(x))
                                {
                                    Some(sum) => state.sum = sum,
                                    None => state.overflow = true,
                                }
                            }
                        }
                    }
                });
                self.finish_decimal_sum(kind, &states, out_dec, ctx)
            })
        })
    }

    fn reduce_decimal<T: NativeDecimalType, I: DecimalAdd>(
        &self,
        kind: SlotSum,
        values: &[T],
        valid: &Mask,
        out_dec: DecimalDType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut states = vec![Partial::<I>::default(); self.counts.len()];
        self.visit(values, valid, |slot, value| {
            let state = &mut states[slot];
            state.count += 1;
            if !state.overflow {
                match <I as vortex_array::dtype::BigCast>::from(value)
                    .and_then(|x| state.sum.checked_add_dec(x))
                {
                    Some(sum) => state.sum = sum,
                    None => state.overflow = true,
                }
            }
        });
        self.finish_decimal_sum(kind, &states, out_dec, ctx)
    }

    fn finish_decimal_sum<I: NativeDecimalType>(
        &self,
        kind: SlotSum,
        states: &[Partial<I>],
        out_dec: DecimalDType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let n = self.active.len();
        let partials = match kind {
            SlotSum::Nullable { .. } => {
                let active = || self.active.iter().map(|&s| states[s]);
                if active().any(|p| p.overflow || !decimal_fits_precision(p.sum, out_dec)) {
                    vortex_bail!("grouped decimal sum overflow");
                }
                return Ok(DecimalArray::from_option_iter(
                    active().map(|p| (p.count != 0).then_some(p.sum)),
                    out_dec,
                )
                .into_array());
            }
            SlotSum::SumV2 { .. } => {
                let mut sums = BufferMut::<I>::with_capacity(n);
                let mut overflows = Vec::with_capacity(n);
                let mut empties = Vec::with_capacity(n);
                for &s in self.active {
                    let p = states[s];
                    let overflow = p.overflow || !decimal_fits_precision(p.sum, out_dec);
                    let empty = p.count == 0 && !overflow;
                    sums.push(if overflow || empty {
                        I::default()
                    } else {
                        p.sum
                    });
                    overflows.push(overflow);
                    empties.push(empty);
                }
                StructArray::try_new(
                    FieldNames::from(["sum", "is_overflow", "is_empty"]),
                    vec![
                        DecimalArray::new(sums.freeze(), out_dec, Validity::NonNullable, ctx)
                            .into_array(),
                        BoolArray::from_iter(overflows).into_array(),
                        BoolArray::from_iter(empties).into_array(),
                    ],
                    n,
                    Validity::AllValid,
                )?
            }
            SlotSum::Mean { .. } => {
                let sum_arr = DecimalArray::from_option_iter(
                    self.active.iter().map(|&s| {
                        let p = states[s];
                        let overflow = p.overflow || !decimal_fits_precision(p.sum, out_dec);
                        (!overflow).then_some(p.sum)
                    }),
                    out_dec,
                )
                .into_array();
                let count_arr =
                    PrimitiveArray::from_iter(self.active.iter().map(|&s| states[s].count))
                        .into_array();
                StructArray::try_new(
                    FieldNames::from(["sum", "count"]),
                    vec![sum_arr, count_arr],
                    n,
                    Validity::NonNullable,
                )?
            }
            SlotSum::Wide | SlotSum::CheckedInteger => unreachable!(),
        };
        Ok(partials.into_array())
    }
}

/// Vectorized 1-row partial builder for sums and means
/// used on high-cardinality streaming passthrough (`singleton_groups`), avoiding per-row
/// `FixedSizeListArray` + `Scalar` `aggregate_lists` overhead.
pub(super) fn singleton_sum(
    kind: SlotSum,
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
        SlotSum::Nullable { skip_nans } => {
            if skip_nans && prim.dtype().is_float() {
                let values = singleton_sum_v2_f64(&prim, &valid, widen_to_f64, true)?;
                return values.mask(prim.validity()?.to_array(n));
            }
            prim.into_array().cast(out.clone())
        }
        SlotSum::CheckedInteger => singleton_sum_int(&prim, &valid)?.cast(out.clone()),
        SlotSum::Wide => {
            let decimal = out
                .as_decimal_opt()
                .ok_or_else(|| vortex_err!("expected wide decimal"))?;
            let all_valid = valid.all_true();
            Ok(match_each_integer_ptype!(prim.ptype(), |T| {
                DecimalArray::from_option_iter(
                    prim.as_slice::<T>()
                        .iter()
                        .enumerate()
                        .map(|(i, &v)| (all_valid || valid.value(i)).then(|| i128::from(v))),
                    *decimal,
                )
                .into_array()
            }))
        }
        SlotSum::Mean {
            skip_nans,
            skip_count_nans,
        } => {
            let (sum_col, count_col) =
                if widen_to_f64 || matches!(prim.ptype(), PType::F32 | PType::F64) {
                    singleton_mean_f64(&prim, &valid, widen_to_f64, skip_nans, skip_count_nans)?
                } else {
                    singleton_mean_int(&prim, &valid)?
                };
            Ok(StructArray::try_new(
                FieldNames::from(["sum", "count"]),
                vec![sum_col, count_col],
                n,
                Validity::NonNullable,
            )?
            .into_array())
        }
        SlotSum::SumV2 { skip_nans } => {
            let sum_col = if widen_to_f64 || matches!(prim.ptype(), PType::F32 | PType::F64) {
                singleton_sum_v2_f64(&prim, &valid, widen_to_f64, skip_nans)?
            } else {
                singleton_sum_int(&prim, &valid)?
            };
            let is_overflow = ConstantArray::new(Scalar::from(false), n).into_array();
            let is_empty = if valid.all_true() {
                ConstantArray::new(Scalar::from(false), n).into_array()
            } else if valid.all_false() {
                ConstantArray::new(Scalar::from(true), n).into_array()
            } else {
                BoolArray::new((!&valid).to_bit_buffer(), Validity::NonNullable).into_array()
            };
            Ok(StructArray::try_new(
                FieldNames::from(["sum", "is_overflow", "is_empty"]),
                vec![sum_col, is_overflow, is_empty],
                n,
                Validity::AllValid,
            )?
            .into_array())
        }
    }
}

fn singleton_mean_f64(
    prim: &PrimitiveArray,
    valid: &Mask,
    widen_to_f64: bool,
    skip_nans: bool,
    skip_count_nans: bool,
) -> VortexResult<(ArrayRef, ArrayRef)> {
    let n = prim.len();
    if valid.all_false() {
        return Ok((
            ConstantArray::new(Scalar::primitive(0.0_f64, Nullability::Nullable), n).into_array(),
            ConstantArray::new(Scalar::from(0u64), n).into_array(),
        ));
    }
    if widen_to_f64 {
        return match_each_integer_ptype!(prim.ptype(), |T| {
            let slice = prim.as_slice::<T>();
            if valid.all_true() {
                let mut sums = BufferMut::<f64>::with_capacity(n);
                for &v in slice {
                    sums.push(v as f64);
                }
                Ok((
                    PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array(),
                    ConstantArray::new(Scalar::from(1u64), n).into_array(),
                ))
            } else {
                let mut sums = BufferMut::<f64>::with_capacity(n);
                let mut counts = BufferMut::<u64>::with_capacity(n);
                for (row, &v) in slice.iter().enumerate() {
                    if valid.value(row) {
                        sums.push(v as f64);
                        counts.push(1);
                    } else {
                        sums.push(0.0);
                        counts.push(0);
                    }
                }
                Ok((
                    PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array(),
                    PrimitiveArray::new(counts.freeze(), Validity::NonNullable).into_array(),
                ))
            }
        });
    }
    macro_rules! build_float_mean {
        ($t:ty, $to_f64:expr) => {{
            let slice = prim.as_slice::<$t>();
            if valid.all_true() && !skip_nans && !skip_count_nans {
                let mut sums = BufferMut::<f64>::with_capacity(n);
                for &v in slice {
                    sums.push(0.0 + $to_f64(v));
                }
                let sum_col = PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array();
                Ok((
                    sum_col,
                    ConstantArray::new(Scalar::from(1u64), n).into_array(),
                ))
            } else if valid.all_true() {
                let mut sums = BufferMut::<f64>::with_capacity(n);
                let mut counts = BufferMut::<u64>::with_capacity(n);
                for &v in slice {
                    let x = $to_f64(v);
                    let nan = x.is_nan();
                    sums.push(if nan && skip_nans { 0.0 } else { 0.0 + x });
                    counts.push(u64::from(!skip_count_nans || !nan));
                }
                Ok((
                    PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array(),
                    PrimitiveArray::new(counts.freeze(), Validity::NonNullable).into_array(),
                ))
            } else {
                let mut sums = BufferMut::<f64>::with_capacity(n);
                let mut counts = BufferMut::<u64>::with_capacity(n);
                for (row, &v) in slice.iter().enumerate() {
                    if valid.value(row) {
                        let x = $to_f64(v);
                        let nan = x.is_nan();
                        sums.push(if nan && skip_nans { 0.0 } else { 0.0 + x });
                        counts.push(u64::from(!skip_count_nans || !nan));
                    } else {
                        sums.push(0.0);
                        counts.push(0);
                    }
                }
                Ok((
                    PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array(),
                    PrimitiveArray::new(counts.freeze(), Validity::NonNullable).into_array(),
                ))
            }
        }};
    }
    match prim.ptype() {
        PType::F32 => build_float_mean!(f32, f64::from),
        PType::F64 => build_float_mean!(f64, |v: f64| v),
        other => vortex_bail!("unsupported float singleton mean input {other}"),
    }
}

fn singleton_mean_int(prim: &PrimitiveArray, valid: &Mask) -> VortexResult<(ArrayRef, ArrayRef)> {
    let n = prim.len();
    macro_rules! build_int_mean {
        ($t:ty, $s:ty) => {{
            if valid.all_false() {
                return Ok((
                    ConstantArray::new(Scalar::primitive(0 as $s, Nullability::Nullable), n)
                        .into_array(),
                    ConstantArray::new(Scalar::from(0u64), n).into_array(),
                ));
            }
            let slice = prim.as_slice::<$t>();
            if valid.all_true() {
                let sum_col = if prim.ptype() == <$s as NativePType>::PTYPE {
                    PrimitiveArray::new(prim.clone().into_buffer::<$s>(), Validity::AllValid)
                        .into_array()
                } else {
                    let mut sums = BufferMut::<$s>::with_capacity(n);
                    for &v in slice {
                        sums.push(<$s as From<$t>>::from(v));
                    }
                    PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array()
                };
                Ok((
                    sum_col,
                    ConstantArray::new(Scalar::from(1u64), n).into_array(),
                ))
            } else {
                let mut sums = BufferMut::<$s>::with_capacity(n);
                let mut counts = BufferMut::<u64>::with_capacity(n);
                for (row, &v) in slice.iter().enumerate() {
                    if valid.value(row) {
                        sums.push(<$s as From<$t>>::from(v));
                        counts.push(1);
                    } else {
                        sums.push(0 as $s);
                        counts.push(0);
                    }
                }
                Ok((
                    PrimitiveArray::new(sums.freeze(), Validity::AllValid).into_array(),
                    PrimitiveArray::new(counts.freeze(), Validity::NonNullable).into_array(),
                ))
            }
        }};
    }
    match prim.ptype() {
        PType::I8 => build_int_mean!(i8, i64),
        PType::I16 => build_int_mean!(i16, i64),
        PType::I32 => build_int_mean!(i32, i64),
        PType::I64 => build_int_mean!(i64, i64),
        PType::U8 => build_int_mean!(u8, u64),
        PType::U16 => build_int_mean!(u16, u64),
        PType::U32 => build_int_mean!(u32, u64),
        PType::U64 => build_int_mean!(u64, u64),
        other => vortex_bail!("unsupported integer singleton mean input {other}"),
    }
}

fn singleton_sum_v2_f64(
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
            let mut sums = BufferMut::<f64>::with_capacity(n);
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
            let mut sums = BufferMut::<f64>::with_capacity(n);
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

fn singleton_sum_int(prim: &PrimitiveArray, valid: &Mask) -> VortexResult<ArrayRef> {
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
            let mut sums = BufferMut::<$s>::with_capacity(n);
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
    kind: SlotSum,
    dec: &DecimalArray,
    out: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = dec.len();
    let out_dec = decimal_sum_out_dtype(out)?;
    let valid = dec.validity()?.execute_mask(n, ctx)?;
    let in_fits_out = dec.decimal_dtype().precision() <= out_dec.precision();
    let zero_copy =
        valid.all_true() && dec.values_type() == out_dec.canonical_values_type() && in_fits_out;

    match kind {
        SlotSum::Nullable { .. } => dec.clone().into_array().cast(out.clone()),
        SlotSum::SumV2 { .. } => {
            let (sum_col, is_overflow) = if zero_copy {
                let col = match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                    DecimalArray::new(dec.buffer::<I>(), out_dec, Validity::NonNullable, ctx)
                        .into_array()
                });
                (col, ConstantArray::new(Scalar::from(false), n).into_array())
            } else {
                match_each_decimal_value_type!(dec.values_type(), |T| {
                    let in_buf = dec.buffer::<T>();
                    let slice = in_buf.as_slice();
                    match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                        let all_valid = valid.all_true();
                        let mut sums = BufferMut::<I>::with_capacity(n);
                        let mut any_overflow = false;
                        let mut overflows = if in_fits_out {
                            Vec::new()
                        } else {
                            Vec::with_capacity(n)
                        };
                        for (row, &v) in slice.iter().enumerate() {
                            if all_valid || valid.value(row) {
                                let wide = <I as vortex_array::dtype::BigCast>::from(v)
                                    .filter(|&x| decimal_fits_precision(x, out_dec));
                                if let Some(x) = wide {
                                    sums.push(x);
                                    if !in_fits_out {
                                        overflows.push(false);
                                    }
                                } else {
                                    sums.push(I::default());
                                    any_overflow = true;
                                    if !in_fits_out {
                                        overflows.push(true);
                                    }
                                }
                            } else {
                                sums.push(I::default());
                                if !in_fits_out {
                                    overflows.push(false);
                                }
                            }
                        }
                        let sum_col =
                            DecimalArray::new(sums.freeze(), out_dec, Validity::NonNullable, ctx)
                                .into_array();
                        let ov_col = if any_overflow {
                            BoolArray::from_iter(overflows).into_array()
                        } else {
                            ConstantArray::new(Scalar::from(false), n).into_array()
                        };
                        (sum_col, ov_col)
                    })
                })
            };
            let is_empty = if valid.all_true() {
                ConstantArray::new(Scalar::from(false), n).into_array()
            } else if valid.all_false() {
                ConstantArray::new(Scalar::from(true), n).into_array()
            } else {
                BoolArray::new((!&valid).to_bit_buffer(), Validity::NonNullable).into_array()
            };
            Ok(StructArray::try_new(
                FieldNames::from(["sum", "is_overflow", "is_empty"]),
                vec![sum_col, is_overflow, is_empty],
                n,
                Validity::AllValid,
            )?
            .into_array())
        }
        SlotSum::Mean { .. } => {
            let (sum_col, count_col) = if zero_copy {
                let col = match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                    DecimalArray::new(dec.buffer::<I>(), out_dec, Validity::AllValid, ctx)
                        .into_array()
                });
                (col, ConstantArray::new(Scalar::from(1u64), n).into_array())
            } else if valid.all_false() {
                let col = match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                    ConstantArray::new(
                        Scalar::decimal(
                            vortex_array::scalar::DecimalValue::from(I::default()),
                            out_dec,
                            Nullability::Nullable,
                        ),
                        n,
                    )
                    .into_array()
                });
                (col, ConstantArray::new(Scalar::from(0u64), n).into_array())
            } else {
                match_each_decimal_value_type!(dec.values_type(), |T| {
                    let in_buf = dec.buffer::<T>();
                    let slice = in_buf.as_slice();
                    match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                        let all_valid = valid.all_true();
                        let mut sums: Vec<Option<I>> = Vec::with_capacity(n);
                        let mut counts = BufferMut::<u64>::with_capacity(n);
                        for (row, &v) in slice.iter().enumerate() {
                            if all_valid || valid.value(row) {
                                let wide = <I as vortex_array::dtype::BigCast>::from(v)
                                    .filter(|&x| decimal_fits_precision(x, out_dec));
                                sums.push(wide);
                                counts.push(1);
                            } else {
                                sums.push(Some(I::default()));
                                counts.push(0);
                            }
                        }
                        let sum_col = DecimalArray::from_option_iter(sums, out_dec).into_array();
                        let count_col = if all_valid {
                            ConstantArray::new(Scalar::from(1u64), n).into_array()
                        } else {
                            PrimitiveArray::new(counts.freeze(), Validity::NonNullable).into_array()
                        };
                        (sum_col, count_col)
                    })
                })
            };
            Ok(StructArray::try_new(
                FieldNames::from(["sum", "count"]),
                vec![sum_col, count_col],
                n,
                Validity::NonNullable,
            )?
            .into_array())
        }
        SlotSum::Wide | SlotSum::CheckedInteger => vortex_bail!("expected integer input"),
    }
}
