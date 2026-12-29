//! One pass over the rows, emitting mergeable partials in active-slot order.

use super::*;

mod singleton;
use crate::kernel::agg::unwrap_int_to_f64_cast;
use crate::kernel::float_sum::{FLOAT_SUM_LANES, reduce_lanes_16};
use crate::plan::{Reduction, SumKind, SumWidth};
pub(super) use singleton::singleton_sum;
use vortex_array::arrays::{BoolArray, DecimalArray};
use vortex_array::dtype::{DecimalDType, DecimalType, NativeDecimalType, NativePType, i256};
use vortex_array::match_each_decimal_value_type;
use vortex_buffer::BitBufferMut;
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

impl AggRequest {
    /// Runs of the same key can be separated. Starting from zero, every
    /// prefix of their merge is bounded by the entire input batch.
    pub(super) fn permits_run_partials(&self, rows: usize) -> bool {
        if self.permits_concatenated_partials() {
            return true;
        }
        if !matches!(self.reduction(), Reduction::Sum(_)) {
            return false;
        }
        let input = self.input().unwrap();
        if let Some(inner) = unwrap_int_to_f64_cast(input) {
            return Slots::exact_double(inner.dtype().as_ptype(), rows);
        }
        matches!(input.dtype(), DType::Primitive(p, _) if Self::integer_sum_fits(*p, rows as u64))
    }
}

impl SumKind {
    pub(super) fn classify(req: &AggRequest, dtype: &DType) -> Option<Self> {
        let Reduction::Sum(kind) = req.reduction() else {
            return None;
        };
        kind.for_slots(dtype)
    }

    pub(super) fn for_slots(self, dtype: &DType) -> Option<Self> {
        let supported = match self {
            Self::Legacy => dtype.is_int(),
            Self::Wide => dtype.is_signed_int(),
            _ => {
                dtype.is_int()
                    || matches!(dtype, DType::Primitive(PType::F32 | PType::F64, _))
                    || dtype.is_decimal()
            }
        };
        supported.then_some(self)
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
struct SumState<S> {
    sum: S,
    count: u64,
    overflow: bool,
}

impl<I: DecimalAdd> SumState<I> {
    #[inline]
    fn push_decimal<T: NativeDecimalType>(&mut self, v: T) {
        self.push(|sum| {
            <I as vortex_array::dtype::BigCast>::from(v).and_then(|x| sum.checked_add_dec(x))
        })
    }
}

impl<S: Copy> SumState<S> {
    /// Preserve the first overflowing prefix even if later inputs cancel it.
    #[inline]
    fn push(&mut self, add: impl FnOnce(S) -> Option<S>) {
        self.count += 1;
        if !self.overflow {
            if let Some(value) = add(self.sum) {
                self.sum = value
            } else {
                self.overflow = true
            }
        }
    }
}

impl SumKind {
    pub(super) fn mean(sum: ArrayRef, count: ArrayRef) -> VortexResult<ArrayRef> {
        let n = sum.len();
        Ok(StructArray::try_new(
            FieldNames::from(["sum", "count"]),
            vec![sum, count],
            n,
            Validity::NonNullable,
        )?
        .into_array())
    }

    pub(super) fn v2(sum: ArrayRef, overflow: ArrayRef, empty: ArrayRef) -> VortexResult<ArrayRef> {
        let n = sum.len();
        Ok(StructArray::try_new(
            FieldNames::from(["sum", "is_overflow", "is_empty"]),
            vec![sum, overflow, empty],
            n,
            Validity::AllValid,
        )?
        .into_array())
    }
}

impl Slots<'_> {
    /// A dictionary changes how we visit values. Both code and value must
    /// be present. Every accepted value goes to the same update as plain input.
    #[inline]
    fn visit_codes<T: Copy>(
        &self,
        codes: &PrimitiveArray,
        values: &[T],
        codes_valid: &Mask,
        values_valid: &Mask,
        mut visit: impl FnMut(usize, T),
    ) -> VortexResult<()> {
        let all = codes_valid.all_true() && values_valid.all_true();
        match_each_integer_ptype!(codes.ptype(), |C| {
            for (row, (&code, &slot)) in codes.as_slice::<C>().iter().zip(self.rows).enumerate() {
                if all || codes_valid.value(row) {
                    let index = dict_code_index(code, values.len())?;
                    if all || values_valid.value(index) {
                        visit(slot as usize, values[index]);
                    }
                }
            }
        });
        Ok(())
    }

    // Bound every possible subtotal, including those formed in separate
    // floating lanes. Only then can we widen once per populated slot.
    fn exact_double(ptype: PType, rows: usize) -> bool {
        ptype.is_signed_int()
            && ptype.byte_width() <= 4
            && ((rows as u128) << (8 * ptype.byte_width() - 1)) <= (1 << f64::MANTISSA_DIGITS)
    }

    fn finish_double(&self, kind: SumKind, sums: &[i64]) -> VortexResult<ArrayRef> {
        let states = sums
            .iter()
            .zip(self.counts)
            .map(|(&sum, &count)| SumState {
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
        kind: SumKind,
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
        if let SumKind::Wide = kind {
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
            return Ok(output::decimal(
                &self.alloc,
                self.active.iter().map(|&s| sums[s]),
                *decimal,
                Nullability::Nullable,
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
        kind: SumKind,
        (codes, values): (&PrimitiveArray, &PrimitiveArray),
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
                        let mut states = vec![SumState::<f64>::default(); self.counts.len()];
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
                if let SumKind::Wide = kind {
                    let mut sums = vec![None; self.counts.len()];
                    match_each_integer_ptype!(values.ptype(), |T| {
                        let vals = values.as_slice::<T>();
                        self.visit_codes(codes, vals, &code_valid, &val_valid, |slot, v| {
                            *sums[slot].get_or_insert(0i128) += i128::from(v)
                        })?;
                    });
                    let decimal = out
                        .as_decimal_opt()
                        .ok_or_else(|| vortex_err!("expected wide decimal"))?;
                    return Ok(output::decimal(
                        &self.alloc,
                        self.active.iter().map(|&s| sums[s]),
                        *decimal,
                        Nullability::Nullable,
                    )
                    .into_array());
                }
                macro_rules! reduce_dict {
                    ($t:ty, $s:ty) => {{
                        let vals = values.as_slice::<$t>();
                        let mut states = vec![SumState::<$s>::default(); self.counts.len()];
                        self.visit_codes(codes, vals, &code_valid, &val_valid, |slot, v| {
                            states[slot].push(|sum| sum.checked_add(<$s as From<$t>>::from(v)));
                        })?;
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
        kind: SumKind,
        values: &[T],
        valid: &Mask,
        add: impl Fn(S, S) -> Option<S>,
    ) -> VortexResult<ArrayRef> {
        let mut states = vec![SumState::<S>::default(); self.counts.len()];
        self.visit(values, valid, |slot, value| {
            states[slot].push(|sum| add(sum, <S as From<T>>::from(value)));
        });
        self.finish_sum(kind, &states)
    }

    #[inline]
    fn float_nan_flags(kind: SumKind) -> (bool, bool) {
        match kind {
            // A skipped NaN still makes a SumV2 partial nonempty.
            SumKind::SumV2 { skip_nans } | SumKind::Nullable { skip_nans } => (skip_nans, false),
            SumKind::Mean {
                skip_nans,
                skip_count_nans,
            } => (skip_nans, skip_count_nans),
            SumKind::Wide | SumKind::Legacy => unreachable!(),
        }
    }

    fn floats_with_valid(
        &self,
        kind: SumKind,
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
        let mut states = vec![SumState::<f64>::default(); self.counts.len()];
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
        kind: SumKind,
        states: &[SumState<S>],
    ) -> VortexResult<ArrayRef> {
        let active = || self.active.iter().map(|&s| states[s]);
        match kind {
            // Legacy empty sums are zero. Overflow is null, including inside Mean.
            SumKind::Legacy | SumKind::Mean { .. } => {
                let sum = output::nullable(
                    &self.alloc,
                    active().map(|p| (!p.overflow).then_some(p.sum)),
                )
                .into_array();
                if matches!(kind, SumKind::Legacy) {
                    Ok(sum)
                } else {
                    SumKind::mean(
                        sum,
                        output::primitive(&self.alloc, active().map(|p| p.count)).into_array(),
                    )
                }
            }
            SumKind::Nullable { .. } => {
                if active().any(|p| p.overflow) {
                    vortex_bail!("grouped sum overflow")
                }
                Ok(output::nullable(
                    &self.alloc,
                    active().map(|p| (p.count != 0).then_some(p.sum)),
                )
                .into_array())
            }
            SumKind::SumV2 { .. } => SumKind::v2(
                output::primitive(&self.alloc, active().map(|p| p.sum)).into_array(),
                output::booleans(
                    &self.alloc,
                    active().map(|p| Some(p.overflow)),
                    Nullability::NonNullable,
                )
                .into_array(),
                output::booleans(
                    &self.alloc,
                    active().map(|p| Some(p.count == 0)),
                    Nullability::NonNullable,
                )
                .into_array(),
            ),
            SumKind::Wide => unreachable!(),
        }
    }

    pub(super) fn sum_decimal(
        &self,
        kind: SumKind,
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
        kind: SumKind,
        codes: &PrimitiveArray,
        values: &DecimalArray,
        out: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let out_dec = decimal_sum_out_dtype(out)?;
        let code_valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
        let val_valid = values.validity()?.execute_mask(values.len(), ctx)?;
        match_each_decimal_value_type!(values.values_type(), |T| {
            let val_buf = values.buffer::<T>();
            let vals = val_buf.as_slice();
            match_each_decimal_value_type!(out_dec.canonical_values_type(), |I| {
                let mut states = vec![SumState::<I>::default(); self.counts.len()];
                self.visit_codes(codes, vals, &code_valid, &val_valid, |slot, v| {
                    states[slot].push_decimal(v);
                })?;
                self.finish_decimal_sum(kind, &states, out_dec, ctx)
            })
        })
    }

    fn reduce_decimal<T: NativeDecimalType, I: DecimalAdd>(
        &self,
        kind: SumKind,
        values: &[T],
        valid: &Mask,
        out_dec: DecimalDType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut states = vec![SumState::<I>::default(); self.counts.len()];
        self.visit(values, valid, |slot, value| {
            states[slot].push_decimal(value);
        });
        self.finish_decimal_sum(kind, &states, out_dec, ctx)
    }

    fn finish_decimal_sum<I: NativeDecimalType>(
        &self,
        kind: SumKind,
        states: &[SumState<I>],
        out_dec: DecimalDType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let n = self.active.len();
        match kind {
            SumKind::Nullable { .. } => {
                let active = || self.active.iter().map(|&s| states[s]);
                if active().any(|p| p.overflow || !decimal_fits_precision(p.sum, out_dec)) {
                    vortex_bail!("grouped decimal sum overflow");
                }
                Ok(output::decimal(
                    &self.alloc,
                    active().map(|p| (p.count != 0).then_some(p.sum)),
                    out_dec,
                    Nullability::Nullable,
                )
                .into_array())
            }
            SumKind::SumV2 { .. } => {
                let mut sums = self.alloc.with_capacity::<I>(n);
                let mut overflows = BitBufferMut::with_capacity_in(n, self.alloc.clone());
                let mut empties = BitBufferMut::with_capacity_in(n, self.alloc.clone());
                for &s in self.active {
                    let p = states[s];
                    let overflow = p.overflow || !decimal_fits_precision(p.sum, out_dec);
                    let empty = p.count == 0 && !overflow;
                    sums.push(if overflow || empty {
                        I::default()
                    } else {
                        p.sum
                    });
                    overflows.append(overflow);
                    empties.append(empty);
                }
                SumKind::v2(
                    DecimalArray::new(sums.freeze(), out_dec, Validity::NonNullable, ctx)
                        .into_array(),
                    BoolArray::new(overflows.freeze(), Validity::NonNullable).into_array(),
                    BoolArray::new(empties.freeze(), Validity::NonNullable).into_array(),
                )
            }
            SumKind::Mean { .. } => {
                let sum_arr = output::decimal(
                    &self.alloc,
                    self.active.iter().map(|&s| {
                        let p = states[s];
                        let overflow = p.overflow || !decimal_fits_precision(p.sum, out_dec);
                        (!overflow).then_some(p.sum)
                    }),
                    out_dec,
                    Nullability::Nullable,
                )
                .into_array();
                let count_arr =
                    output::primitive(&self.alloc, self.active.iter().map(|&s| states[s].count))
                        .into_array();
                SumKind::mean(sum_arr, count_arr)
            }
            SumKind::Wide | SumKind::Legacy => unreachable!(),
        }
    }
}
