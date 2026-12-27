// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use super::sums::SlotSum;
use super::*;
use crate::plan::{IntegerSum, SumWidth};
use std::cmp::Ordering;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{BoolArray, DecimalArray, VarBinViewArray};
use vortex_array::dtype::{NativeDecimalType, NativePType};
use vortex_array::match_each_decimal_value_type;
use vortex_mask::Mask;

#[derive(Clone, Copy, Debug)]
pub(super) enum IntegerOp {
    Min,
    Max,
    WrappingSum,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum DecimalOp {
    Min,
    Max,
}

/// Supported fast-path aggregate kinds for compressed `Dict` / primitive group-by accumulation.
#[derive(Clone, Debug)]
pub(super) enum FastAggKind {
    RowCount,
    CountExpr,
    NullCount,
    Integer(IntegerOp),
    Boolean(IntegerOp),
    Decimal(DecimalOp),
    ByteExtremum(Ordering),
    Sum(SlotSum),
    MinF64 { skip_nans: bool },
    MaxF64 { skip_nans: bool },
    TotalMin,
    TotalMax,
}

impl FastAggKind {
    pub(super) fn classify(req: &AggRequest, input_dtype: &DType) -> Option<Self> {
        if req.is_row_count() {
            return Some(Self::RowCount);
        }
        if let Some(options) = req.func().as_opt::<Count>() {
            return (!(options.skip_nans && input_dtype.is_float())).then_some(Self::CountExpr);
        }
        if req.func().is::<NullCount>() {
            return Some(Self::NullCount);
        }
        if req.func().as_opt::<IntegerSum>() == Some(&SumWidth::Wrapping) {
            return Some(Self::Integer(IntegerOp::WrappingSum));
        }
        if let Some(sum) = SlotSum::classify(req, input_dtype) {
            return Some(Self::Sum(sum));
        }
        if let Some(opts) = req.func().as_opt::<Min>() {
            return match input_dtype {
                DType::Utf8(_) | DType::Binary(_) => Some(Self::ByteExtremum(Ordering::Less)),
                DType::Bool(_) => Some(Self::Boolean(IntegerOp::Min)),
                DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some() => {
                    Some(Self::Integer(IntegerOp::Min))
                }
                DType::Primitive(p, _) if p.is_int() => Some(Self::Integer(IntegerOp::Min)),
                DType::Decimal(..) => Some(Self::Decimal(DecimalOp::Min)),
                DType::Primitive(PType::F32 | PType::F64, _) => Some(Self::MinF64 {
                    skip_nans: opts.skip_nans,
                }),
                _ => None,
            };
        }
        if let Some(opts) = req.func().as_opt::<Max>() {
            return match input_dtype {
                DType::Utf8(_) | DType::Binary(_) => Some(Self::ByteExtremum(Ordering::Greater)),
                DType::Bool(_) => Some(Self::Boolean(IntegerOp::Max)),
                DType::Extension(ext) if ext.metadata_opt::<AnyTemporal>().is_some() => {
                    Some(Self::Integer(IntegerOp::Max))
                }
                DType::Primitive(p, _) if p.is_int() => Some(Self::Integer(IntegerOp::Max)),
                DType::Decimal(..) => Some(Self::Decimal(DecimalOp::Max)),
                DType::Primitive(PType::F32 | PType::F64, _) => Some(Self::MaxF64 {
                    skip_nans: opts.skip_nans,
                }),
                _ => None,
            };
        }
        if let Some(opts) = req.func().as_opt::<TotalOrderFloatExtremum>() {
            // Widening a signaling f32 NaN can change its total order.
            let width = if opts.is_f32 { PType::F32 } else { PType::F64 };
            return match input_dtype {
                DType::Primitive(p, _) if *p == width => Some(if opts.is_max {
                    Self::TotalMax
                } else {
                    Self::TotalMin
                }),
                _ => None,
            };
        }
        None
    }
}

impl Slots<'_> {
    fn integers<T: Copy, S: NativePType + From<T>>(
        &self,
        input: &[T],
        valid: &Mask,
        combine: impl Fn(S, S) -> S,
    ) -> ArrayRef {
        let mut states = vec![S::default(); self.counts.len()];
        let mut present = vec![false; self.counts.len()];
        let all_valid = valid.all_true();
        for (row, (&value, &slot)) in input.iter().zip(self.rows).enumerate() {
            if all_valid || valid.value(row) {
                let s = slot as usize;
                let x = <S as From<T>>::from(value);
                states[s] = if present[s] { combine(states[s], x) } else { x };
                present[s] = true;
            }
        }
        PrimitiveArray::from_option_iter(
            self.active.iter().map(|&s| present[s].then_some(states[s])),
        )
        .into_array()
    }

    fn decimals<T: NativeDecimalType>(
        &self,
        input: &[T],
        valid: &Mask,
        op: DecimalOp,
        dec_dtype: vortex_array::dtype::DecimalDType,
    ) -> ArrayRef {
        let mut states = vec![T::default(); self.counts.len()];
        let mut present = vec![false; self.counts.len()];
        let all_valid = valid.all_true();
        for (row, (&value, &slot)) in input.iter().zip(self.rows).enumerate() {
            if all_valid || valid.value(row) {
                let s = slot as usize;
                states[s] = if present[s] {
                    match op {
                        DecimalOp::Min => states[s].min(value),
                        DecimalOp::Max => states[s].max(value),
                    }
                } else {
                    value
                };
                present[s] = true;
            }
        }
        DecimalArray::from_option_iter(
            self.active.iter().map(|&s| present[s].then_some(states[s])),
            dec_dtype,
        )
        .into_array()
    }

    pub(super) fn accumulate(
        &self,
        kind: &FastAggKind,
        input_arr: Option<ArrayRef>,
        out_dt: &DType,
        widen_to_f64: bool,
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let row_slots = self.rows;
        let active_slots = self.active;
        let group_counts = self.counts;
        let num_slots = self.counts.len();
        match kind {
            FastAggKind::RowCount => {
                let vals: Vec<u64> = active_slots.iter().map(|&s| group_counts[s]).collect();
                Ok(PrimitiveArray::from_iter(vals).into_array())
            }
            FastAggKind::CountExpr | FastAggKind::NullCount => {
                let count_valid = matches!(kind, FastAggKind::CountExpr);
                let arr = input_arr
                    .ok_or_else(|| vortex_error::vortex_err!("CountExpr requires input_arr"))?;
                let vmask = arr.validity()?.execute_mask(arr.len(), ctx)?;
                if vmask.all_true() || vmask.all_false() {
                    if vmask.all_true() != count_valid {
                        return Ok(
                            ConstantArray::new(Scalar::from(0u64), active_slots.len()).into_array()
                        );
                    }
                    let vals: Vec<u64> = active_slots.iter().map(|&s| group_counts[s]).collect();
                    return Ok(PrimitiveArray::from_iter(vals).into_array());
                }
                let mut counts = vec![0u64; num_slots];
                for (row, &slot) in row_slots.iter().enumerate() {
                    if vmask.value(row) == count_valid {
                        counts[slot as usize] += 1;
                    }
                }
                let vals: Vec<u64> = active_slots.iter().map(|&s| counts[s]).collect();
                Ok(PrimitiveArray::from_iter(vals).into_array())
            }
            FastAggKind::ByteExtremum(order) => {
                let input = input_arr
                    .ok_or_else(|| vortex_err!("missing byte string aggregate input"))?
                    .execute::<VarBinViewArray>(ctx)?;
                let valid = input.validity()?.execute_mask(input.len(), ctx)?;
                let views = input.resolved_views();
                let mut winners = vec![input.len(); num_slots];
                for (row, &slot) in row_slots.iter().enumerate() {
                    if !valid.value(row) {
                        continue;
                    }
                    let winner = &mut winners[slot as usize];
                    if *winner == input.len()
                        || views.bytes(row).cmp(views.bytes(*winner)) == *order
                    {
                        *winner = row;
                    }
                }
                // Copy only the winners so partials don't retain the input buffers.
                let values = active_slots.iter().map(|&slot| {
                    let row = winners[slot];
                    (row != input.len()).then(|| views.bytes(row))
                });
                Ok(VarBinViewArray::from_iter(values, out_dt.clone()).into_array())
            }
            FastAggKind::Sum(sum) => {
                let arr = input_arr.ok_or_else(|| vortex_err!("missing sum input"))?;
                if let Some(dict) = arr.as_opt::<Dict>() {
                    let codes_prim = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
                    if arr.dtype().is_decimal() {
                        let vals_dec = dict.values().clone().execute::<DecimalArray>(ctx)?;
                        return self.sum_decimal_dict(*sum, &codes_prim, &vals_dec, out_dt, ctx);
                    }
                    let vals_prim = dict.values().clone().execute::<PrimitiveArray>(ctx)?;
                    return self.sum_dict(
                        *sum,
                        &codes_prim,
                        &vals_prim,
                        out_dt,
                        widen_to_f64,
                        sums,
                        ctx,
                    );
                }
                if arr.dtype().is_decimal() {
                    let dec = arr.execute::<DecimalArray>(ctx)?;
                    return self.sum_decimal(*sum, &dec, out_dt, sums, ctx);
                }
                let prim = arr.execute::<PrimitiveArray>(ctx)?;
                self.sum(*sum, &prim, out_dt, widen_to_f64, sums, ctx)
            }
            FastAggKind::Decimal(operation) => {
                let dec = input_arr
                    .ok_or_else(|| vortex_err!("missing decimal aggregate input"))?
                    .execute::<DecimalArray>(ctx)?;
                let valid = dec.validity()?.execute_mask(dec.len(), ctx)?;
                let out_dec = out_dt
                    .as_decimal_opt()
                    .copied()
                    .ok_or_else(|| vortex_err!("expected decimal output dtype, got {out_dt}"))?;
                let states = match_each_decimal_value_type!(dec.values_type(), |T| {
                    self.decimals(dec.buffer::<T>().as_slice(), &valid, *operation, out_dec)
                });
                if states.dtype() == out_dt {
                    Ok(states)
                } else {
                    states.cast(out_dt.clone())
                }
            }
            FastAggKind::Boolean(operation) => {
                let arr = input_arr
                    .ok_or_else(|| vortex_err!("missing boolean input"))?
                    .execute::<BoolArray>(ctx)?;
                let valid = BoolArrayExt::validity(&arr).execute_mask(arr.len(), ctx)?;
                let mut states = vec![None; num_slots];
                let min = matches!(operation, IntegerOp::Min);
                for ((&slot, x), present) in row_slots
                    .iter()
                    .zip(arr.bit_buffer_view().iter())
                    .zip(valid.iter())
                {
                    if present {
                        let v = states[slot as usize].get_or_insert(min);
                        *v = if min { *v && x } else { *v || x };
                    }
                }
                Ok(BoolArray::from_iter(active_slots.iter().map(|&s| states[s])).into_array())
            }
            FastAggKind::Integer(operation) => {
                let input =
                    input_arr.ok_or_else(|| vortex_err!("missing integer aggregate input"))?;
                let prim = integer_storage(&input, ctx)?;
                let valid = prim.validity()?.execute_mask(prim.len(), ctx)?;
                macro_rules! accumulate {
                    ($input:ty, $wide:ty) => {{
                        let values = prim.as_slice::<$input>();
                        let states = match operation {
                            IntegerOp::Min => self.integers(values, &valid, <$wide>::min),
                            IntegerOp::Max => self.integers(values, &valid, <$wide>::max),
                            IntegerOp::WrappingSum => {
                                self.integers(values, &valid, <$wide>::wrapping_add)
                            }
                        };
                        if let DType::Extension(ext) = out_dt {
                            wrap_storage(states.cast(ext.storage_dtype().clone())?, out_dt)
                        } else {
                            states.cast(out_dt.clone())
                        }
                    }};
                }
                match prim.ptype() {
                    PType::I8 => accumulate!(i8, i64),
                    PType::I16 => accumulate!(i16, i64),
                    PType::I32 => accumulate!(i32, i64),
                    PType::I64 => accumulate!(i64, i64),
                    PType::U8 => accumulate!(u8, u64),
                    PType::U16 => accumulate!(u16, u64),
                    PType::U32 => accumulate!(u32, u64),
                    PType::U64 => accumulate!(u64, u64),
                    other => vortex_bail!("expected integer aggregate input, got {other}"),
                }
            }
            FastAggKind::MinF64 { skip_nans } | FastAggKind::MaxF64 { skip_nans } => {
                let is_min = matches!(kind, FastAggKind::MinF64 { .. });
                let skip_nans = *skip_nans;
                let prim = input_arr
                    .ok_or_else(|| vortex_error::vortex_err!("MinMaxF64 requires input_arr"))?
                    .execute::<PrimitiveArray>(ctx)?;
                let vmask = prim.validity()?.execute_mask(prim.len(), ctx)?;
                let all_valid = vmask.all_true();
                let init = if is_min {
                    f64::INFINITY
                } else {
                    f64::NEG_INFINITY
                };
                let mut ext = vec![init; num_slots];
                let mut has_val = vec![false; num_slots];
                macro_rules! accum_ext_f64 {
                    ($T:ty) => {{
                        let slice = prim.as_slice::<$T>();
                        for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                            if all_valid || vmask.value(row) {
                                let s = slot as usize;
                                let x = f64::from(v);
                                if x.is_nan() {
                                    if !skip_nans {
                                        ext[s] = f64::NAN;
                                        has_val[s] = true;
                                    }
                                    continue;
                                }
                                if has_val[s] && ext[s].is_nan() {
                                    continue;
                                }
                                if !has_val[s]
                                    || (is_min && x.total_cmp(&ext[s]).is_lt())
                                    || (!is_min && x.total_cmp(&ext[s]).is_gt())
                                {
                                    ext[s] = x;
                                    has_val[s] = true;
                                }
                            }
                        }
                    }};
                }
                match prim.ptype() {
                    PType::F32 => accum_ext_f64!(f32),
                    PType::F64 => accum_ext_f64!(f64),
                    other => vortex_bail!("Unexpected ptype {other} for MinMaxF64"),
                }
                let vals: Vec<Option<f64>> = active_slots
                    .iter()
                    .map(|&s| has_val[s].then_some(ext[s]))
                    .collect();
                let arr = PrimitiveArray::from_option_iter(vals).into_array();
                if arr.dtype() == out_dt {
                    Ok(arr)
                } else {
                    arr.cast(out_dt.clone())
                }
            }
            FastAggKind::TotalMin | FastAggKind::TotalMax => {
                let is_min = matches!(kind, FastAggKind::TotalMin);
                let prim = input_arr
                    .ok_or_else(|| vortex_error::vortex_err!("missing total-order input"))?
                    .execute::<PrimitiveArray>(ctx)?;
                let vmask = prim.validity()?.execute_mask(prim.len(), ctx)?;
                macro_rules! total {
                    ($t:ty) => {
                        self.integers(prim.as_slice::<$t>(), &vmask, |a: $t, b: $t| {
                            if a.total_cmp(&b).is_lt() == is_min {
                                a
                            } else {
                                b
                            }
                        })
                    };
                }
                Ok(match prim.ptype() {
                    PType::F32 => total!(f32),
                    PType::F64 => total!(f64),
                    other => vortex_bail!("expected float, got {other}"),
                })
            }
        }
    }
}
