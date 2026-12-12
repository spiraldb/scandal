// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use super::*;

/// Supported fast-path aggregate kinds for compressed `Dict` / primitive group-by accumulation.
#[derive(Clone, Debug)]
pub(super) enum FastAggKind {
    RowCount,
    CountExpr,
    NullCount,
    MinI64,
    MinU64,
    MinF64 { skip_nans: bool },
    MaxI64,
    MaxU64,
    MaxF64 { skip_nans: bool },
    TotalMinF64,
    TotalMaxF64,
}

impl FastAggKind {
    pub(super) fn classify(req: &AggRequest, input_dtype: &DType) -> Option<Self> {
        if req.is_row_count() {
            return Some(Self::RowCount);
        }
        if let Some(options) = req.func.as_opt::<Count>() {
            return (!(options.skip_nans && input_dtype.is_float())).then_some(Self::CountExpr);
        }
        if req.func.is::<NullCount>() {
            return Some(Self::NullCount);
        }
        if let Some(opts) = req.func.as_opt::<Min>() {
            return match input_dtype {
                DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                    Some(Self::MinI64)
                }
                DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                    Some(Self::MinU64)
                }
                DType::Primitive(PType::F32 | PType::F64, _) => Some(Self::MinF64 {
                    skip_nans: opts.skip_nans,
                }),
                _ => None,
            };
        }
        if let Some(opts) = req.func.as_opt::<Max>() {
            return match input_dtype {
                DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                    Some(Self::MaxI64)
                }
                DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                    Some(Self::MaxU64)
                }
                DType::Primitive(PType::F32 | PType::F64, _) => Some(Self::MaxF64 {
                    skip_nans: opts.skip_nans,
                }),
                _ => None,
            };
        }
        if let Some(opts) = req.func.as_opt::<TotalOrderFloatExtremum>() {
            return match input_dtype {
                // Widening a signaling f32 NaN can change its total order.
                DType::Primitive(PType::F64, _) if !opts.is_f32 => Some(if opts.is_max {
                    Self::TotalMaxF64
                } else {
                    Self::TotalMinF64
                }),
                _ => None,
            };
        }
        None
    }
}

impl Slots<'_> {
    pub(super) fn accumulate(
        &self,
        kind: &FastAggKind,
        input_arr: Option<ArrayRef>,
        out_dt: &DType,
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
            FastAggKind::MinI64 | FastAggKind::MaxI64 => {
                let is_min = matches!(kind, FastAggKind::MinI64);
                let prim = input_arr
                    .ok_or_else(|| vortex_error::vortex_err!("MinMaxI64 requires input_arr"))?
                    .execute::<PrimitiveArray>(ctx)?;
                let vmask = prim.validity()?.execute_mask(prim.len(), ctx)?;
                let all_valid = vmask.all_true();
                let init = if is_min { i64::MAX } else { i64::MIN };
                let mut ext = vec![init; num_slots];
                let mut has_val = vec![false; num_slots];
                macro_rules! accum_ext_i64 {
                    ($T:ty) => {{
                        let slice = prim.as_slice::<$T>();
                        for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                            if all_valid || vmask.value(row) {
                                let s = slot as usize;
                                let x = i64::from(v);
                                if !has_val[s] || (is_min && x < ext[s]) || (!is_min && x > ext[s])
                                {
                                    ext[s] = x;
                                    has_val[s] = true;
                                }
                            }
                        }
                    }};
                }
                match prim.ptype() {
                    PType::I8 => accum_ext_i64!(i8),
                    PType::I16 => accum_ext_i64!(i16),
                    PType::I32 => accum_ext_i64!(i32),
                    PType::I64 => accum_ext_i64!(i64),
                    other => vortex_bail!("Unexpected ptype {other} for MinMaxI64"),
                }
                let vals: Vec<Option<i64>> = active_slots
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
            FastAggKind::MinU64 | FastAggKind::MaxU64 => {
                let is_min = matches!(kind, FastAggKind::MinU64);
                let prim = input_arr
                    .ok_or_else(|| vortex_error::vortex_err!("MinMaxU64 requires input_arr"))?
                    .execute::<PrimitiveArray>(ctx)?;
                let vmask = prim.validity()?.execute_mask(prim.len(), ctx)?;
                let all_valid = vmask.all_true();
                let init = if is_min { u64::MAX } else { u64::MIN };
                let mut ext = vec![init; num_slots];
                let mut has_val = vec![false; num_slots];
                macro_rules! accum_ext_u64 {
                    ($T:ty) => {{
                        let slice = prim.as_slice::<$T>();
                        for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                            if all_valid || vmask.value(row) {
                                let s = slot as usize;
                                let x = u64::from(v);
                                if !has_val[s] || (is_min && x < ext[s]) || (!is_min && x > ext[s])
                                {
                                    ext[s] = x;
                                    has_val[s] = true;
                                }
                            }
                        }
                    }};
                }
                match prim.ptype() {
                    PType::U8 => accum_ext_u64!(u8),
                    PType::U16 => accum_ext_u64!(u16),
                    PType::U32 => accum_ext_u64!(u32),
                    PType::U64 => accum_ext_u64!(u64),
                    other => vortex_bail!("Unexpected ptype {other} for MinMaxU64"),
                }
                let vals: Vec<Option<u64>> = active_slots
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
            FastAggKind::TotalMinF64 | FastAggKind::TotalMaxF64 => {
                let is_min = matches!(kind, FastAggKind::TotalMinF64);
                let prim = input_arr
                    .ok_or_else(|| vortex_error::vortex_err!("TotalMinMaxF64 requires input_arr"))?
                    .execute::<PrimitiveArray>(ctx)?;
                let vmask = prim.validity()?.execute_mask(prim.len(), ctx)?;
                let all_valid = vmask.all_true();
                let mut ext = vec![0.0_f64; num_slots];
                let mut has_val = vec![false; num_slots];
                for (row, (&x, &slot)) in prim.as_slice::<f64>().iter().zip(row_slots).enumerate() {
                    if all_valid || vmask.value(row) {
                        let s = slot as usize;
                        if !has_val[s]
                            || (is_min && x.total_cmp(&ext[s]).is_lt())
                            || (!is_min && x.total_cmp(&ext[s]).is_gt())
                        {
                            ext[s] = x;
                            has_val[s] = true;
                        }
                    }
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
        }
    }
}
