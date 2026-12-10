// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Streaming partial `GROUP BY` and `DISTINCT` execution (`Emit::GroupBy`).
//!
//! Produces compact partial `StructArray` batches (`[k0, ..., a0, ...]`) directly consumable by
//! host `Final` / `FinalPartitioned` hash-aggregates, exploiting:
//! 1. **0-I/O satisfied constant zones** ([`build_zone_folded_group_batch`]),
//! 2. **`ConstantArray` single-group folding**,
//! 3. **`DictArray` zero-hash code-indexed accumulation** (and $O(1)$ `DISTINCT` when
//!    `all_values_referenced` holds),
//! 4. **Low-cardinality primitive local partial aggregation** (with automatic high-cardinality
//!    bailout), and
//! 5. **Exact 1-row streaming-partial fallback** for arbitrary keys/aggregates.

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::masked::MaskedArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::extension::ExtensionArraySlotsExt;
use vortex_array::arrays::{ExtensionArray, 
    BoolArray, ChunkedArray, Constant, ConstantArray, Dict, PrimitiveArray, Struct, StructArray,
    VarBinViewArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ArrayView, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use crate::compile::apply_bound_rebound;
use crate::plan::{AggRequest, TotalOrderFloatExtremum};

/// Supported fast-path aggregate kinds for compressed `Dict` / primitive group-by accumulation.
#[derive(Clone, Debug)]
enum FastAggKind {
    RowCount,
    CountExpr,
    SumI64,
    SumU64,
    SumF64 { skip_nans: bool },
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
    fn classify(req: &AggRequest, input_dtype: &DType) -> Option<Self> {
        if req.is_row_count() {
            return Some(Self::RowCount);
        }
        if req.func.is::<Count>() {
            return Some(Self::CountExpr);
        }
        if let Some(opts) = req
            .func
            .as_opt::<SumV2>()
            .or_else(|| req.func.as_opt::<Sum>())
        {
            return match input_dtype {
                DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                    Some(Self::SumI64)
                }
                DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                    Some(Self::SumU64)
                }
                DType::Primitive(PType::F32 | PType::F64, _) => Some(Self::SumF64 {
                    skip_nans: opts.skip_nans,
                }),
                _ => None,
            };
        }
        let eff_ext_storage = match input_dtype {
            DType::Extension(ext)
                if matches!(
                    ext.id().as_ref(),
                    "vortex.timestamp" | "vortex.date" | "vortex.time"
                ) =>
            {
                ext.storage_dtype()
            }
            other => other,
        };
        if let Some(opts) = req.func.as_opt::<Min>() {
            return match eff_ext_storage {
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
            return match eff_ext_storage {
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
                DType::Primitive(PType::F32 | PType::F64, _) => Some(if opts.is_max {
                    Self::TotalMaxF64
                } else {
                    Self::TotalMinF64
                }),
                _ => None,
            };
        }
        None
    }

    fn output_dtype(&self, req: &AggRequest, input_dtype: &DType) -> DType {
        match self {
            Self::RowCount | Self::CountExpr => {
                DType::Primitive(PType::U64, Nullability::NonNullable)
            }
            Self::SumI64 => DType::Primitive(PType::I64, Nullability::Nullable),
            Self::SumU64 => DType::Primitive(PType::U64, Nullability::Nullable),
            Self::SumF64 { .. } => DType::Primitive(PType::F64, Nullability::Nullable),
            Self::MinI64
            | Self::MaxI64
            | Self::MinU64
            | Self::MaxU64
            | Self::MinF64 { .. }
            | Self::MaxF64 { .. }
            | Self::TotalMinF64
            | Self::TotalMaxF64 => req
                .func
                .return_dtype(input_dtype)
                .unwrap_or_else(|| input_dtype.as_nullable()),
        }
    }
}

/// Output `Struct` `FieldNames` (`k0..kK`, `a0..aM`) for an [`crate::plan::Emit::GroupBy`] batch.
#[must_use]
pub fn group_by_field_names(num_keys: usize, num_aggs: usize) -> FieldNames {
    let mut names: Vec<FieldName> = Vec::with_capacity(num_keys + num_aggs);
    for i in 0..num_keys {
        names.push(FieldName::from(format!("k{i}")));
    }
    for i in 0..num_aggs {
        names.push(FieldName::from(format!("a{i}")));
    }
    FieldNames::from(names)
}

/// Builds a compact partial `StructArray` batch directly from satisfied constant-zone statistics
/// (`rows`: list of `(key_scalar, agg_final_scalars)` with 0 leaf I/O).
pub fn build_zone_folded_group_batch(
    key_dtype: &DType,
    aggs: &[AggRequest],
    rows: &[(Scalar, Vec<Scalar>)],
) -> VortexResult<ArrayRef> {
    let n = rows.len();
    let names = group_by_field_names(1, aggs.len());
    if n == 0 {
        let mut cols = Vec::with_capacity(1 + aggs.len());
        cols.push(ConstantArray::new(Scalar::null(key_dtype.as_nullable()), 0).into_array());
        for req in aggs {
            let dt = req
                .return_dtype()
                .unwrap_or_else(|| DType::Primitive(PType::U64, Nullability::NonNullable));
            cols.push(ConstantArray::new(Scalar::default_value(&dt), 0).into_array());
        }
        return Ok(StructArray::try_new(names, cols, 0, Validity::NonNullable)?.into_array());
    }

    let mut cols = Vec::with_capacity(1 + aggs.len());
    let mut key_chunks: Vec<ArrayRef> = rows
        .iter()
        .map(|(k, _)| {
            let sc = if k.dtype() == key_dtype {
                k.clone()
            } else {
                k.cast(key_dtype)?
            };
            Ok(ConstantArray::new(sc, 1).into_array())
        })
        .collect::<VortexResult<_>>()?;
    let key_col = if key_chunks.len() == 1 {
        key_chunks
            .pop()
            .ok_or_else(|| vortex_err!("expected single key chunk"))?
    } else {
        ChunkedArray::try_new(key_chunks, key_dtype.clone())?.into_array()
    };
    cols.push(key_col);

    for (a_idx, req) in aggs.iter().enumerate() {
        let dt = req
            .return_dtype()
            .unwrap_or_else(|| DType::Primitive(PType::U64, Nullability::NonNullable));
        let mut chunks: Vec<ArrayRef> = rows
            .iter()
            .map(|(_, a_vals)| {
                let sc = &a_vals[a_idx];
                let aligned = if sc.dtype() == &dt {
                    sc.clone()
                } else {
                    sc.cast(&dt)?
                };
                Ok(ConstantArray::new(aligned, 1).into_array())
            })
            .collect::<VortexResult<_>>()?;
        let col = if chunks.len() == 1 {
            chunks
                .pop()
                .ok_or_else(|| vortex_err!("expected single aggregate chunk"))?
        } else {
            ChunkedArray::try_new(chunks, dt)?.into_array()
        };
        cols.push(col);
    }

    Ok(StructArray::try_new(names, cols, n, Validity::NonNullable)?.into_array())
}

/// Evaluates streaming partial `GROUP BY` / `DISTINCT` on a single surviving morsel batch.
pub fn eval_group_by_chunk(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
    if keys.is_empty() {
        vortex_bail!("Emit::GroupBy requires at least one group key");
    }
    if n == 0 {
        return build_empty_group_batch(keys, aggs);
    }

    // Evaluate key expressions while preserving compressed `DictArray` / `ConstantArray` encodings.
    let key_arrays: Vec<ArrayRef> = keys
        .iter()
        .map(|k| eval_expr_preserving_encoding(batch, k))
        .collect::<VortexResult<_>>()?;

    // Fast paths for single-key GROUP BY / DISTINCT (covers ClickBench Q4/Q5/Q7/Q12/Q13/Q15/Q19/Q32-34).
    if key_arrays.len() == 1 {
        let key_arr = &key_arrays[0];
        if let Some(const_key) = key_arr.as_opt::<Constant>() {
            return eval_constant_key_group_by(batch, const_key, aggs, ctx);
        }
        if let Some(dict_key) = key_arr.as_opt::<Dict>()
            && let Some(out) = try_eval_dict_key_group_by(batch, dict_key, aggs, ctx)?
        {
            return Ok(out);
        }
        if let Some(chunked) = key_arr.as_opt::<vortex_array::arrays::Chunked>()
            && let Some(out) =
                try_eval_chunked_row_count_group_by(chunked, key_arr.dtype(), aggs, ctx)?
        {
            return Ok(out);
        }
        if let Some(masked) = key_arr.as_opt::<vortex_array::arrays::Masked>()
            && let Some(dict_key) = masked.child().as_opt::<Dict>()
            && aggs.iter().all(|req| req.input.is_none())
            && let Some(out) =
                try_eval_masked_dict_row_count(masked, dict_key, key_arr.dtype(), aggs.len(), ctx)?
        {
            return Ok(out);
        }
        if matches!(key_arr.dtype(), DType::Primitive(..))
            && let Some(out) = try_eval_primitive_key_group_by(batch, key_arr, aggs, ctx)?
        {
            return Ok(out);
        }
        if matches!(key_arr.dtype(), DType::Utf8(..))
            && let Some(out) = try_eval_utf8_key_group_by(batch, key_arr, aggs, ctx)?
        {
            return Ok(out);
        }
    }

    // Fast path for 2..=4 compressed `DictArray` / `ConstantArray` keys (zero string hashing:
    // flat direct-indexed table when cartesian product <= 65_536, packed u64 code hash map otherwise).
    if (2..=4).contains(&key_arrays.len())
        && let Some(out) = try_eval_multi_dict_key_group_by(batch, &key_arrays, aggs, ctx)?
    {
        return Ok(out);
    }

    // Exact residual streaming-partial fallback (1 partial row per input row).
    eval_rowwise_partial_fallback(batch, &key_arrays, aggs, ctx)
}

fn build_empty_group_batch(
    keys: &[BoundExpression],
    aggs: &[AggRequest],
) -> VortexResult<ArrayRef> {
    let names = group_by_field_names(keys.len(), aggs.len());
    let mut cols = Vec::with_capacity(keys.len() + aggs.len());
    for k in keys {
        cols.push(ConstantArray::new(Scalar::default_value(k.dtype()), 0).into_array());
    }
    for req in aggs {
        let dt = req
            .return_dtype()
            .unwrap_or_else(|| DType::Primitive(PType::U64, Nullability::NonNullable));
        cols.push(ConstantArray::new(Scalar::default_value(&dt), 0).into_array());
    }
    Ok(StructArray::try_new(names, cols, 0, Validity::NonNullable)?.into_array())
}

fn eval_expr_preserving_encoding(
    batch: &ArrayRef,
    expr: &BoundExpression,
) -> VortexResult<ArrayRef> {
    if expr.is_root() {
        return Ok(batch.clone());
    }
    if let Some(fp) = crate::plan::FieldMaskOps::pure_field_path(expr) {
        let mut cur = batch.clone();
        let mut ok = true;
        for part in fp.parts() {
            let crate::plan::Field::Name(name) = part else {
                ok = false;
                break;
            };
            if let Some(st) = cur.as_opt::<Struct>()
                && matches!(st.validity()?, Validity::NonNullable | Validity::AllValid)
                && let Some(child) = st.unmasked_field_by_name_opt(name)
            {
                cur = child.clone();
            } else {
                ok = false;
                break;
            }
        }
        if ok {
            return if cur.dtype() == expr.dtype() {
                Ok(cur)
            } else {
                cur.cast(expr.dtype().clone())
            };
        }
    }
    apply_bound_rebound(batch.clone(), expr)
}

fn array_validity_mask(
    arr_valid: Validity,
    len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    match arr_valid {
        Validity::NonNullable | Validity::AllValid => Ok(Mask::new_true(len)),
        Validity::AllInvalid => Ok(Mask::new_false(len)),
        Validity::Array(v) => v.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx),
    }
}

fn eval_constant_key_group_by(
    batch: &ArrayRef,
    const_key: ArrayView<'_, Constant>,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let names = group_by_field_names(1, aggs.len());
    let mut cols = Vec::with_capacity(1 + aggs.len());
    cols.push(ConstantArray::new(const_key.scalar().clone(), 1).into_array());

    let mut state = super::agg::ScanAggState::try_new(aggs)?;
    state.fold_batch(batch, aggs, ctx)?;
    for result in state.finish()? {
        cols.push(ConstantArray::new(result, 1).into_array());
    }
    Ok(StructArray::try_new(names, cols, 1, Validity::NonNullable)?.into_array())
}

fn try_eval_masked_dict_row_count(
    masked: ArrayView<'_, vortex_array::arrays::Masked>,
    dict: ArrayView<'_, Dict>,
    out_key_dtype: &DType,
    num_row_count_aggs: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let values = dict.values().clone();
    let dict_len = values.len();
    if dict_len > 262_144 || num_row_count_aggs == 0 {
        return Ok(None);
    }
    let codes_prim = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
    let n = codes_prim.len();
    let c_valid = array_validity_mask(codes_prim.validity()?, n, ctx)?;
    let m_valid = array_validity_mask(masked.validity()?, n, ctx)?;
    let combined = c_valid & &m_valid;
    let num_slots = dict_len + 1;
    let mut group_counts = vec![0u64; num_slots];
    let all_valid = combined.all_true();
    match_each_integer_ptype!(codes_prim.ptype(), |C| {
        let slice = codes_prim.as_slice::<C>();
        if all_valid {
            for &c in slice {
                group_counts[(c as usize).min(dict_len)] += 1;
            }
        } else {
            let bits = combined.to_bit_buffer();
            let mut valid_n = 0u64;
            for idx in bits.set_indices() {
                group_counts[(slice[idx] as usize).min(dict_len)] += 1;
                valid_n += 1;
            }
            group_counts[dict_len] += (n as u64).saturating_sub(valid_n);
        }
    });
    let hit_codes: Vec<u32> = (0..dict_len)
        .filter(|&i| group_counts[i] > 0)
        .map(|i| i as u32)
        .collect();
    let saw_null = group_counts[dict_len] > 0;
    let mut active_slots: Vec<usize> = hit_codes.iter().map(|&c| c as usize).collect();
    if saw_null {
        active_slots.push(dict_len);
    }
    let key_col = materialize_dict_hit_keys(&values, &hit_codes, saw_null, out_key_dtype)?;
    let out_len = active_slots.len();
    let cnts: Vec<u64> = active_slots.iter().map(|&s| group_counts[s]).collect();
    let cnt_arr = PrimitiveArray::from_iter(cnts).into_array();
    let mut cols = Vec::with_capacity(1 + num_row_count_aggs);
    cols.push(key_col);
    for _ in 0..num_row_count_aggs {
        cols.push(cnt_arr.clone());
    }
    let names = group_by_field_names(1, num_row_count_aggs);
    Ok(Some(
        StructArray::try_new(names, cols, out_len, Validity::NonNullable)?.into_array(),
    ))
}

fn try_eval_chunked_row_count_group_by(
    chunked: ArrayView<'_, vortex_array::arrays::Chunked>,
    out_key_dtype: &DType,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    use vortex_array::arrays::chunked::ChunkedArrayExt as _;
    if aggs.is_empty()
        || !aggs.iter().all(|req| req.input.is_none())
        || !matches!(out_key_dtype, DType::Utf8(..))
    {
        return Ok(None);
    }
    let chunks: Vec<ArrayRef> = chunked.non_empty_chunks().cloned().collect();
    if chunks.is_empty() {
        return Ok(None);
    }
    // Only take this fast path if at least one chunk is Dict/Constant/Masked(Dict).
    let has_dict_like = chunks.iter().any(|c| {
        c.is::<Dict>()
            || c.is::<Constant>()
            || c.as_opt::<vortex_array::arrays::Masked>()
                .is_some_and(|m| m.child().is::<Dict>())
    });
    if !has_dict_like {
        return Ok(None);
    }

    let mut merged: rustc_hash::FxHashMap<Option<String>, u64> = rustc_hash::FxHashMap::default();
    for ch in chunks {
        let sub_batch = StructArray::try_new(
            FieldNames::from(["k"]),
            vec![ch.clone()],
            ch.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let sub_res = if let Some(c) = ch.as_opt::<Constant>() {
            Some(eval_constant_key_group_by(&sub_batch, c, aggs, ctx)?)
        } else if let Some(d) = ch.as_opt::<Dict>() {
            try_eval_dict_key_group_by(&sub_batch, d, aggs, ctx)?
        } else if let Some(m) = ch.as_opt::<vortex_array::arrays::Masked>()
            && let Some(d) = m.child().as_opt::<Dict>()
        {
            try_eval_masked_dict_row_count(m, d, out_key_dtype, aggs.len(), ctx)?
        } else {
            try_eval_utf8_key_group_by(&sub_batch, &ch, aggs, ctx)?
        };
        let Some(part) = sub_res else {
            return Ok(None);
        };
        let st = part.execute::<StructArray>(ctx)?;
        let n = st.len();
        if n == 0 {
            continue;
        }
        let vbv = st
            .unmasked_field(0)
            .clone()
            .execute::<VarBinViewArray>(ctx)?;
        let cnts = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(ctx)?;
        let rv = vbv.resolved_views();
        let vm = array_validity_mask(vbv.validity()?, n, ctx)?;
        let all_v = vm.all_true();
        let cs = cnts.as_slice::<u64>();
        for (i, &c) in cs.iter().enumerate().take(n) {
            let k = if all_v || vm.value(i) {
                Some(std::str::from_utf8(rv.bytes(i)).unwrap_or("").to_owned())
            } else {
                None
            };
            *merged.entry(k).or_insert(0) += c;
        }
    }

    let out_len = merged.len();
    let mut keys: Vec<Option<String>> = Vec::with_capacity(out_len);
    let mut vals: Vec<u64> = Vec::with_capacity(out_len);
    for (k, c) in merged {
        keys.push(k);
        vals.push(c);
    }
    let key_arr = if out_key_dtype.is_nullable() {
        VarBinViewArray::from_iter_nullable_str(keys.iter().map(|k| k.as_deref())).into_array()
    } else {
        VarBinViewArray::from_iter_str(keys.iter().map(|k| k.as_deref().unwrap_or(""))).into_array()
    };
    let cnt_arr = PrimitiveArray::from_iter(vals).into_array();
    let mut cols = Vec::with_capacity(1 + aggs.len());
    cols.push(key_arr);
    for _ in 0..aggs.len() {
        cols.push(cnt_arr.clone());
    }
    let names = group_by_field_names(1, aggs.len());
    Ok(Some(
        StructArray::try_new(names, cols, out_len, Validity::NonNullable)?.into_array(),
    ))
}

fn try_eval_dict_key_group_by(
    batch: &ArrayRef,
    dict: ArrayView<'_, Dict>,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let values = dict.values().clone();
    let dict_len = values.len();
    // Guard against degenerate giant dictionaries that would exceed a modest flat table.
    if dict_len > 262_144 {
        return Ok(None);
    }

    let codes_prim = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
    let n = codes_prim.len();
    let codes_valid = array_validity_mask(codes_prim.validity()?, n, ctx)?;

    // Case 1: DISTINCT (`aggs.is_empty()`).
    if aggs.is_empty() {
        let names = group_by_field_names(1, 0);
        if dict.has_all_values_referenced() && codes_valid.all_true() {
            let key_col = if values.dtype() == dict.dtype() {
                values
            } else {
                values.cast(dict.dtype().clone())?
            };
            return Ok(Some(
                StructArray::try_new(names, vec![key_col], dict_len, Validity::NonNullable)?
                    .into_array(),
            ));
        }

        let mut seen = vec![false; dict_len];
        let mut saw_null = false;
        let all_valid = codes_valid.all_true();
        match_each_integer_ptype!(codes_prim.ptype(), |C| {
            let slice = codes_prim.as_slice::<C>();
            if all_valid {
                for &c in slice {
                    let idx = c as usize;
                    if idx < dict_len {
                        seen[idx] = true;
                    }
                }
            } else {
                for (row, &c) in slice.iter().enumerate() {
                    if !codes_valid.value(row) {
                        saw_null = true;
                    } else {
                        let idx = c as usize;
                        if idx < dict_len {
                            seen[idx] = true;
                        }
                    }
                }
            }
        });

        let hit_codes: Vec<u32> = seen
            .iter()
            .enumerate()
            .filter_map(|(i, &s)| s.then_some(i as u32))
            .collect();
        let key_col = materialize_dict_hit_keys(&values, &hit_codes, saw_null, dict.dtype())?;
        let out_len = key_col.len();
        return Ok(Some(
            StructArray::try_new(names, vec![key_col], out_len, Validity::NonNullable)?
                .into_array(),
        ));
    }

    // Case 2: GROUP BY dict_col + fast aggregates (`COUNT(*)`, `COUNT`, `SUM`, `MIN`, `MAX`).
    let mut agg_inputs: Vec<(FastAggKind, Option<ArrayRef>, DType)> =
        Vec::with_capacity(aggs.len());
    for req in aggs {
        let input_arr = match &req.input {
            None => None,
            Some(inp) => Some(eval_expr_preserving_encoding(batch, inp)?),
        };
        let input_dt = input_arr
            .as_ref()
            .map_or_else(|| req.input_dtype(), |a| a.dtype().clone());
        let Some(kind) = FastAggKind::classify(req, &input_dt) else {
            return Ok(None);
        };
        let out_dt = kind.output_dtype(req, &input_dt);
        agg_inputs.push((kind, input_arr, out_dt));
    }

    // Slot `dict_len` represents the `NULL` group key.
    let num_slots = dict_len + 1;
    let mut group_counts = vec![0u64; num_slots];
    let all_valid = codes_valid.all_true();
    let row_count_only = agg_inputs
        .iter()
        .all(|(kind, _, _)| matches!(kind, FastAggKind::RowCount));

    let mut row_slots = if row_count_only {
        Vec::new()
    } else {
        Vec::with_capacity(n)
    };

    if row_count_only {
        #[inline(never)]
        fn hist_small_u8(slice: &[u8], dict_len: usize, out: &mut [u64]) {
            let mut c0 = [0u64; 256];
            let mut c1 = [0u64; 256];
            let mut c2 = [0u64; 256];
            let mut c3 = [0u64; 256];
            let dl = dict_len as u8;
            let (chunks, rem) = slice.as_chunks::<4>();
            for ch in chunks {
                c0[ch[0].min(dl) as usize] += 1;
                c1[ch[1].min(dl) as usize] += 1;
                c2[ch[2].min(dl) as usize] += 1;
                c3[ch[3].min(dl) as usize] += 1;
            }
            for &v in rem {
                c0[v.min(dl) as usize] += 1;
            }
            for i in 0..=dict_len {
                out[i] += c0[i] + c1[i] + c2[i] + c3[i];
            }
        }

        #[inline(never)]
        fn hist_tiny_u16(slice: &[u16], dict_len: usize, out: &mut [u64]) {
            let mut c0 = [0u32; 32];
            let mut c1 = [0u32; 32];
            let mut c2 = [0u32; 32];
            let mut c3 = [0u32; 32];
            let dl = dict_len as u16;
            let (chunks, rem) = slice.as_chunks::<4>();
            for ch in chunks {
                c0[(ch[0].min(dl) as usize) & 31] += 1;
                c1[(ch[1].min(dl) as usize) & 31] += 1;
                c2[(ch[2].min(dl) as usize) & 31] += 1;
                c3[(ch[3].min(dl) as usize) & 31] += 1;
            }
            for &v in rem {
                c0[(v.min(dl) as usize) & 31] += 1;
            }
            for i in 0..=dict_len {
                out[i] += u64::from(c0[i]) + u64::from(c1[i]) + u64::from(c2[i]) + u64::from(c3[i]);
            }
        }

        #[inline(never)]
        fn hist_small_u16(slice: &[u16], dict_len: usize, out: &mut [u64]) {
            let mut c0 = [0u32; 256];
            let mut c1 = [0u32; 256];
            let mut c2 = [0u32; 256];
            let mut c3 = [0u32; 256];
            let dl = dict_len as u16;
            let (chunks, rem) = slice.as_chunks::<4>();
            for ch in chunks {
                c0[(ch[0].min(dl) as usize) & 0xff] += 1;
                c1[(ch[1].min(dl) as usize) & 0xff] += 1;
                c2[(ch[2].min(dl) as usize) & 0xff] += 1;
                c3[(ch[3].min(dl) as usize) & 0xff] += 1;
            }
            for &v in rem {
                c0[(v.min(dl) as usize) & 0xff] += 1;
            }
            for i in 0..=dict_len {
                out[i] += u64::from(c0[i]) + u64::from(c1[i]) + u64::from(c2[i]) + u64::from(c3[i]);
            }
        }

        #[inline(never)]
        fn hist_tiny_u16_nullable(
            slice: &[u16],
            valid: &vortex_buffer::BitBuffer,
            dict_len: usize,
            out: &mut [u64],
        ) {
            let mut c0 = [0u32; 32];
            let mut c1 = [0u32; 32];
            let mut c2 = [0u32; 32];
            let mut c3 = [0u32; 32];
            let dl = dict_len as u16;
            let n = slice.len();
            let mut nulls = 0u64;
            let mut base = 0usize;
            for chunk in valid.chunks().iter_padded() {
                let rem = n - base;
                if rem >= 64 {
                    if chunk == u64::MAX {
                        let s = &slice[base..base + 64];
                        let mut i = 0;
                        while i < 64 {
                            c0[(s[i].min(dl) as usize) & 31] += 1;
                            c1[(s[i + 1].min(dl) as usize) & 31] += 1;
                            c2[(s[i + 2].min(dl) as usize) & 31] += 1;
                            c3[(s[i + 3].min(dl) as usize) & 31] += 1;
                            i += 4;
                        }
                    } else if chunk == 0 {
                        nulls += 64;
                    } else {
                        nulls += u64::from(64 - chunk.count_ones());
                        let mut w = chunk;
                        while w != 0 {
                            let b = w.trailing_zeros() as usize;
                            c0[(slice[base + b].min(dl) as usize) & 31] += 1;
                            w &= w - 1;
                        }
                    }
                    base += 64;
                } else {
                    let mask = if rem == 64 {
                        u64::MAX
                    } else {
                        (1u64 << rem) - 1
                    };
                    let mut w = chunk & mask;
                    nulls += (rem as u64) - u64::from(w.count_ones());
                    while w != 0 {
                        let b = w.trailing_zeros() as usize;
                        c0[(slice[base + b].min(dl) as usize) & 31] += 1;
                        w &= w - 1;
                    }
                    break;
                }
            }
            for i in 0..=dict_len {
                out[i] += u64::from(c0[i]) + u64::from(c1[i]) + u64::from(c2[i]) + u64::from(c3[i]);
            }
            out[dict_len] += nulls;
        }

        #[inline(never)]
        fn hist_small_u16_nullable(
            slice: &[u16],
            valid: &vortex_buffer::BitBuffer,
            dict_len: usize,
            out: &mut [u64],
        ) {
            let mut c0 = [0u32; 256];
            let dl = dict_len as u16;
            let mut valid_count = 0u64;
            for idx in valid.set_indices() {
                c0[(slice[idx].min(dl) as usize) & 0xff] += 1;
                valid_count += 1;
            }
            for i in 0..=dict_len {
                out[i] += u64::from(c0[i]);
            }
            out[dict_len] += (slice.len() as u64).saturating_sub(valid_count);
        }

        if all_valid && dict_len < 256 && codes_prim.ptype() == PType::U8 {
            hist_small_u8(codes_prim.as_slice::<u8>(), dict_len, &mut group_counts);
        } else if all_valid
            && dict_len < 32
            && codes_prim.ptype() == PType::U16
            && n < (u32::MAX as usize)
        {
            hist_tiny_u16(codes_prim.as_slice::<u16>(), dict_len, &mut group_counts);
        } else if all_valid
            && dict_len < 256
            && codes_prim.ptype() == PType::U16
            && n < (u32::MAX as usize)
        {
            hist_small_u16(codes_prim.as_slice::<u16>(), dict_len, &mut group_counts);
        } else if !all_valid
            && dict_len < 32
            && codes_prim.ptype() == PType::U16
            && n < (u32::MAX as usize)
        {
            let bits = codes_valid.to_bit_buffer();
            hist_tiny_u16_nullable(
                codes_prim.as_slice::<u16>(),
                &bits,
                dict_len,
                &mut group_counts,
            );
        } else if !all_valid
            && dict_len < 256
            && codes_prim.ptype() == PType::U16
            && n < (u32::MAX as usize)
        {
            let bits = codes_valid.to_bit_buffer();
            hist_small_u16_nullable(
                codes_prim.as_slice::<u16>(),
                &bits,
                dict_len,
                &mut group_counts,
            );
        } else {
            match_each_integer_ptype!(codes_prim.ptype(), |C| {
                let slice = codes_prim.as_slice::<C>();
                if all_valid {
                    for &c in slice {
                        let s = (c as usize).min(dict_len);
                        group_counts[s] += 1;
                    }
                } else {
                    for (row, &c) in slice.iter().enumerate() {
                        let s = if codes_valid.value(row) {
                            (c as usize).min(dict_len)
                        } else {
                            dict_len
                        };
                        group_counts[s] += 1;
                    }
                }
            });
        }
    } else {
        // First pass: map each row to its dense slot index (`0..=dict_len`) and count rows per slot.
        match_each_integer_ptype!(codes_prim.ptype(), |C| {
            let slice = codes_prim.as_slice::<C>();
            if all_valid {
                for &c in slice {
                    let s = (c as usize).min(dict_len);
                    group_counts[s] += 1;
                    row_slots.push(s as u32);
                }
            } else {
                for (row, &c) in slice.iter().enumerate() {
                    let s = if codes_valid.value(row) {
                        (c as usize).min(dict_len)
                    } else {
                        dict_len
                    };
                    group_counts[s] += 1;
                    row_slots.push(s as u32);
                }
            }
        });
    }

    let hit_codes: Vec<u32> = (0..dict_len)
        .filter(|&i| group_counts[i] > 0)
        .map(|i| i as u32)
        .collect();
    let saw_null = group_counts[dict_len] > 0;
    let mut active_slots: Vec<usize> = hit_codes.iter().map(|&c| c as usize).collect();
    if saw_null {
        active_slots.push(dict_len);
    }

    let key_col = if hit_codes.len() == dict_len && !saw_null {
        if values.dtype() == dict.dtype() {
            values
        } else {
            values.cast(dict.dtype().clone())?
        }
    } else {
        materialize_dict_hit_keys(&values, &hit_codes, saw_null, dict.dtype())?
    };
    let out_len = active_slots.len();
    let mut cols = Vec::with_capacity(1 + aggs.len());
    cols.push(key_col);

    for (kind, input_arr, out_dt) in agg_inputs {
        let col = accumulate_slots(
            &kind,
            input_arr,
            &row_slots,
            &group_counts,
            &active_slots,
            num_slots,
            &out_dt,
            ctx,
        )?;
        cols.push(col);
    }

    let names = group_by_field_names(1, aggs.len());
    Ok(Some(
        StructArray::try_new(names, cols, out_len, Validity::NonNullable)?.into_array(),
    ))
}

fn try_eval_primitive_key_group_by(
    batch: &ArrayRef,
    key_arr: &ArrayRef,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let prim = key_arr.clone().execute::<PrimitiveArray>(ctx)?;
    let ptype = prim.ptype();
    if !matches!(
        ptype,
        PType::I8
            | PType::I16
            | PType::I32
            | PType::I64
            | PType::U8
            | PType::U16
            | PType::U32
            | PType::U64
    ) {
        return Ok(None);
    }

    let mut agg_inputs: Vec<(FastAggKind, Option<ArrayRef>, DType)> =
        Vec::with_capacity(aggs.len());
    for req in aggs {
        let input_arr = match &req.input {
            None => None,
            Some(inp) => Some(eval_expr_preserving_encoding(batch, inp)?),
        };
        let input_dt = input_arr
            .as_ref()
            .map_or_else(|| req.input_dtype(), |a| a.dtype().clone());
        let Some(kind) = FastAggKind::classify(req, &input_dt) else {
            return Ok(None);
        };
        let out_dt = kind.output_dtype(req, &input_dt);
        agg_inputs.push((kind, input_arr, out_dt));
    }

    let n = prim.len();
    let valid = array_validity_mask(prim.validity()?, n, ctx)?;
    let all_valid = valid.all_true();
    let mut map: FxHashMap<u64, u32> = FxHashMap::default();
    let mut key_first_row: Vec<u32> = Vec::new();
    let mut group_counts: Vec<u64> = Vec::new();
    let mut null_slot: Option<u32> = None;
    let mut row_slots: Vec<u32> = Vec::with_capacity(n);

    // Check high-cardinality bailout at row 1024 so high-cardinality columns like UserID don't
    // pay double hash-table overhead before DataFusion's Final hash-aggregate.
    let bailout_check = 1024usize;
    let mut bailed = false;

    match_each_integer_ptype!(ptype, |K| {
        let slice = prim.as_slice::<K>();
        for (row, &val) in slice.iter().enumerate() {
            if row == bailout_check && map.len() > (bailout_check * 3 / 4) {
                bailed = true;
                break;
            }
            let slot = if !all_valid && !valid.value(row) {
                if let Some(s) = null_slot {
                    group_counts[s as usize] += 1;
                    s
                } else {
                    let s = group_counts.len() as u32;
                    null_slot = Some(s);
                    key_first_row.push(row as u32);
                    group_counts.push(1);
                    s
                }
            } else {
                #[allow(clippy::unnecessary_cast)]
                let bits = val as u64;
                if let Some(&s) = map.get(&bits) {
                    group_counts[s as usize] += 1;
                    s
                } else {
                    let s = group_counts.len() as u32;
                    map.insert(bits, s);
                    key_first_row.push(row as u32);
                    group_counts.push(1);
                    s
                }
            };
            row_slots.push(slot);
        }
    });

    if bailed {
        return Ok(None);
    }

    let num_groups = group_counts.len();
    let active_slots: Vec<usize> = (0..num_groups).collect();
    let take_idx = PrimitiveArray::from_iter(key_first_row).into_array();
    let key_col = prim.into_array().take(take_idx)?;

    let mut cols = Vec::with_capacity(1 + aggs.len());
    cols.push(key_col);

    for (kind, input_arr, out_dt) in agg_inputs {
        let col = accumulate_slots(
            &kind,
            input_arr,
            &row_slots,
            &group_counts,
            &active_slots,
            num_groups,
            &out_dt,
            ctx,
        )?;
        cols.push(col);
    }

    let names = group_by_field_names(1, aggs.len());
    Ok(Some(
        StructArray::try_new(names, cols, num_groups, Validity::NonNullable)?.into_array(),
    ))
}

fn try_eval_utf8_key_group_by(
    batch: &ArrayRef,
    key_arr: &ArrayRef,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let mut agg_inputs: Vec<(FastAggKind, Option<ArrayRef>, DType)> =
        Vec::with_capacity(aggs.len());
    for req in aggs {
        let input_arr = match &req.input {
            None => None,
            Some(inp) => Some(eval_expr_preserving_encoding(batch, inp)?),
        };
        let input_dt = input_arr
            .as_ref()
            .map_or_else(|| req.input_dtype(), |a| a.dtype().clone());
        let Some(kind) = FastAggKind::classify(req, &input_dt) else {
            return Ok(None);
        };
        let out_dt = kind.output_dtype(req, &input_dt);
        agg_inputs.push((kind, input_arr, out_dt));
    }

    let views_arr = key_arr.clone().execute::<VarBinViewArray>(ctx)?;
    let n = views_arr.len();
    let valid = array_validity_mask(views_arr.validity()?, n, ctx)?;
    let all_valid = valid.all_true();
    let resolved = views_arr.resolved_views();

    let row_count_only = agg_inputs
        .iter()
        .all(|(kind, _, _)| matches!(kind, FastAggKind::RowCount));
    let mut map: FxHashMap<&[u8], u32> = FxHashMap::default();
    let mut key_first_row: Vec<u32> = Vec::new();
    let mut group_counts: Vec<u64> = Vec::new();
    let mut null_slot: Option<u32> = None;
    let mut row_slots: Vec<u32> = if row_count_only {
        Vec::new()
    } else {
        Vec::with_capacity(n)
    };

    let bailout_check = 1024usize;
    let max_groups = 4096usize;
    let mut bailed = false;

    if row_count_only && all_valid {
        // Fast zero-hash, zero-row_slots path for very low-cardinality VarBinView GROUP BY
        // (e.g., <= 8 distinct keys per chunk); spills seamlessly into FxHashMap if > 8 keys.
        const INLINE_CAP: usize = 8;
        let mut small_keys: [&[u8]; INLINE_CAP] = [&[]; INLINE_CAP];
        let mut small_cnts: [u64; INLINE_CAP] = [0; INLINE_CAP];
        let mut small_first: [u32; INLINE_CAP] = [0; INLINE_CAP];
        let mut small_len: usize = 0;
        let mut use_map = false;

        for row in 0..n {
            let bytes = resolved.bytes(row);
            if !use_map {
                let mut hit = usize::MAX;
                for (k, &sk) in small_keys.iter().enumerate().take(small_len) {
                    if sk == bytes {
                        hit = k;
                        break;
                    }
                }
                if hit != usize::MAX {
                    small_cnts[hit] += 1;
                    continue;
                }
                if small_len < INLINE_CAP {
                    small_keys[small_len] = bytes;
                    small_cnts[small_len] = 1;
                    small_first[small_len] = row as u32;
                    small_len += 1;
                    continue;
                }
                // Spill inline table into FxHashMap.
                for k in 0..small_len {
                    map.insert(small_keys[k], k as u32);
                    key_first_row.push(small_first[k]);
                    group_counts.push(small_cnts[k]);
                }
                use_map = true;
            }
            if row == bailout_check && map.len() > (bailout_check * 3 / 4) {
                bailed = true;
                break;
            }
            if let Some(&s) = map.get(bytes) {
                group_counts[s as usize] += 1;
            } else {
                if group_counts.len() >= max_groups {
                    bailed = true;
                    break;
                }
                let s = group_counts.len() as u32;
                map.insert(bytes, s);
                key_first_row.push(row as u32);
                group_counts.push(1);
            }
        }
        if !use_map && !bailed {
            for k in 0..small_len {
                key_first_row.push(small_first[k]);
                group_counts.push(small_cnts[k]);
            }
        }
    } else {
        for row in 0..n {
            if row == bailout_check && map.len() > (bailout_check * 3 / 4) {
                bailed = true;
                break;
            }
            let slot = if !all_valid && !valid.value(row) {
                if let Some(s) = null_slot {
                    group_counts[s as usize] += 1;
                    s
                } else {
                    let s = group_counts.len() as u32;
                    null_slot = Some(s);
                    key_first_row.push(row as u32);
                    group_counts.push(1);
                    s
                }
            } else {
                let bytes = resolved.bytes(row);
                if let Some(&s) = map.get(bytes) {
                    group_counts[s as usize] += 1;
                    s
                } else {
                    if group_counts.len() >= max_groups {
                        bailed = true;
                        break;
                    }
                    let s = group_counts.len() as u32;
                    map.insert(bytes, s);
                    key_first_row.push(row as u32);
                    group_counts.push(1);
                    s
                }
            };
            if !row_count_only {
                row_slots.push(slot);
            }
        }
    }

    if bailed {
        return Ok(None);
    }

    let num_groups = group_counts.len();
    let active_slots: Vec<usize> = (0..num_groups).collect();
    let take_idx = PrimitiveArray::from_iter(key_first_row).into_array();
    let key_col = views_arr.into_array().take(take_idx)?;

    let mut cols = Vec::with_capacity(1 + aggs.len());
    cols.push(key_col);

    for (kind, input_arr, out_dt) in agg_inputs {
        let col = accumulate_slots(
            &kind,
            input_arr,
            &row_slots,
            &group_counts,
            &active_slots,
            num_groups,
            &out_dt,
            ctx,
        )?;
        cols.push(col);
    }

    let names = group_by_field_names(1, aggs.len());
    Ok(Some(
        StructArray::try_new(names, cols, num_groups, Validity::NonNullable)?.into_array(),
    ))
}

fn materialize_dict_hit_keys(
    values: &ArrayRef,
    hit_codes: &[u32],
    saw_null: bool,
    out_dtype: &DType,
) -> VortexResult<ArrayRef> {
    let taken = if hit_codes.is_empty() {
        None
    } else {
        let idx = PrimitiveArray::from_iter(hit_codes.iter().copied()).into_array();
        Some(values.take(idx)?)
    };
    let out = match (taken, saw_null) {
        (Some(arr), false) => arr,
        (None, true) => ConstantArray::new(Scalar::null(out_dtype.as_nullable()), 1).into_array(),
        (None, false) => ConstantArray::new(Scalar::default_value(out_dtype), 0).into_array(),
        (Some(arr), true) => {
            let nullable_dt = out_dtype.as_nullable();
            let left = if arr.dtype() == &nullable_dt {
                arr
            } else {
                arr.cast(nullable_dt.clone())?
            };
            let right = ConstantArray::new(Scalar::null(nullable_dt.clone()), 1).into_array();
            ChunkedArray::try_new(vec![left, right], nullable_dt)?.into_array()
        }
    };
    if out.dtype() == out_dtype {
        Ok(out)
    } else {
        out.cast(out_dtype.clone())
    }
}

#[expect(clippy::too_many_arguments)]
fn accumulate_slots(
    kind: &FastAggKind,
    input_arr: Option<ArrayRef>,
    row_slots: &[u32],
    group_counts: &[u64],
    active_slots: &[usize],
    num_slots: usize,
    out_dt: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let out_len = active_slots.len();
    match kind {
        FastAggKind::RowCount => {
            let vals: Vec<u64> = active_slots.iter().map(|&s| group_counts[s]).collect();
            Ok(PrimitiveArray::from_iter(vals).into_array())
        }
        FastAggKind::CountExpr => {
            let arr = input_arr
                .ok_or_else(|| vortex_error::vortex_err!("CountExpr requires input_arr"))?;
            let vmask = array_validity_mask(arr.validity()?, arr.len(), ctx)?;
            if vmask.all_true() {
                let vals: Vec<u64> = active_slots.iter().map(|&s| group_counts[s]).collect();
                return Ok(PrimitiveArray::from_iter(vals).into_array());
            }
            let mut counts = vec![0u64; num_slots];
            for (row, &slot) in row_slots.iter().enumerate() {
                if vmask.value(row) {
                    counts[slot as usize] += 1;
                }
            }
            let vals: Vec<u64> = active_slots.iter().map(|&s| counts[s]).collect();
            Ok(PrimitiveArray::from_iter(vals).into_array())
        }
        FastAggKind::SumI64 => {
            let prim = input_arr
                .ok_or_else(|| vortex_error::vortex_err!("SumI64 requires input_arr"))?
                .execute::<PrimitiveArray>(ctx)?;
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
            let all_valid = vmask.all_true();
            let mut sums = vec![0i64; num_slots];
            let mut has_val = vec![false; num_slots];
            macro_rules! accum_i64 {
                ($T:ty) => {{
                    let slice = prim.as_slice::<$T>();
                    if all_valid {
                        for (&v, &slot) in slice.iter().zip(row_slots.iter()) {
                            let s = slot as usize;
                            sums[s] = sums[s].checked_add(i64::from(v)).ok_or_else(|| {
                                vortex_error::vortex_err!("Arithmetic overflow in SUM aggregate")
                            })?;
                            has_val[s] = true;
                        }
                    } else {
                        for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                            if vmask.value(row) {
                                let s = slot as usize;
                                sums[s] = sums[s].checked_add(i64::from(v)).ok_or_else(|| {
                                    vortex_error::vortex_err!(
                                        "Arithmetic overflow in SUM aggregate"
                                    )
                                })?;
                                has_val[s] = true;
                            }
                        }
                    }
                }};
            }
            match prim.ptype() {
                PType::I8 => accum_i64!(i8),
                PType::I16 => accum_i64!(i16),
                PType::I32 => accum_i64!(i32),
                PType::I64 => accum_i64!(i64),
                other => vortex_bail!("Unexpected ptype {other} for SumI64"),
            }
            let vals: Vec<Option<i64>> = active_slots
                .iter()
                .map(|&s| has_val[s].then_some(sums[s]))
                .collect();
            Ok(PrimitiveArray::from_option_iter(vals).into_array())
        }
        FastAggKind::SumU64 => {
            let prim = input_arr
                .ok_or_else(|| vortex_error::vortex_err!("SumU64 requires input_arr"))?
                .execute::<PrimitiveArray>(ctx)?;
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
            let all_valid = vmask.all_true();
            let mut sums = vec![0u64; num_slots];
            let mut has_val = vec![false; num_slots];
            macro_rules! accum_u64 {
                ($T:ty) => {{
                    let slice = prim.as_slice::<$T>();
                    if all_valid {
                        for (&v, &slot) in slice.iter().zip(row_slots.iter()) {
                            let s = slot as usize;
                            sums[s] = sums[s].checked_add(u64::from(v)).ok_or_else(|| {
                                vortex_error::vortex_err!("Arithmetic overflow in SUM aggregate")
                            })?;
                            has_val[s] = true;
                        }
                    } else {
                        for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                            if vmask.value(row) {
                                let s = slot as usize;
                                sums[s] = sums[s].checked_add(u64::from(v)).ok_or_else(|| {
                                    vortex_error::vortex_err!(
                                        "Arithmetic overflow in SUM aggregate"
                                    )
                                })?;
                                has_val[s] = true;
                            }
                        }
                    }
                }};
            }
            match prim.ptype() {
                PType::U8 => accum_u64!(u8),
                PType::U16 => accum_u64!(u16),
                PType::U32 => accum_u64!(u32),
                PType::U64 => accum_u64!(u64),
                other => vortex_bail!("Unexpected ptype {other} for SumU64"),
            }
            let vals: Vec<Option<u64>> = active_slots
                .iter()
                .map(|&s| has_val[s].then_some(sums[s]))
                .collect();
            Ok(PrimitiveArray::from_option_iter(vals).into_array())
        }
        FastAggKind::SumF64 { skip_nans } => {
            let skip_nans = *skip_nans;
            let prim = input_arr
                .ok_or_else(|| vortex_error::vortex_err!("SumF64 requires input_arr"))?
                .execute::<PrimitiveArray>(ctx)?;
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
            let all_valid = vmask.all_true();
            let mut sums = vec![0.0f64; num_slots];
            let mut has_val = vec![false; num_slots];
            macro_rules! accum_f64 {
                ($T:ty) => {{
                    let slice = prim.as_slice::<$T>();
                    for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                        if all_valid || vmask.value(row) {
                            let x = f64::from(v);
                            if skip_nans && x.is_nan() {
                                continue;
                            }
                            let s = slot as usize;
                            sums[s] += x;
                            has_val[s] = true;
                        }
                    }
                }};
            }
            match prim.ptype() {
                PType::F32 => accum_f64!(f32),
                PType::F64 => accum_f64!(f64),
                other => vortex_bail!("Unexpected ptype {other} for SumF64"),
            }
            let vals: Vec<Option<f64>> = active_slots
                .iter()
                .map(|&s| has_val[s].then_some(sums[s]))
                .collect();
            Ok(PrimitiveArray::from_option_iter(vals).into_array())
        }
        FastAggKind::MinI64 | FastAggKind::MaxI64 => {
            let is_min = matches!(kind, FastAggKind::MinI64);
            let raw_in = input_arr
                .ok_or_else(|| vortex_error::vortex_err!("MinMaxI64 requires input_arr"))?;
            let storage_in = if matches!(raw_in.dtype(), DType::Extension(_)) {
                raw_in.execute::<ExtensionArray>(ctx)?.storage().clone()
            } else {
                raw_in
            };
            let prim = storage_in.execute::<PrimitiveArray>(ctx)?;
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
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
                            if !has_val[s] || (is_min && x < ext[s]) || (!is_min && x > ext[s]) {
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
            if let DType::Extension(ext_dt) = out_dt {
                let s_arr = if arr.dtype() == ext_dt.storage_dtype() {
                    arr
                } else {
                    arr.cast(ext_dt.storage_dtype().clone())?
                };
                Ok(ExtensionArray::new(ext_dt.clone(), s_arr).into_array())
            } else if arr.dtype() == out_dt {
                Ok(arr)
            } else {
                arr.cast(out_dt.clone())
            }
        }
        FastAggKind::MinU64 | FastAggKind::MaxU64 => {
            let is_min = matches!(kind, FastAggKind::MinU64);
            let raw_in = input_arr
                .ok_or_else(|| vortex_error::vortex_err!("MinMaxU64 requires input_arr"))?;
            let storage_in = if matches!(raw_in.dtype(), DType::Extension(_)) {
                raw_in.execute::<ExtensionArray>(ctx)?.storage().clone()
            } else {
                raw_in
            };
            let prim = storage_in.execute::<PrimitiveArray>(ctx)?;
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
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
                            if !has_val[s] || (is_min && x < ext[s]) || (!is_min && x > ext[s]) {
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
            if let DType::Extension(ext_dt) = out_dt {
                let s_arr = if arr.dtype() == ext_dt.storage_dtype() {
                    arr
                } else {
                    arr.cast(ext_dt.storage_dtype().clone())?
                };
                Ok(ExtensionArray::new(ext_dt.clone(), s_arr).into_array())
            } else if arr.dtype() == out_dt {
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
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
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
            let _ = out_len;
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
            let vmask = array_validity_mask(prim.validity()?, prim.len(), ctx)?;
            let all_valid = vmask.all_true();
            let mut ext = vec![0.0_f64; num_slots];
            let mut has_val = vec![false; num_slots];
            macro_rules! accum_total_f64 {
                ($T:ty) => {{
                    let slice = prim.as_slice::<$T>();
                    for (row, (&v, &slot)) in slice.iter().zip(row_slots.iter()).enumerate() {
                        if all_valid || vmask.value(row) {
                            let s = slot as usize;
                            let x = f64::from(v);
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
                PType::F32 => accum_total_f64!(f32),
                PType::F64 => accum_total_f64!(f64),
                other => vortex_bail!("Unexpected ptype {other} for TotalMinMaxF64"),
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

fn eval_rowwise_partial_fallback(
    batch: &ArrayRef,
    key_arrays: &[ArrayRef],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
    let names = group_by_field_names(key_arrays.len(), aggs.len());
    let mut cols = Vec::with_capacity(key_arrays.len() + aggs.len());
    for k in key_arrays {
        cols.push(k.clone());
    }
    for req in aggs {
        let Some(inp) = &req.input else {
            cols.push(ConstantArray::new(Scalar::from(1u64), n).into_array());
            continue;
        };
        let val_arr = eval_expr_preserving_encoding(batch, inp)?;
        if req.func.is::<Count>() {
            let vmask = array_validity_mask(val_arr.validity()?, val_arr.len(), ctx)?;
            if vmask.all_true() {
                cols.push(ConstantArray::new(Scalar::from(1u64), n).into_array());
            } else {
                let ones: Vec<u64> = (0..n).map(|i| u64::from(vmask.value(i))).collect();
                cols.push(PrimitiveArray::from_iter(ones).into_array());
            }
        } else {
            let target_dt = req
                .func
                .return_dtype(val_arr.dtype())
                .unwrap_or_else(|| val_arr.dtype().as_nullable());
            let aligned = if val_arr.dtype() == &target_dt {
                val_arr
            } else {
                val_arr.cast(target_dt)?
            };
            let _ = ctx;
            cols.push(aligned);
        }
    }
    Ok(StructArray::try_new(names, cols, n, Validity::NonNullable)?.into_array())
}

/// Finalizes per-zone partial aggregate scalars (returned by [`crate::plan::EvidenceSource::eval_aggregate`])
/// into finalized `return_dtype` scalars via [`super::agg::ScanAggState`] (handling `SumV2` partial
/// struct unpacking and overflow checking).
pub(crate) fn finalize_zone_agg_partials(
    aggs: &[AggRequest],
    zone_partials: &[Option<Scalar>],
) -> VortexResult<Option<Vec<Scalar>>> {
    if aggs.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if zone_partials.len() != aggs.len() || zone_partials.iter().any(Option::is_none) {
        return Ok(None);
    }
    let mut state = super::agg::ScanAggState::try_new(aggs)?;
    for (idx, part_opt) in zone_partials.iter().enumerate() {
        if let Some(partial) = part_opt {
            state.fold_partial(idx, partial)?;
        } else {
            return Ok(None);
        }
    }
    Ok(Some(state.finish()?))
}

/// Evaluates satisfied constant-zone folding for single-key [`crate::plan::Emit::GroupBy`] when
/// every filter conjunct is satisfied on a zone and `min(key) == max(key)` (or `null_count == rows`).
pub(crate) fn try_fold_constant_zone_group(
    zone_rows: u64,
    key_min: Option<&Scalar>,
    key_max: Option<&Scalar>,
    key_null_count: Option<u64>,
    key_dtype: &DType,
    agg_final_scalars: &[Scalar],
) -> Option<(Scalar, Vec<Scalar>)> {
    if zone_rows == 0 {
        return None;
    }
    let key_scalar = match key_null_count {
        Some(nc) if nc == zone_rows => Scalar::null(key_dtype.as_nullable()),
        Some(0) => {
            let mn = key_min?;
            let mx = key_max?;
            if mn.is_null() || mx.is_null() || mn != mx {
                return None;
            }
            mn.clone()
        }
        _ => return None,
    };

    Some((key_scalar, agg_final_scalars.to_vec()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::FutureExt;
    use futures::future::BoxFuture;
    use vortex_array::aggregate_fn::{
        AggregateFnRef, AggregateFnVTableExt, NumericalAggregateOpts,
    };
    use vortex_array::arrays::{DictArray, VarBinViewArray};
    use vortex_expr::{get_item, root};
    use vortex_session::VortexSession;

    use crate::compile::{Blueprint, ZoneStats};
    use crate::io::IoRequest;
    use crate::plan::{
        Emit, EvalCx, EvidenceSource, FieldMask, FieldMaskOps, FieldTable, IoCx, LeafNode, Plan,
        ReadBuffers, RowSet, ShareId, ZoneBounds, ZoneMask,
    };
    use crate::scan::{OrderMode, Progress, Scan};

    use super::*;

    #[derive(Debug)]
    struct PanicLeaf {
        rows: u64,
        dtype: DType,
    }

    impl LeafNode for PanicLeaf {
        fn row_count(&self) -> u64 {
            self.rows
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {
            panic!("PanicLeaf::reads must never be called on 0-I/O fast path");
        }

        fn decode(
            &self,
            _rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            panic!("PanicLeaf::decode must never be called on 0-I/O fast path");
        }
    }

    #[derive(Debug)]
    struct InMemLeaf {
        arr: ArrayRef,
    }

    impl LeafNode for InMemLeaf {
        fn row_count(&self) -> u64 {
            u64::try_from(self.arr.len()).unwrap_or(0)
        }

        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }

        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            if rows.len() == self.row_count() {
                return Ok(self.arr.clone());
            }
            let idx: Vec<u32> = rows
                .to_runs_vec()
                .into_iter()
                .flat_map(|r| r.map(|v| u32::try_from(v).unwrap()))
                .collect();
            self.arr.take(PrimitiveArray::from_iter(idx).into_array())
        }
    }

    #[derive(Debug)]
    struct ColZoneEvidence {
        bounds: ZoneBounds,
        col_dtype: DType,
        zones: Vec<ZoneStats>,
    }

    impl EvidenceSource for ColZoneEvidence {
        fn zone_bounds(&self) -> ZoneBounds {
            self.bounds.clone()
        }

        fn bind_zone_stat(
            &self,
            _input: &BoundExpression,
            agg: &AggregateFnRef,
            stat_dtype: &DType,
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
            let opts: Vec<Option<ZoneStats>> = self.zones.iter().cloned().map(Some).collect();
            let res =
                ZoneStats::bind_stat_array(&opts, &self.bounds, &self.col_dtype, agg, stat_dtype);
            async move { res }.boxed()
        }

        fn eval_aggregate(
            &self,
            req: &AggRequest,
            live_zones: &ZoneMask,
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
            let mut out = Vec::with_capacity(self.bounds.len());
            for z in 0..self.bounds.len() {
                if !live_zones.live.get(z).copied().unwrap_or(false) {
                    out.push(None);
                    continue;
                }
                let zr = self.bounds.range(z).unwrap();
                out.push(req.try_satisfy_from_zone_stats(
                    self.zones.get(z),
                    zr.end - zr.start,
                    Some(&self.col_dtype),
                ));
            }
            async move { Ok(out) }.boxed()
        }
    }

    #[derive(Debug)]
    struct TwoColStruct {
        dtype: DType,
        c0: Arc<Plan>,
        c1: Arc<Plan>,
    }

    impl FieldTable for TwoColStruct {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
                match idx {
                    0 => out.push((0, Arc::clone(&self.c0))),
                    1 => out.push((1, Arc::clone(&self.c1))),
                    _ => {}
                }
            }
            Ok(out)
        }
    }

    #[test]
    fn dict_group_by_and_distinct_match_exact_results() -> VortexResult<()> {
        let session = VortexSession::empty();
        let mut ctx = ExecutionCtx::new(session);

        // Dictionary: ["alpha", "beta", "gamma"] with codes [0, 2, 0, NULL, 2]
        let values = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
        let codes = PrimitiveArray::from_option_iter([Some(0u16), Some(2), Some(0), None, Some(2)])
            .into_array();
        let dict_col = DictArray::try_new(codes, values)?.into_array();
        let vals_col = PrimitiveArray::from_iter([10i16, 20, 30, 5, 40]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![dict_col, vals_col],
            5,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;

        // 1. DISTINCT (aggs = []) -> ["alpha", "gamma", NULL] (3 rows, skips unused "beta")
        let distinct_out =
            eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &[], &mut ctx)?;
        assert_eq!(distinct_out.len(), 3);

        // 2. GROUP BY k: COUNT(*), SUM(v)
        let aggs = vec![
            AggRequest::row_count(),
            AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
        ];
        let gb_out = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?;
        assert_eq!(gb_out.len(), 3);
        let st = gb_out.execute::<StructArray>(&mut ctx)?;
        let counts = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let sums = st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        // Hit order: code 0 ("alpha"): count=2, sum=40; code 2 ("gamma"): count=2, sum=60; NULL: count=1, sum=5.
        assert_eq!(counts.as_slice::<u64>(), &[2, 2, 1]);
        assert_eq!(sums.as_slice::<i64>(), &[40, 60, 5]);
        Ok(())
    }

    #[test]
    fn constant_zone_group_by_folds_with_zero_leaf_io() -> VortexResult<()> {
        let k_dt = DType::Utf8(Nullability::Nullable);
        let v_dt = DType::Primitive(PType::I32, Nullability::Nullable);
        let struct_dt = DType::struct_(
            [("k", k_dt.clone()), ("v", v_dt.clone())],
            Nullability::NonNullable,
        );

        let bounds = ZoneBounds::Fixed {
            zone_len: 100,
            row_count: 200,
        };
        let k_zones = vec![
            ZoneStats {
                min: Some(Scalar::utf8("const_a", Nullability::Nullable)),
                max: Some(Scalar::utf8("const_a", Nullability::Nullable)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            },
            ZoneStats {
                min: None,
                max: None,
                null_count: Some(100),
                nan_count: Some(0),
                is_exact: true,
            },
        ];
        let v_zones = vec![
            ZoneStats {
                min: Some(Scalar::primitive(7i32, Nullability::Nullable)),
                max: Some(Scalar::primitive(7i32, Nullability::Nullable)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            },
            ZoneStats {
                min: None,
                max: None,
                null_count: Some(100),
                nan_count: Some(0),
                is_exact: true,
            },
        ];

        let k_plan = Arc::new(Plan::Indexed {
            data: Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
                rows: 200,
                dtype: k_dt.clone(),
            }))),
            evidence: Arc::new(ColZoneEvidence {
                bounds: bounds.clone(),
                col_dtype: k_dt,
                zones: k_zones,
            }),
        });
        let v_plan = Arc::new(Plan::Indexed {
            data: Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
                rows: 200,
                dtype: v_dt.clone(),
            }))),
            evidence: Arc::new(ColZoneEvidence {
                bounds,
                col_dtype: v_dt,
                zones: v_zones,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 200,
            fields: Arc::new(TwoColStruct {
                dtype: struct_dt.clone(),
                c0: k_plan,
                c1: v_plan,
            }),
        });

        let k_expr = get_item("k", root()).bind(&struct_dt)?;
        let v_expr = get_item("v", root()).bind(&struct_dt)?;
        let bp = Arc::new(Blueprint::compile_emit(
            None,
            Emit::GroupBy {
                keys: vec![k_expr],
                aggs: vec![
                    AggRequest::row_count(),
                    AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
                ],
            },
        ));

        let scan = Scan::open(root_plan, bp, OrderMode::Unordered);
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                Progress::Batch(b) => batches.push(b),
                Progress::Yield => {}
                Progress::Blocked(_) => panic!("unexpected I/O block on 0-I/O constant zone fold"),
                Progress::Done => break,
            }
        }
        assert_eq!(batches.len(), 1);
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
        assert_eq!(st.len(), 2);
        let k_col = st.unmasked_field(0).clone();
        assert_eq!(
            k_col.execute_scalar(0, &mut ctx)?,
            Scalar::utf8("const_a", Nullability::Nullable)
        );
        assert!(k_col.execute_scalar(1, &mut ctx)?.is_null());
        let cnt_col = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(cnt_col.as_slice::<u64>(), &[100, 100]);
        let sum_col = st.unmasked_field(2).clone();
        assert_eq!(
            sum_col.execute_scalar(0, &mut ctx)?,
            Scalar::primitive(700i64, Nullability::Nullable)
        );
        assert!(sum_col.execute_scalar(1, &mut ctx)?.is_null());
        Ok(())
    }

    #[test]
    fn dict_all_values_referenced_distinct_skips_codes_io() -> VortexResult<()> {
        let codes_dt = DType::Primitive(PType::U16, Nullability::NonNullable);
        let vals_arr = VarBinViewArray::from_iter_str(["north", "south", "west"]).into_array();
        let vals_dt = vals_arr.dtype().clone();
        let struct_dt = DType::struct_([("region", vals_dt)], Nullability::NonNullable);

        let dict_plan = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
                rows: 1_000,
                dtype: codes_dt,
            }))),
            Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: vals_arr }))),
            true,
            ShareId(1),
        ));
        let dummy_v = Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
            rows: 1_000,
            dtype: DType::Primitive(PType::I32, Nullability::NonNullable),
        })));
        let root_plan = Arc::new(Plan::Struct {
            row_count: 1_000,
            fields: Arc::new(TwoColStruct {
                dtype: struct_dt.clone(),
                c0: dict_plan,
                c1: dummy_v,
            }),
        });

        let k_expr = get_item("region", root()).bind(&struct_dt)?;
        let bp = Arc::new(Blueprint::compile_emit(
            None,
            Emit::GroupBy {
                keys: vec![k_expr],
                aggs: Vec::new(),
            },
        ));

        let scan = Scan::open(root_plan, bp, OrderMode::Unordered);
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                Progress::Batch(b) => batches.push(b),
                Progress::Yield => {}
                Progress::Blocked(_) => panic!("unexpected I/O block on 0-codes Dict DISTINCT"),
                Progress::Done => break,
            }
        }
        assert_eq!(batches.len(), 1);
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
        assert_eq!(st.len(), 3);
        let k_col = st.unmasked_field(0).clone();
        assert_eq!(
            k_col.execute_scalar(0, &mut ctx)?,
            Scalar::utf8("north", Nullability::NonNullable)
        );
        assert_eq!(
            k_col.execute_scalar(1, &mut ctx)?,
            Scalar::utf8("south", Nullability::NonNullable)
        );
        assert_eq!(
            k_col.execute_scalar(2, &mut ctx)?,
            Scalar::utf8("west", Nullability::NonNullable)
        );
        Ok(())
    }

    #[derive(Debug)]
    struct NullableTwoColStruct {
        dtype: DType,
        c0: Arc<Plan>,
        c1: Arc<Plan>,
        val: Arc<Plan>,
    }

    impl FieldTable for NullableTwoColStruct {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
                match idx {
                    0 => out.push((0, Arc::clone(&self.c0))),
                    1 => out.push((1, Arc::clone(&self.c1))),
                    _ => {}
                }
            }
            Ok(out)
        }

        fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
            Ok(Some(Arc::clone(&self.val)))
        }
    }

    #[test]
    fn sum_i64_and_u64_overflow_returns_err() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());

        // 1. Signed i64 overflow on Dict group key
        {
            let values = VarBinViewArray::from_iter_str(["g0"]).into_array();
            let codes = PrimitiveArray::from_iter([0u16, 0]).into_array();
            let dict_col = DictArray::try_new(codes, values)?.into_array();
            let vals_col = PrimitiveArray::from_iter([i64::MAX, 1i64]).into_array();
            let batch = StructArray::try_new(
                FieldNames::from(["k", "v"]),
                vec![dict_col, vals_col],
                2,
                Validity::NonNullable,
            )?
            .into_array();
            let dt = batch.dtype().clone();
            let k_expr = get_item("k", root()).bind(&dt)?;
            let v_expr = get_item("v", root()).bind(&dt)?;
            let aggs = vec![AggRequest::expr(
                v_expr,
                SumV2.bind(NumericalAggregateOpts::default()),
            )];
            let err = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx).unwrap_err();
            assert!(
                err.to_string()
                    .contains("Arithmetic overflow in SUM aggregate"),
                "unexpected error: {err}"
            );
        }

        // 2. Unsigned u64 overflow on Primitive group key
        {
            let keys_col = PrimitiveArray::from_iter([7u32, 7]).into_array();
            let vals_col = PrimitiveArray::from_iter([u64::MAX, 1u64]).into_array();
            let batch = StructArray::try_new(
                FieldNames::from(["k", "v"]),
                vec![keys_col, vals_col],
                2,
                Validity::NonNullable,
            )?
            .into_array();
            let dt = batch.dtype().clone();
            let k_expr = get_item("k", root()).bind(&dt)?;
            let v_expr = get_item("v", root()).bind(&dt)?;
            let aggs = vec![AggRequest::expr(
                v_expr,
                SumV2.bind(NumericalAggregateOpts::default()),
            )];
            let err = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx).unwrap_err();
            assert!(
                err.to_string()
                    .contains("Arithmetic overflow in SUM aggregate"),
                "unexpected error: {err}"
            );
        }
        Ok(())
    }

    #[test]
    fn nullable_struct_does_not_fold_from_unmasked_child_zone_stats() -> VortexResult<()> {
        let k_dt = DType::Utf8(Nullability::NonNullable);
        let v_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
        let struct_dt = DType::struct_(
            [("k", k_dt.clone()), ("v", v_dt.clone())],
            Nullability::Nullable,
        );
        let bounds = ZoneBounds::Fixed {
            zone_len: 4,
            row_count: 4,
        };
        let k_zones = vec![ZoneStats {
            min: Some(Scalar::utf8("const_a", Nullability::NonNullable)),
            max: Some(Scalar::utf8("const_a", Nullability::NonNullable)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }];
        let v_zones = vec![ZoneStats {
            min: Some(Scalar::primitive(10i32, Nullability::NonNullable)),
            max: Some(Scalar::primitive(10i32, Nullability::NonNullable)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }];
        let k_arr = VarBinViewArray::from_iter_str(["const_a"; 4]).into_array();
        let v_arr = PrimitiveArray::from_iter([10i32; 4]).into_array();
        let val_arr = BoolArray::from_iter([true, false, true, false]).into_array();

        let k_plan = Arc::new(Plan::Indexed {
            data: Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: k_arr }))),
            evidence: Arc::new(ColZoneEvidence {
                bounds: bounds.clone(),
                col_dtype: k_dt,
                zones: k_zones,
            }),
        });
        let v_plan = Arc::new(Plan::Indexed {
            data: Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: v_arr }))),
            evidence: Arc::new(ColZoneEvidence {
                bounds,
                col_dtype: v_dt,
                zones: v_zones,
            }),
        });
        let val_plan = Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: val_arr })));
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableTwoColStruct {
                dtype: struct_dt.clone(),
                c0: k_plan,
                c1: v_plan,
                val: val_plan,
            }),
        });

        let k_expr = get_item("k", root()).bind(&struct_dt)?;
        let v_expr = get_item("v", root()).bind(&struct_dt)?;
        let bp = Arc::new(Blueprint::compile_emit(
            None,
            Emit::GroupBy {
                keys: vec![k_expr],
                aggs: vec![
                    AggRequest::row_count(),
                    AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
                ],
            },
        ));

        let scan = Scan::open(root_plan, bp, OrderMode::Unordered);
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                Progress::Batch(b) => batches.push(b),
                Progress::Yield => {}
                Progress::Blocked(_) => panic!("unexpected I/O block"),
                Progress::Done => break,
            }
        }
        assert_eq!(batches.len(), 1);
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
        // Must NOT fold into 1 group of ("const_a", count=4, sum=40)!
        let mut non_null_sum = 0i64;
        let mut null_key_rows = 0u64;
        let k_col = st.unmasked_field(0).clone();
        let cnt_col = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let sum_col = st.unmasked_field(2).clone();
        for i in 0..st.len() {
            let k_sc = k_col.execute_scalar(i, &mut ctx)?;
            let cnt = cnt_col.as_slice::<u64>()[i];
            let s_sc = sum_col.execute_scalar(i, &mut ctx)?;
            if k_sc.is_null() {
                null_key_rows += cnt;
                assert!(s_sc.is_null());
            } else {
                non_null_sum += s_sc.as_primitive().typed_value::<i64>().unwrap();
            }
        }
        assert_eq!(non_null_sum, 20);
        assert_eq!(null_key_rows, 2);
        Ok(())
    }

    #[test]
    fn float_min_max_sum_nan_and_skip_nans_are_order_independent() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());

        for vals in [[1.0f64, f64::NAN], [f64::NAN, 1.0f64]] {
            let keys_col = PrimitiveArray::from_iter([1i32, 1]).into_array();
            let vals_col = PrimitiveArray::from_iter(vals).into_array();
            let batch = StructArray::try_new(
                FieldNames::from(["k", "v"]),
                vec![keys_col, vals_col],
                2,
                Validity::NonNullable,
            )?
            .into_array();
            let dt = batch.dtype().clone();
            let k_expr = get_item("k", root()).bind(&dt)?;
            let v_expr = get_item("v", root()).bind(&dt)?;

            // 1. skip_nans = false -> NaN propagates deterministically regardless of row order.
            let aggs_nan = vec![
                AggRequest::expr(
                    v_expr.clone(),
                    Min.bind(NumericalAggregateOpts { skip_nans: false }),
                ),
                AggRequest::expr(
                    v_expr.clone(),
                    Max.bind(NumericalAggregateOpts { skip_nans: false }),
                ),
                AggRequest::expr(
                    v_expr.clone(),
                    SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
                ),
            ];
            let out_nan =
                eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &aggs_nan, &mut ctx)?
                    .execute::<StructArray>(&mut ctx)?;
            assert_eq!(out_nan.len(), 1);
            for col_idx in [1usize, 2, 3] {
                let sc = out_nan
                    .unmasked_field(col_idx)
                    .execute_scalar(0, &mut ctx)?;
                assert!(
                    sc.as_primitive().typed_value::<f64>().unwrap().is_nan(),
                    "expected NaN at col {col_idx} for order {vals:?}, got {sc}"
                );
            }

            // 2. skip_nans = true -> ignores NaN and returns 1.0 in both orders.
            let aggs_skip = vec![
                AggRequest::expr(
                    v_expr.clone(),
                    Min.bind(NumericalAggregateOpts { skip_nans: true }),
                ),
                AggRequest::expr(
                    v_expr.clone(),
                    Max.bind(NumericalAggregateOpts { skip_nans: true }),
                ),
                AggRequest::expr(
                    v_expr,
                    SumV2.bind(NumericalAggregateOpts { skip_nans: true }),
                ),
            ];
            let out_skip = eval_group_by_chunk(&batch, &[k_expr], &aggs_skip, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            assert_eq!(out_skip.len(), 1);
            for col_idx in [1usize, 2, 3] {
                let sc = out_skip
                    .unmasked_field(col_idx)
                    .execute_scalar(0, &mut ctx)?;
                assert_eq!(sc.as_primitive().typed_value::<f64>(), Some(1.0));
            }
        }
        Ok(())
    }

    #[test]
    fn dict_u16_nullable_chunked_and_low_card_varbinview_count_star() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());

        // 1. Nullable u16 DictArray (> 64 rows to exercise 64-bit word loop + tail, with NULLs
        //    and an unreferenced dictionary entry).
        let values =
            VarBinViewArray::from_iter_str(["alpha", "beta", "unused", "gamma"]).into_array();
        let mut code_vec: Vec<Option<u16>> = Vec::with_capacity(140);
        let mut expected: std::collections::BTreeMap<Option<String>, u64> = Default::default();
        for i in 0..140usize {
            let entry = if i % 7 == 0 {
                None
            } else {
                let c = match i % 3 {
                    0 => 0u16,
                    1 => 1u16,
                    _ => 3u16,
                };
                Some(c)
            };
            code_vec.push(entry);
            let key = entry.map(|c| match c {
                0 => "alpha".to_owned(),
                1 => "beta".to_owned(),
                _ => "gamma".to_owned(),
            });
            *expected.entry(key).or_insert(0) += 1;
        }
        let codes = PrimitiveArray::from_option_iter(code_vec).into_array();
        let dict = DictArray::try_new(codes, values)?.into_array();
        let batch = StructArray::from_fields(&[("k", dict.clone())])?.into_array();
        let k_expr = get_item("k", root()).bind(batch.dtype())?;
        let aggs = vec![AggRequest::row_count()];

        let out = eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let out_keys = out
            .unmasked_field(0)
            .clone()
            .execute::<VarBinViewArray>(&mut ctx)?;
        let out_cnts = out
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let mut actual: std::collections::BTreeMap<Option<String>, u64> = Default::default();
        let vm = array_validity_mask(out_keys.validity()?, out.len(), &mut ctx)?;
        let rv = out_keys.resolved_views();
        for (i, &c) in out_cnts.as_slice::<u64>().iter().enumerate() {
            let k = if vm.value(i) {
                Some(std::str::from_utf8(rv.bytes(i)).unwrap().to_owned())
            } else {
                None
            };
            actual.insert(k, c);
        }
        assert_eq!(actual, expected);

        // 2. ChunkedArray of DictArrays (2 chunks -> doubles every count).
        let chunked = ChunkedArray::try_new(
            vec![dict.clone(), dict],
            batch
                .dtype()
                .as_struct_fields_opt()
                .unwrap()
                .field("k")
                .unwrap(),
        )?
        .into_array();
        let chunked_batch = StructArray::from_fields(&[("k", chunked)])?.into_array();
        let k_expr2 = get_item("k", root()).bind(chunked_batch.dtype())?;
        let out2 = eval_group_by_chunk(
            &chunked_batch,
            std::slice::from_ref(&k_expr2),
            &aggs,
            &mut ctx,
        )?
        .execute::<StructArray>(&mut ctx)?;
        let out2_keys = out2
            .unmasked_field(0)
            .clone()
            .execute::<VarBinViewArray>(&mut ctx)?;
        let out2_cnts = out2
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let mut actual2: std::collections::BTreeMap<Option<String>, u64> = Default::default();
        let vm2 = array_validity_mask(out2_keys.validity()?, out2.len(), &mut ctx)?;
        let rv2 = out2_keys.resolved_views();
        for (i, &c) in out2_cnts.as_slice::<u64>().iter().enumerate() {
            let k = if vm2.value(i) {
                Some(std::str::from_utf8(rv2.bytes(i)).unwrap().to_owned())
            } else {
                None
            };
            actual2.insert(k, c);
        }
        let expected2: std::collections::BTreeMap<Option<String>, u64> =
            expected.iter().map(|(k, &v)| (k.clone(), v * 2)).collect();
        assert_eq!(actual2, expected2);

        // 3. Low-cardinality VarBinView inline path (<= 8 keys) and spill (> 8 keys).
        for n_distinct in [3usize, 12usize] {
            let strs: Vec<String> = (0..100)
                .map(|i| format!("key_{}", i % n_distinct))
                .collect();
            let vbv = VarBinViewArray::from_iter_str(strs.iter().map(String::as_str)).into_array();
            let vbv_batch = StructArray::from_fields(&[("k", vbv)])?.into_array();
            let k_expr3 = get_item("k", root()).bind(vbv_batch.dtype())?;
            let out3 =
                eval_group_by_chunk(&vbv_batch, std::slice::from_ref(&k_expr3), &aggs, &mut ctx)?
                    .execute::<StructArray>(&mut ctx)?;
            assert_eq!(out3.len(), n_distinct);
            let total: u64 = out3
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<u64>()
                .iter()
                .sum();
            assert_eq!(total, 100);
        }
        Ok(())
    }
}

enum ExtractedDictKey {
    Constant {
        scalar: Scalar,
    },
    Bool {
        codes: Vec<u8>,
        dtype: DType,
    },
    Dict {
        codes: Vec<u32>,
        values: ArrayRef,
        dict_len: usize,
        dtype: DType,
    },
}

fn extract_multi_dict_key(
    arr: &ArrayRef,
    n: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ExtractedDictKey>> {
    if let Some(c) = arr.as_opt::<Constant>() {
        return Ok(Some(ExtractedDictKey::Constant {
            scalar: c.scalar().clone(),
        }));
    }
    if matches!(arr.dtype(), DType::Bool(_)) {
        let bool_arr = arr.clone().execute::<BoolArray>(ctx)?;
        let valid = array_validity_mask(bool_arr.validity()?, n, ctx)?;
        let all_valid = valid.all_true();
        let bits = bool_arr.to_bit_buffer();
        let mut codes = Vec::with_capacity(n);
        if all_valid {
            for row in 0..n {
                codes.push(u8::from(bits.value(row)));
            }
        } else {
            for row in 0..n {
                if valid.value(row) {
                    codes.push(u8::from(bits.value(row)));
                } else {
                    codes.push(2);
                }
            }
        }
        return Ok(Some(ExtractedDictKey::Bool {
            codes,
            dtype: arr.dtype().clone(),
        }));
    }
    if let Some(d) = arr.as_opt::<Dict>() {
        let values = d.values().clone();
        let dict_len = values.len();
        // Ensure code + NULL sentinel fits in 21 bits (`<= 2_097_150`) and reasonable dict size.
        if dict_len > 262_144 {
            return Ok(None);
        }
        let codes_prim = d.codes().clone().execute::<PrimitiveArray>(ctx)?;
        let codes_valid = array_validity_mask(codes_prim.validity()?, n, ctx)?;
        let vals_valid = array_validity_mask(values.validity()?, dict_len, ctx)?;
        let all_codes_valid = codes_valid.all_true();
        let all_vals_valid = vals_valid.all_true();
        let null_slot = u32::try_from(dict_len).unwrap_or(u32::MAX);
        let mut codes = Vec::with_capacity(n);
        match_each_integer_ptype!(codes_prim.ptype(), |C| {
            let slice = codes_prim.as_slice::<C>();
            if all_codes_valid && all_vals_valid {
                for &c in slice {
                    codes.push((c as usize).min(dict_len) as u32);
                }
            } else {
                for (row, &c) in slice.iter().enumerate() {
                    if !all_codes_valid && !codes_valid.value(row) {
                        codes.push(null_slot);
                    } else {
                        let idx = c as usize;
                        if idx < dict_len && (all_vals_valid || vals_valid.value(idx)) {
                            codes.push(idx as u32);
                        } else {
                            codes.push(null_slot);
                        }
                    }
                }
            }
        });
        return Ok(Some(ExtractedDictKey::Dict {
            codes,
            values,
            dict_len,
            dtype: arr.dtype().clone(),
        }));
    }
    Ok(None)
}

fn materialize_multi_dict_key_col(
    key: &ExtractedDictKey,
    slot_codes: &[u32],
    out_len: usize,
) -> VortexResult<ArrayRef> {
    match key {
        ExtractedDictKey::Constant { scalar } => {
            Ok(ConstantArray::new(scalar.clone(), out_len).into_array())
        }
        ExtractedDictKey::Bool { dtype, .. } => {
            let any_null = slot_codes.iter().any(|&c| c >= 2);
            let mut bits = vortex_buffer::BitBufferMut::new_unset(out_len);
            let validity = if any_null {
                let mut vbits = vortex_buffer::BitBufferMut::new_unset(out_len);
                for (i, &c) in slot_codes.iter().enumerate() {
                    if c < 2 {
                        vbits.set(i);
                        if c == 1 {
                            bits.set(i);
                        }
                    }
                }
                Validity::from(vbits.freeze())
            } else {
                for (i, &c) in slot_codes.iter().enumerate() {
                    if c == 1 {
                        bits.set(i);
                    }
                }
                if dtype.is_nullable() {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                }
            };
            Ok(BoolArray::new(bits.freeze(), validity).into_array())
        }
        ExtractedDictKey::Dict {
            values,
            dict_len,
            dtype,
            ..
        } => {
            let null_sentinel = u32::try_from(*dict_len).unwrap_or(u32::MAX);
            let any_null = slot_codes.contains(&null_sentinel);
            let lookup_values = if any_null {
                let nullable_dt = dtype.as_nullable();
                let left = if values.dtype() == &nullable_dt {
                    values.clone()
                } else {
                    values.cast(nullable_dt.clone())?
                };
                let right = ConstantArray::new(Scalar::null(nullable_dt.clone()), 1).into_array();
                ChunkedArray::try_new(vec![left, right], nullable_dt)?.into_array()
            } else {
                values.clone()
            };
            let idx = PrimitiveArray::from_iter(slot_codes.iter().copied()).into_array();
            let taken = lookup_values.take(idx)?;
            if taken.dtype() == dtype {
                Ok(taken)
            } else {
                taken.cast(dtype.clone())
            }
        }
    }
}

fn try_eval_multi_dict_key_group_by(
    batch: &ArrayRef,
    key_arrays: &[ArrayRef],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    let num_keys = key_arrays.len();
    let mut extracted = Vec::with_capacity(num_keys);
    let mut total_flat_slots: usize = 1;
    let mut flat_fits = true;
    let mut strides = Vec::with_capacity(num_keys);
    for ka in key_arrays {
        let Some(k) = extract_multi_dict_key(ka, n, ctx)? else {
            return Ok(None);
        };
        let card = match &k {
            ExtractedDictKey::Constant { .. } => 1usize,
            ExtractedDictKey::Bool { .. } => 3usize,
            ExtractedDictKey::Dict { dict_len, .. } => dict_len + 1,
        };
        strides.push(card);
        if let Some(prod) = total_flat_slots.checked_mul(card)
            && prod <= 65_536
        {
            total_flat_slots = prod;
        } else {
            flat_fits = false;
        }
        extracted.push(k);
    }

    let mut agg_inputs: Vec<(FastAggKind, Option<ArrayRef>, DType)> =
        Vec::with_capacity(aggs.len());
    for req in aggs {
        let input_arr = match &req.input {
            None => None,
            Some(inp) => Some(eval_expr_preserving_encoding(batch, inp)?),
        };
        let input_dt = input_arr
            .as_ref()
            .map_or_else(|| req.input_dtype(), |a| a.dtype().clone());
        let Some(kind) = FastAggKind::classify(req, &input_dt) else {
            return Ok(None);
        };
        let out_dt = kind.output_dtype(req, &input_dt);
        agg_inputs.push((kind, input_arr, out_dt));
    }

    let (row_slots, group_counts, active_slots, num_slots, per_key_codes) = if flat_fits {
        let mut group_counts = vec![0u64; total_flat_slots];
        let mut row_slots = Vec::with_capacity(n);
        for row in 0..n {
            let mut slot = 0usize;
            for (k_idx, key) in extracted.iter().enumerate() {
                let code = match key {
                    ExtractedDictKey::Constant { .. } => 0usize,
                    ExtractedDictKey::Bool { codes, .. } => codes[row] as usize,
                    ExtractedDictKey::Dict { codes, .. } => codes[row] as usize,
                };
                slot = slot * strides[k_idx] + code;
            }
            group_counts[slot] += 1;
            row_slots.push(slot as u32);
        }
        let active_slots: Vec<usize> = (0..total_flat_slots)
            .filter(|&s| group_counts[s] > 0)
            .collect();
        let out_len = active_slots.len();
        let mut per_key_codes: Vec<Vec<u32>> =
            (0..num_keys).map(|_| Vec::with_capacity(out_len)).collect();
        for &slot in &active_slots {
            let mut rem = slot;
            for k_idx in (0..num_keys).rev() {
                let st = strides[k_idx];
                let code = (rem % st) as u32;
                rem /= st;
                per_key_codes[k_idx].push(code);
            }
        }
        (
            row_slots,
            group_counts,
            active_slots,
            total_flat_slots,
            per_key_codes,
        )
    } else {
        // High-cardinality dict combination (e.g. `(low_card_a, low_card_b, trace_id)`):
        // pack 2..=3 dict codes into a single `u64` (21 bits each) or 4 codes (16 bits each)
        // for zero-string-hash partial aggregation!
        let shift = if num_keys <= 3 { 21u32 } else { 16u32 };
        let max_code_allowed = (1usize << shift) - 1;
        if strides.iter().any(|&st| st > max_code_allowed) {
            return Ok(None);
        }
        let mut map: FxHashMap<u64, u32> = FxHashMap::with_capacity_and_hasher(
            (n / 4).min(32_768),
            Default::default(),
        );
        let mut group_counts: Vec<u64> = Vec::with_capacity((n / 4).min(32_768));
        let mut packed_keys: Vec<u64> = Vec::with_capacity((n / 4).min(32_768));
        let mut row_slots: Vec<u32> = Vec::with_capacity(n);
        for row in 0..n {
            let mut packed = 0u64;
            for key in &extracted {
                let code = match key {
                    ExtractedDictKey::Constant { .. } => 0u64,
                    ExtractedDictKey::Bool { codes, .. } => u64::from(codes[row]),
                    ExtractedDictKey::Dict { codes, .. } => u64::from(codes[row]),
                };
                packed = (packed << shift) | code;
            }
            let slot = match map.entry(packed) {
                std::collections::hash_map::Entry::Occupied(e) => {
                    let s = *e.get();
                    group_counts[s as usize] += 1;
                    s
                }
                std::collections::hash_map::Entry::Vacant(e) => {
                    let s = group_counts.len() as u32;
                    e.insert(s);
                    group_counts.push(1);
                    packed_keys.push(packed);
                    s
                }
            };
            row_slots.push(slot);
        }
        let out_len = group_counts.len();
        let active_slots: Vec<usize> = (0..out_len).collect();
        let mask = (1u64 << shift) - 1;
        let mut per_key_codes: Vec<Vec<u32>> =
            (0..num_keys).map(|_| Vec::with_capacity(out_len)).collect();
        for &pk in &packed_keys {
            let mut rem = pk;
            for k_idx in (0..num_keys).rev() {
                per_key_codes[k_idx].push((rem & mask) as u32);
                rem >>= shift;
            }
        }
        (row_slots, group_counts, active_slots, out_len, per_key_codes)
    };

    let out_len = active_slots.len();
    let mut cols = Vec::with_capacity(num_keys + aggs.len());
    for (k_idx, key) in extracted.iter().enumerate() {
        cols.push(materialize_multi_dict_key_col(
            key,
            &per_key_codes[k_idx],
            out_len,
        )?);
    }
    for (kind, input_arr, out_dt) in agg_inputs {
        let col = accumulate_slots(
            &kind,
            input_arr,
            &row_slots,
            &group_counts,
            &active_slots,
            num_slots,
            &out_dt,
            ctx,
        )?;
        cols.push(col);
    }
    let names = group_by_field_names(num_keys, aggs.len());
    Ok(Some(
        StructArray::try_new(names, cols, out_len, Validity::NonNullable)?.into_array(),
    ))
}
