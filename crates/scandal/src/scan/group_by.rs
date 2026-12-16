// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Streaming partial `GROUP BY` and `DISTINCT` execution (`Emit::grouped_aggregate`).
//!
//! Emits `[k0, ..., a0, ...]` with one mergeable Vortex state per measure.
//! A host must merge those states before finalizing. The execution paths are:
//! 1. **0-I/O satisfied constant zones** ([`build_zone_group_batch`]),
//! 2. **`ConstantArray` single-group folding**,
//! 3. **`DictArray` code-indexed accumulation** when code order is safe,
//! 4. **Low-cardinality primitive local partial aggregation** (with automatic high-cardinality
//!    bailout), and
//! 5. **Exact 1-row streaming-partial fallback** for arbitrary keys/aggregates.

mod dictionary;
mod fast;
mod groups;
mod multikey;
mod sums;

use dictionary::try_eval_dict_key_group_by;
use fast::FastAggKind;
use groups::{Slots, singleton_groups};
use multikey::{try_eval_direct_array_group_by, try_eval_multikey_group_by};

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::ExtensionArray;
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    ChunkedArray, Constant, ConstantArray, Dict, PrimitiveArray, Struct, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldName, FieldNames, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{
    ArrayRef, ArrayView, Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype,
};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_temporal::datetime::AnyTemporal;

use crate::compile::apply_bound_rebound;
use crate::plan::BoundFieldExt;
use crate::plan::{AggRequest, TotalOrderFloatExtremum};

fn output_dtype(req: &AggRequest) -> VortexResult<DType> {
    req.partial_dtype().ok_or_else(|| {
        vortex_err!(
            "unsupported aggregate {:?} over {}",
            req.func(),
            req.input_dtype()
        )
    })
}

/// Output `Struct` `FieldNames` (`k0..kK`, `a0..aM`) for a [`crate::plan::Emit::grouped_aggregate`] batch.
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
/// (`rows`: list of `(key_scalar, agg_partial_scalars)` with 0 leaf I/O).
pub fn build_zone_group_batch(
    key_dtype: &DType,
    aggs: &[AggRequest],
    rows: &[(Scalar, Vec<Scalar>)],
) -> VortexResult<ArrayRef> {
    if rows.iter().any(|(_, values)| values.len() != aggs.len()) {
        vortex_bail!("grouped zone partials do not match aggregate count");
    }
    let n = rows.len();
    let names = group_by_field_names(1, aggs.len());
    if n == 0 {
        let mut cols = Vec::with_capacity(1 + aggs.len());
        cols.push(Canonical::try_empty(key_dtype)?.into_array());
        for req in aggs {
            let dt = output_dtype(req)?;
            cols.push(Canonical::try_empty(&dt)?.into_array());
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
        let dt = output_dtype(req)?;
        let mut chunks: Vec<ArrayRef> = rows
            .iter()
            .map(|(_, a_vals)| {
                let sc = &a_vals[a_idx];
                let aligned = if sc.dtype() == &dt {
                    sc.clone()
                } else if sc.dtype().eq_ignore_nullability(&dt) {
                    sc.cast(&dt)?
                } else {
                    vortex_bail!(
                        "invalid grouped partial for slot {a_idx}: expected {dt}, got {}",
                        sc.dtype()
                    );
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
        vortex_bail!("grouped aggregation requires at least one key");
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
        let temporal = matches!(key_arr.dtype(), DType::Extension(ext)
            if ext.metadata_opt::<AnyTemporal>().is_some());
        let extension = key_arr.as_opt::<Extension>();
        let storage = if temporal && let Some(ext) = extension.as_ref() {
            ext.storage_array()
        } else {
            key_arr
        };
        if let Some(dict_key) = storage.as_opt::<Dict>()
            && let Some(out) =
                try_eval_dict_key_group_by(batch, dict_key, key_arr.dtype(), aggs, ctx)?
        {
            return Ok(out);
        }
        if (matches!(key_arr.dtype(), DType::Primitive(..)) || temporal)
            && let Some(out) = try_eval_primitive_key_group_by(batch, key_arr, aggs, ctx)?
        {
            return Ok(out);
        }
    }

    if (2..=4).contains(&key_arrays.len())
        && let Some(out) = try_eval_multikey_group_by(batch, &key_arrays, aggs, ctx)?
    {
        return Ok(out);
    }

    // Exact residual streaming-partial fallback (1 partial row per input row).
    singleton_groups(batch, key_arrays, aggs, ctx)
}

fn build_empty_group_batch(
    keys: &[BoundExpression],
    aggs: &[AggRequest],
) -> VortexResult<ArrayRef> {
    let names = group_by_field_names(keys.len(), aggs.len());
    let mut cols = Vec::with_capacity(keys.len() + aggs.len());
    for k in keys {
        cols.push(Canonical::try_empty(k.dtype())?.into_array());
    }
    for req in aggs {
        let dt = output_dtype(req)?;
        cols.push(Canonical::try_empty(&dt)?.into_array());
    }
    Ok(StructArray::try_new(names, cols, 0, Validity::NonNullable)?.into_array())
}

fn eval_expr_preserving_encoding(
    batch: &ArrayRef,
    expr: &BoundExpression,
) -> VortexResult<ArrayRef> {
    let align = |array: ArrayRef| {
        if array.dtype() == expr.dtype() {
            Ok(array)
        } else if array.dtype().eq_ignore_nullability(expr.dtype()) {
            array.cast(expr.dtype().clone())
        } else {
            vortex_bail!(
                "expected grouped input {}, got {}",
                expr.dtype(),
                array.dtype()
            )
        }
    };
    if expr.is_root() {
        return align(batch.clone());
    }
    if let Some(fp) = expr.pure_field_path() {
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
            return align(cur);
        }
    }
    align(apply_bound_rebound(batch.clone(), expr)?)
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

    let mut state = super::agg::AccumulatorSet::try_new(aggs)?;
    state.accumulate_batch(batch, ctx)?;
    for partial in state.export_partials()? {
        let result = partial.ok_or_else(|| vortex_err!("missing grouped aggregate state"))?;
        cols.push(ConstantArray::new(result, 1).into_array());
    }
    Ok(StructArray::try_new(names, cols, 1, Validity::NonNullable)?.into_array())
}

/// Hash temporal keys by their integer storage, retaining the logical type
/// (including time unit and timezone) on the emitted keys.
fn integer_storage(key: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<PrimitiveArray> {
    if matches!(key.dtype(), DType::Extension(_))
        && let Canonical::Extension(ext) = key.clone().execute::<Canonical>(ctx)?
    {
        return ext.storage_array().clone().execute::<PrimitiveArray>(ctx);
    }
    key.clone().execute::<PrimitiveArray>(ctx)
}

fn wrap_storage(key: ArrayRef, dtype: &DType) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = dtype
        && !matches!(key.dtype(), DType::Extension(_))
    {
        return Ok(
            ExtensionArray::try_new(ext.with_nullability(key.dtype().nullability()), key)?
                .into_array(),
        );
    }
    Ok(key)
}

fn try_eval_primitive_key_group_by(
    batch: &ArrayRef,
    key_arr: &ArrayRef,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    if key_arr.len() > u32::MAX as usize {
        return Ok(None);
    }
    let prim = integer_storage(key_arr, ctx)?;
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

    if let Some(out) = try_eval_direct_array_group_by(batch, &prim, key_arr.dtype(), aggs, ctx)? {
        return Ok(Some(out));
    }

    let n = prim.len();
    let valid = prim.validity()?.execute_mask(n, ctx)?;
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
    let key_col = wrap_storage(prim.into_array().take(take_idx)?, key_arr.dtype())?;

    Slots {
        rows: &row_slots,
        counts: &group_counts,
        active: &active_slots,
    }
    .aggregate(batch, key_col, aggs, ctx)
    .map(Some)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod differential;
