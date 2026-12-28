// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Streaming partial `GROUP BY` and `DISTINCT` execution (`Emit::grouped_aggregate`).
//!
//! Emits `[k0, ..., a0, ...]` with one mergeable Vortex state per measure.
//! A host must merge those states before finalizing. The execution paths are:
//! 1. **0-I/O satisfied constant zones** ([`build_zone_group_batch`]),
//! 2. **`ConstantArray` single-group folding**,
//! 3. **`DictArray` code-indexed accumulation** when code order is safe,
//! 4. **Boolean keys** with one slot each for false, true, and null,
//! 5. **Dense integer or columnar hash grouping** (with automatic high-cardinality
//!    bailout), and
//! 6. **Exact 1-row streaming-partial fallback** for arbitrary keys/aggregates.

mod adaptive;
mod chunks;
mod stream;
pub use adaptive::eval_grouped_partials;
mod boolean;
mod dense;
mod dictionary;
mod fast;
mod groups;
mod hashed;
mod partials;
pub use partials::PartialMerger;
mod fused;
mod narrow;
mod scratch;
mod sums;
pub use scratch::GroupScratch;

use dense::try_integer_groups;
use dictionary::try_eval_dict_key_group_by;
use fast::FastAggKind;
use groups::{Slots, singleton_groups};

pub use crate::kernel::cardinality::AtomicGroupByCardinalityPolicy;
#[cfg(test)]
use crate::kernel::cardinality::GroupByCardinalityPolicy;
use crate::morsel::CanonicalSlots;
use vortex_array::arrays::dict::DictArraySlotsExt;

use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::ExtensionArray;
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Chunked, ChunkedArray, Constant, ConstantArray, Dict, PrimitiveArray, Struct, StructArray,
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
use crate::kernel::minute::{Minute, MinuteOp};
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

pub(super) struct GroupByExecOpts<'a> {
    scratch: &'a mut GroupScratch,
    pub(super) slots: Option<&'a CanonicalSlots>,
    pub(super) reorderable_floats: bool,
}

impl AtomicGroupByCardinalityPolicy {
    /// Group one batch into partial states and retain feedback across batches.
    pub fn group(
        &self,
        batch: &ArrayRef,
        keys: &[BoundExpression],
        measures: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        eval_group_by_chunk_with_scan_state(batch, keys, measures, self, None, false, ctx)
    }
}

enum PolicyHandle<'a> {
    #[cfg(test)]
    Local(&'a mut GroupByCardinalityPolicy),
    Shared(&'a AtomicGroupByCardinalityPolicy),
    Adaptive,
}

impl PolicyHandle<'_> {
    #[inline]
    fn should_group(&self) -> bool {
        match self {
            #[cfg(test)]
            Self::Local(p) => p.should_group(),
            Self::Shared(p) => p.should_group(),
            Self::Adaptive => true,
        }
    }

    #[inline]
    fn observe_morsel(&mut self, input_rows: u64, output_groups: u64) {
        match self {
            #[cfg(test)]
            Self::Local(p) => {
                let _ = p.observe_morsel(input_rows, output_groups);
            }
            Self::Adaptive => {}
            Self::Shared(p) => {
                let _ = p.observe_morsel(input_rows, output_groups);
            }
        }
    }
}

/// Evaluates streaming partial `GROUP BY` / `DISTINCT` on a single surviving morsel batch.
#[cfg(test)]
pub fn eval_group_by_chunk(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut policy = GroupByCardinalityPolicy::new();
    eval_group_by_chunk_with_policy(batch, keys, aggs, &mut policy, ctx)
}

/// Evaluates streaming partial `GROUP BY` / `DISTINCT` using a caller-owned sticky adaptive
/// [`GroupByCardinalityPolicy`] across morsels.
#[cfg(test)]
pub fn eval_group_by_chunk_with_policy(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    aggs: &[AggRequest],
    policy: &mut GroupByCardinalityPolicy,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    eval_group_by_chunk_inner(
        batch,
        keys,
        aggs,
        &mut PolicyHandle::Local(policy),
        GroupByExecOpts {
            slots: None,
            reorderable_floats: false,
            scratch: &mut GroupScratch::default(),
        },
        ctx,
    )
}

/// Evaluates streaming partial `GROUP BY` / `DISTINCT` with scan-shared sticky cardinality
/// policy, dictionary hash/distinct cache, and float reorderability configuration.
pub(crate) fn eval_group_by_chunk_with_scan_state(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    aggs: &[AggRequest],
    policy: &AtomicGroupByCardinalityPolicy,
    slots: Option<&CanonicalSlots>,
    reorderable_floats: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    eval_group_by_chunk_inner(
        batch,
        keys,
        aggs,
        &mut PolicyHandle::Shared(policy),
        GroupByExecOpts {
            slots,
            reorderable_floats,
            scratch: &mut GroupScratch::default(),
        },
        ctx,
    )
}

fn eval_group_by_chunk_inner(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    aggs: &[AggRequest],
    policy: &mut PolicyHandle<'_>,
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
    if keys.is_empty() {
        vortex_bail!("grouped aggregation requires at least one key");
    }
    if n == 0 {
        return build_empty_group_batch(keys, aggs);
    }

    if !adaptive::preserves_prefixes(batch, aggs, ctx)? {
        return adaptive::singles(batch, keys, aggs, ctx);
    }

    // A minute ordinal is a lossless key. Use its small integer domain
    // directly and restore timestamp scale on the representative rows.
    if let [key] = keys
        && let Some(op) = key.as_opt::<Minute>()
    {
        let input = eval_expr_preserving_encoding(batch, key.child(0))?;
        let ordinals = op.ordinals(input, ctx)?;
        let mut opts = opts;
        let result = if let Some(out) =
            try_integer_groups(batch, std::slice::from_ref(&ordinals), aggs, &mut opts, ctx)?
        {
            out
        } else {
            eval_group_by_key_arrays(batch, vec![ordinals], aggs, policy, opts, ctx)?
        };
        if *op == MinuteOp::Extract {
            return Ok(result);
        }
        let groups = result.execute::<StructArray>(ctx)?;
        let mut fields = groups.iter_unmasked_fields().cloned().collect::<Vec<_>>();
        fields[0] = op.restore(fields[0].clone(), key.dtype(), ctx)?;
        return Ok(StructArray::try_new(
            groups.names().clone(),
            fields,
            groups.len(),
            Validity::NonNullable,
        )?
        .into_array());
    }

    // Evaluate key expressions while preserving compressed `DictArray` / `ConstantArray` encodings.
    let key_arrays: Vec<ArrayRef> = keys
        .iter()
        .map(|k| {
            let key = eval_expr_preserving_encoding(batch, k)?;
            // Run detection, direct indexing, hashing and representative
            // gathers can otherwise each execute the same lazy key.
            let key = if matches!(policy, PolicyHandle::Adaptive)
                && (key.dtype().is_int()
                    || matches!(key.dtype(), DType::Utf8(_) | DType::Binary(_)))
            {
                chunks::prepare(key, ctx)?
            } else {
                key
            };
            let integer = key.dtype().is_int() && !key.is::<Chunked>();
            let timestamp = crate::kernel::minute::ticks(k.dtype()).is_some()
                && !k.is_root()
                && k.pure_field_path().is_none();
            if matches!(policy, PolicyHandle::Adaptive)
                && (integer || timestamp)
                && !key.is_canonical()
                && !key.is::<Dict>()
                && !key.is::<Constant>()
            {
                Ok(key.execute::<Canonical>(ctx)?.into_array())
            } else {
                Ok(key)
            }
        })
        .collect::<VortexResult<_>>()?;

    // Peel constant keys when multiple keys are present so remaining key(s) still hit the
    // single-key `Dict` / `Boolean` / `Constant` / `Primitive` fast paths (e.g. ClickBench Q34:
    // `GROUP BY 1, "URL"`).
    if key_arrays.len() > 1 && key_arrays.iter().any(|k| k.is::<Constant>()) {
        return eval_group_by_with_constant_keys(batch, key_arrays, aggs, policy, opts, ctx);
    }

    eval_group_by_key_arrays(batch, key_arrays, aggs, policy, opts, ctx)
}

fn eval_group_by_with_constant_keys(
    batch: &ArrayRef,
    key_arrays: Vec<ArrayRef>,
    aggs: &[AggRequest],
    policy: &mut PolicyHandle<'_>,
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let total_keys = key_arrays.len();
    let mut const_keys: Vec<(usize, Scalar)> = Vec::new();
    let mut remaining_keys: Vec<ArrayRef> = Vec::with_capacity(total_keys);
    for (idx, arr) in key_arrays.into_iter().enumerate() {
        if let Some(const_key) = arr.as_opt::<Constant>() {
            const_keys.push((idx, const_key.scalar().clone()));
        } else {
            remaining_keys.push(arr);
        }
    }

    // All keys are constant: fold into a single group.
    if remaining_keys.is_empty() {
        let names = group_by_field_names(total_keys, aggs.len());
        let mut cols = Vec::with_capacity(total_keys + aggs.len());
        for (_, scalar) in const_keys {
            cols.push(ConstantArray::new(scalar, 1).into_array());
        }
        let mut state = crate::scan::AccumulatorSet::try_new(aggs)?;
        state.accumulate_batch(batch, ctx)?;
        for partial in state.export_partials()? {
            let result = partial.ok_or_else(|| vortex_err!("missing grouped aggregate state"))?;
            cols.push(ConstantArray::new(result, 1).into_array());
        }
        return Ok(StructArray::try_new(names, cols, 1, Validity::NonNullable)?.into_array());
    }

    let inner = eval_group_by_key_arrays(batch, remaining_keys, aggs, policy, opts, ctx)?;
    let out_rows = inner.len();
    let inner_struct = inner.as_opt::<Struct>().ok_or_else(|| {
        vortex_err!(
            "expected grouped aggregate output struct, got {}",
            inner.encoding_id()
        )
    })?;
    let num_remaining = total_keys - const_keys.len();

    let names = group_by_field_names(total_keys, aggs.len());
    let mut cols = Vec::with_capacity(total_keys + aggs.len());
    let mut const_iter = const_keys.into_iter().peekable();
    let mut rem_idx = 0;
    for out_idx in 0..total_keys {
        if const_iter.peek().is_some_and(|(idx, _)| *idx == out_idx) {
            let Some((_, scalar)) = const_iter.next() else {
                unreachable!("peeked constant key");
            };
            cols.push(ConstantArray::new(scalar, out_rows).into_array());
        } else {
            cols.push(inner_struct.unmasked_field(rem_idx).clone());
            rem_idx += 1;
        }
    }
    for agg_idx in 0..aggs.len() {
        cols.push(inner_struct.unmasked_field(num_remaining + agg_idx).clone());
    }
    Ok(StructArray::try_new(names, cols, out_rows, Validity::NonNullable)?.into_array())
}

fn eval_group_by_key_arrays(
    batch: &ArrayRef,
    mut key_arrays: Vec<ArrayRef>,
    aggs: &[AggRequest],
    policy: &mut PolicyHandle<'_>,
    mut opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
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
        if let Some(dict_key) = storage.as_opt::<Dict>() {
            // A partial table lives for exactly the surviving rows of this batch.
            if matches!(policy, PolicyHandle::Adaptive) {
                // A sparse code map costs O(rows), and releases the entire
                // dictionary when only a small fraction can be referenced.
                let entries = dict_key.values().len();
                if entries > n / 2
                    && n <= u32::MAX as usize
                    && key_arr.is::<Dict>()
                    && dict_key.codes().is_canonical()
                    && let Some(out) = stream::integer(batch, key_arr, aggs, opts.scratch, ctx)?
                {
                    return Ok(out);
                }
                let sparse = key_arr.is::<Dict>() && aggs.iter().all(AggRequest::is_row_count);
                if (entries <= n || sparse)
                    && let Some(out) = try_eval_dict_key_group_by(
                        batch,
                        dict_key,
                        key_arr.dtype(),
                        aggs,
                        &mut opts,
                        ctx,
                    )?
                {
                    return adaptive::compact(out, 1, ctx);
                }
                return singleton_groups(batch, key_arrays, aggs, ctx);
            }
            let small_dict = dict_key.values().len().saturating_mul(4) <= n;
            if (aggs.is_empty() || policy.should_group() || small_dict)
                && let Some(out) = try_eval_dict_key_group_by(
                    batch,
                    dict_key,
                    key_arr.dtype(),
                    aggs,
                    &mut opts,
                    ctx,
                )?
            {
                policy.observe_morsel(n as u64, out.len() as u64);
                return Ok(out);
            }
        }
        if matches!(key_arr.dtype(), DType::Bool(_)) {
            return boolean::eval_group_by(batch, key_arr, aggs, opts, ctx);
        }
    }

    if matches!(policy, PolicyHandle::Adaptive)
        && let Some(out) = chunks::indexed(batch, &key_arrays, aggs, &mut opts, ctx)?
    {
        return adaptive::compact(out, key_arrays.len(), ctx);
    }

    if matches!(policy, PolicyHandle::Adaptive)
        && let Some(out) = adaptive::string_slots(batch, &key_arrays, aggs, &mut opts, ctx)?
    {
        return adaptive::compact(out, key_arrays.len(), ctx);
    }

    if matches!(policy, PolicyHandle::Adaptive)
        && let Some(out) = adaptive::runs(batch, &mut key_arrays, aggs, opts.scratch, ctx)?
    {
        return Ok(out);
    }

    if policy.should_group()
        && let Some(out) = match try_integer_groups(batch, &key_arrays, aggs, &mut opts, ctx)? {
            Some(out) => Some(out),
            None => hashed::try_hash_groups(batch, &key_arrays, aggs, opts, ctx)?,
        }
    {
        if matches!(policy, PolicyHandle::Adaptive) {
            return adaptive::compact(out, key_arrays.len(), ctx);
        }
        policy.observe_morsel(n as u64, out.len() as u64);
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

    let mut state = crate::scan::AccumulatorSet::try_new(aggs)?;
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

#[cfg(test)]
mod tests;

#[cfg(test)]
mod differential;
