//! Partial states have the same schema with or without local grouping.

use std::hash::BuildHasher;

use super::stream::SAMPLE;
use super::*;
use crate::kernel::cost::{GATHER_NS, host_row_ns};
use rustc_hash::FxBuildHasher;
use vortex_array::arrays::{DecimalArray, DictArray, Primitive, VarBinViewArray};
use vortex_array::match_each_decimal_value_type;
use vortex_buffer::BitBuffer;

impl AtomicGroupByCardinalityPolicy {
    /// Share the observed reduction across workers and across grouping
    /// strategies. A batch of singleton partials is an observation too.
    pub fn partials(
        &self,
        batch: &ArrayRef,
        keys: &[BoundExpression],
        measures: &[AggRequest],
        scratch: &mut GroupScratch,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if !self.should_group() && !keys.is_empty() && !batch.is_empty() {
            return singles(batch, keys, measures, ctx);
        }
        let result = eval_grouped_partials(batch, keys, measures, scratch, ctx)?;
        self.observe_morsel(batch.len() as u64, result.len() as u64);
        Ok(result)
    }
}

pub(super) fn singles(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    measures: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let columns = keys
        .iter()
        .map(|key| eval_expr_preserving_encoding(batch, key))
        .collect::<VortexResult<_>>()?;
    singleton_groups(batch, columns, measures, ctx)
}

/// A checked merge can append any one-sign subsequence as a single
/// addition if the partial itself fits. Otherwise retain the individual
/// contributions, including their order relative to earlier batches.
pub(super) fn preserves_prefixes(
    batch: &ArrayRef,
    measures: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    for req in measures.iter().filter(|req| req.needs_decimal_order()) {
        let Some(expr) = req.input() else { continue };
        let values = eval_expr_preserving_encoding(batch, expr)?.execute::<DecimalArray>(ctx)?;
        let valid = values.validity()?.execute_mask(batch.len(), ctx)?;
        let mut sum = 0i128;
        match_each_decimal_value_type!(values.values_type(), |T| {
            for (row, &value) in values.buffer::<T>().iter().enumerate() {
                if !valid.value(row) {
                    continue;
                }
                let Some(value) = <i128 as vortex_array::dtype::BigCast>::from(value) else {
                    return Ok(false);
                };
                if sum != 0 && value != 0 && (sum < 0) != (value < 0) {
                    return Ok(false);
                }
                let Some(next) = sum.checked_add(value) else {
                    return Ok(false);
                };
                if next.unsigned_abs() >= 10u128.pow(38) {
                    return Ok(false);
                }
                sum = next;
            }
        });
    }
    Ok(true)
}

/// Emit mergeable states for one batch, independently of worker order. The calling worker keeps
/// `scratch` for its next batch.
pub fn eval_grouped_partials(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    measures: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let opts = GroupByExecOpts {
        slots: None,
        reorderable_floats: false,
        scratch,
    };
    let result = eval_group_by_chunk_inner(
        batch,
        keys,
        measures,
        &mut PolicyHandle::Adaptive,
        opts,
        ctx,
    );
    scratch.release();
    result
}

/// Compare the remaining work only. Each exported row requires the host to
/// hash its keys, probe the table and merge its states. Grouping gathers
/// one representative per key and writes each count column once per run.
/// Input storage bytes are sunk and can omit most of the logical values.
pub(super) fn pays(rows: usize, groups: usize, keys: usize, states: usize) -> bool {
    let merge = host_row_ns(keys + states);
    let gather = GATHER_NS * (keys + states) as f64;
    (rows - groups) as f64 * merge > groups as f64 * gather
}

/// Resolve lazy gathers before export. Gathering views alone still retains
/// every outlined string in the source buffers.
pub(super) fn compact(
    out: ArrayRef,
    keys: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let groups = out.execute::<StructArray>(ctx)?;
    let mut fields = groups.iter_unmasked_fields().cloned().collect::<Vec<_>>();
    for (i, field) in fields.iter_mut().enumerate() {
        if i < keys
            && let Some(dict) = field.as_opt::<Dict>()
            && matches!(field.dtype(), DType::Utf8(_) | DType::Binary(_))
            && dict.values().len() <= groups.len()
        {
            // Materialize the selected codes alone. A small dictionary can
            // be shared by all host vectors cut from this batch.
            let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            *field = DictArray::try_new(codes.into_array(), dict.values().clone())?.into_array();
            continue;
        }
        // A singleton MIN or MAX can also alias the entire source buffer.
        if matches!(field.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            *field = field
                .clone()
                .execute::<VarBinViewArray>(ctx)?
                .compact_with_threshold(1.0, ctx)?
                .into_array();
        } else if i < keys {
            *field = field.clone().execute::<Canonical>(ctx)?.into_array();
        }
    }
    Ok(StructArray::try_new(
        groups.names().clone(),
        fields,
        groups.len(),
        Validity::NonNullable,
    )?
    .into_array())
}

/// A run is already a partial group. Compare
/// adjacent rows column-wise, so integers need neither hashing nor sorting.
/// Equal dictionary codes suffice: aliases just start extra partials.
pub(super) fn runs(
    batch: &ArrayRef,
    keys: &mut [ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = keys[0].len();
    let counts_only = aggs.iter().all(AggRequest::is_row_count);
    let single_integer = keys.len() == 1 && keys[0].dtype().is_int();
    if !counts_only && n > u32::MAX as usize {
        return Ok(None);
    }
    let single_string =
        keys.len() == 1 && matches!(keys[0].dtype(), DType::Utf8(_) | DType::Binary(_));
    // Single strings use the hash kernel for DISTINCT and measures
    // requiring value comparisons. Shared views only carry counts.
    if single_string && (aggs.is_empty() || !counts_only) {
        return Ok(None);
    }
    if single_integer && !keys[0].is::<Chunked>() {
        return stream::integer(batch, &keys[0], aggs, scratch, ctx);
    }
    // A change in the leading key alone ends a tuple run. Check a
    // short prefix before allocating flags or decoding the other keys.
    if keys.len() > 1
        && n >= 2 * SAMPLE
        && keys[0].dtype().is_int()
        && let Some(prim) = keys[0].as_opt::<Primitive>()
        && keys[0].all_valid(ctx)?
    {
        let prim = prim.into_owned();
        let changes = match_each_integer_ptype!(prim.ptype(), |T| {
            prim.as_slice::<T>()[..=SAMPLE]
                .windows(2)
                .filter(|p| p[0] != p[1])
                .count()
        });
        if !pays(SAMPLE, changes, keys.len(), aggs.len()) {
            return singleton_groups(batch, keys.to_vec(), aggs, ctx).map(Some);
        }
    }
    let starts = &mut scratch.starts;
    starts.clear();
    starts.resize(n, false);
    starts[0] = true;
    for key in keys.iter_mut() {
        if key.is::<Dict>() || key.dtype().is_int() || key.is::<Chunked>() {
            if !chunks::changes(key, starts, ctx)? {
                return Ok(None);
            }
        } else if matches!(key.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            if !key.all_valid(ctx)? {
                return Ok(None);
            }
            let views = key.clone().execute::<VarBinViewArray>(ctx)?;
            // Run detection has paid for these strings. Keep the views for
            // representative gathers and for the singleton fallback.
            *key = views.clone().into_array();
            let pairs = starts[1..].iter_mut().zip(views.views().windows(2));
            if single_string {
                let buffers = (0..views.data_buffers().len())
                    .map(|i| views.buffer(i).as_slice())
                    .collect::<Vec<_>>();
                let referenced = views
                    .views()
                    .iter()
                    .filter(|v| !v.is_inlined())
                    .map(|v| u64::from(v.len()))
                    .sum::<u64>();
                let retained = buffers.iter().map(|b| b.len() as u64).sum::<u64>();
                // Even if every key is unique, compacting views and adding
                // counts costs less than carrying the unselected payload.
                if referenced + 8 * (n as u64) < retained / 2 {
                    return Ok(None);
                }
                if referenced > retained {
                    return shared_views(batch, keys, aggs, scratch, &views, ctx).map(Some);
                }
                for (start, pair) in pairs {
                    let (a, b) = (&pair[0], &pair[1]);
                    *start =
                        a != b && (a.head() != b.head() || a.bytes(&buffers) != b.bytes(&buffers));
                }
            } else {
                // Keep tuple comparisons columnar. Distinct locations for equal
                // strings can only split a run, like distinct dictionary codes.
                for (start, pair) in pairs {
                    *start |= pair[0] != pair[1];
                }
            }
        } else {
            return Ok(None);
        }
    }
    let starts = BitBuffer::from(starts.as_slice());
    if !pays(n, starts.true_count(), keys.len(), aggs.len()) {
        return singleton_groups(batch, keys.to_vec(), aggs, ctx).map(Some);
    }
    let first: Vec<_> = starts.set_indices().map(|i| i as u64).collect();
    emit_runs(batch, keys, aggs, scratch, first, ctx).map(Some)
}

pub(super) fn emit_runs(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    first: Vec<u64>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
    if let Some(sum) =
        fused::ordered_sum(batch, aggs, Some((&first, &mut scratch.groups.sums)), ctx)?
    {
        let len = first.len();
        let mut fields = representatives(keys, first, ctx)?;
        fields.push(sum);
        let out = StructArray::try_new(
            group_by_field_names(keys.len(), 1),
            fields,
            len,
            Validity::NonNullable,
        )?;
        return compact(out.into_array(), keys.len(), ctx);
    }
    let counts = (!aggs.is_empty()).then(|| {
        PrimitiveArray::from_iter(
            first
                .iter()
                .enumerate()
                .map(|(i, &start)| first.get(i + 1).copied().unwrap_or(n as u64) - start),
        )
    });
    emit_groups(batch, keys, aggs, scratch, first, counts, ctx)
}

/// Codes and single-byte views are already dense digits. Equal codes imply
/// equal keys. Aliases can split a partial, which the host merges.
pub(super) fn string_slots(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    opts: &mut GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    if n > u32::MAX as usize
        || keys.len() < 2
        || aggs.iter().all(AggRequest::is_row_count)
        || !keys
            .iter()
            .all(|k| matches!(k.dtype(), DType::Utf8(_) | DType::Binary(_)))
    {
        return Ok(None);
    }
    let mut size = 1usize;
    let codes = &mut opts.scratch.codes;
    codes.clear();
    codes.resize(n, 0);
    for key in keys {
        if let Some(dict) = key.as_opt::<Dict>() {
            let digits = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            let mask = digits.validity()?.execute_mask(n, ctx)?;
            let width = dict.values().len();
            let radix = width + usize::from(!mask.all_true());
            size = size.saturating_mul(radix);
            if size > n / 2 {
                return Ok(None);
            }
            match_each_integer_ptype!(digits.ptype(), |T| {
                for (i, (code, &v)) in codes.iter_mut().zip(digits.as_slice::<T>()).enumerate() {
                    let digit = if !mask.all_true() && !mask.value(i) {
                        width
                    } else {
                        let Some(d) = usize::try_from(i128::from(v)).ok() else {
                            return Ok(None);
                        };
                        if d >= width {
                            return Ok(None);
                        }
                        d
                    };
                    *code = *code * radix + digit;
                }
            });
        } else {
            let array = key.clone().execute::<VarBinViewArray>(ctx)?;
            if !array.all_valid(ctx)? {
                return Ok(None);
            }
            let (mut lo, mut hi) = (u8::MAX, 0u8);
            for view in array.views() {
                if view.len() != 1 {
                    return Ok(None);
                }
                let value = view.prefix()[0];
                lo = lo.min(value);
                hi = hi.max(value);
            }
            let radix = usize::from(hi - lo) + 1;
            size = size.saturating_mul(radix);
            if size > n / 2 {
                return Ok(None);
            }
            for (code, view) in codes.iter_mut().zip(array.views()) {
                *code = *code * radix + usize::from(view.prefix()[0] - lo);
            }
        }
    }
    let groups = &mut opts.scratch.groups;
    if groups
        .indexed(size, codes.iter().copied(), (batch, aggs), |_, _| true)
        .is_none()
    {
        return Ok(None);
    }
    groups.aggregate(batch, keys, aggs, opts.reorderable_floats, ctx)
}

/// Repeated references to outlined bytes act like dictionary codes. Compare
/// only the 16-byte views. One candidate per bucket suffices because a
/// collision just starts another partial for the host to merge.
fn shared_views(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    views: &VarBinViewArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let values = views.views();
    let slots = &mut scratch.codes;
    slots.clear();
    slots.resize(values.len().next_power_of_two(), usize::MAX);
    let mut first = Vec::<u64>::new();
    let mut counts = Vec::<u64>::new();
    for (row, value) in values.iter().enumerate() {
        let bucket = FxBuildHasher.hash_one(value) as usize & (slots.len() - 1);
        let slot = &mut slots[bucket];
        if *slot == usize::MAX || values[first[*slot] as usize] != *value {
            if !pays(values.len(), first.len() + 1, 1, aggs.len()) {
                return singleton_groups(batch, keys.to_vec(), aggs, ctx);
            }
            *slot = first.len();
            first.push(row as u64);
            counts.push(0);
        }
        counts[*slot] += 1;
    }
    let counts = Some(PrimitiveArray::from_iter(counts));
    emit_groups(batch, keys, aggs, scratch, first, counts, ctx)
}

fn representatives(
    keys: &[ArrayRef],
    first: Vec<u64>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<ArrayRef>> {
    let len = first.len();
    let take = PrimitiveArray::from_iter(first);
    keys.iter()
        .map(|k| {
            if matches!(k.dtype(), DType::Utf8(_) | DType::Binary(_))
                && let Some(out) = chunks::representatives(k, take.as_slice::<u64>(), ctx)?
            {
                return Ok(out);
            }
            if let Some(dict) = k.as_opt::<Dict>()
                && matches!(k.dtype(), DType::Utf8(_) | DType::Binary(_))
                && dict.values().len() <= len
            {
                return Ok(DictArray::try_new(
                    dict.codes().take(take.clone().into_array())?,
                    dict.values().clone(),
                )?
                .into_array());
            }
            k.take(take.clone().into_array())
        })
        .collect()
}

fn emit_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    first: Vec<u64>,
    counts: Option<PrimitiveArray>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let len = first.len();
    let mut fields = representatives(keys, first, ctx)?;
    if let Some(column) = counts {
        if aggs.iter().all(AggRequest::is_row_count) {
            fields.extend(std::iter::repeat_n(column.into_array(), aggs.len()));
        } else {
            let counts = column.as_slice::<u64>();
            let groups = &mut scratch.groups;
            groups.rows.clear();
            groups.active.clear();
            groups.active.extend(0..len);
            let slots = Slots {
                rows: &[],
                counts,
                active: &groups.active,
                reorderable_floats: false,
            };
            let out = if let Some(outputs) =
                slots.fused(fused::Layout::Runs, batch, aggs, &mut groups.sums, ctx)?
            {
                fields.extend(outputs);
                let names = group_by_field_names(keys.len(), aggs.len());
                StructArray::try_new(names, fields, len, Validity::NonNullable)?.into_array()
            } else {
                let rows = &mut groups.rows;
                rows.reserve(batch.len());
                for (slot, &count) in counts.iter().enumerate() {
                    rows.resize(rows.len() + count as usize, u32::try_from(slot)?);
                }
                Slots { rows, ..slots }.reduce_separately(
                    batch,
                    fields,
                    aggs,
                    &mut groups.sums,
                    ctx,
                )?
            };
            return compact(out, keys.len(), ctx);
        }
    }
    let names = group_by_field_names(keys.len(), aggs.len());
    let out = StructArray::try_new(names, fields, len, Validity::NonNullable)?.into_array();
    compact(out, keys.len(), ctx)
}
