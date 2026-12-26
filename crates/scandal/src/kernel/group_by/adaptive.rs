//! Partial states have the same schema with or without local grouping.

use std::hash::BuildHasher;

use super::*;
use rustc_hash::FxBuildHasher;
use vortex_array::arrays::VarBinViewArray;
use vortex_buffer::BitBuffer;

/// Emit mergeable states for one batch, independently of worker order.
pub fn eval_grouped_partials(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    measures: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    eval_group_by_chunk_inner(batch, keys, measures, &mut PolicyHandle::Adaptive, GroupByExecOpts::default(), ctx)
}

/// Resolve lazy gathers before export. Gathering views alone still retains
/// every outlined string in the source buffers.
pub(super) fn compact(out: ArrayRef, keys: usize, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let groups = out.execute::<StructArray>(ctx)?;
    let mut fields = groups.iter_unmasked_fields().cloned().collect::<Vec<_>>();
    for (i, field) in fields.iter_mut().enumerate() {
        // A singleton MIN or MAX can also alias the entire source buffer.
        if matches!(field.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            *field = field.clone().execute::<VarBinViewArray>(ctx)?.compact_with_threshold(1.0, ctx)?.into_array();
        } else if i < keys {
            *field = field.clone().execute::<Canonical>(ctx)?.into_array();
        }
    }
    Ok(StructArray::try_new(groups.names().clone(), fields, groups.len(), Validity::NonNullable)?.into_array())
}

/// A run is already a partial group. Compare
/// adjacent rows column-wise, so integers need neither hashing nor sorting.
/// Equal dictionary codes suffice: aliases just start extra partials.
pub(super) fn runs(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = keys[0].len();
    let counts_only = aggs.iter().all(AggRequest::is_row_count);
    let single_integer = keys.len() == 1 && keys[0].dtype().is_int();
    if !counts_only && n > u32::MAX as usize {
        return Ok(None);
    }
    let single_string = keys.len() == 1 && matches!(keys[0].dtype(), DType::Utf8(_) | DType::Binary(_));
    // Single strings use the hash kernel for DISTINCT and measures
    // requiring value comparisons. Shared views only carry counts.
    if single_string && (aggs.is_empty() || !counts_only) {
        return Ok(None);
    }
    if single_integer && dense::resident_domain(&keys[0]).is_some() {
        return Ok(None);
    }
    // Wide states can outweigh the entire input even when many runs
    // collapse. Bound the joint domain before materializing those states.
    if keys.len() > 1 && !counts_only && small_string_domain(keys, n, ctx)? {
        return Ok(None);
    }
    let mut starts = vec![false; n];
    starts[0] = true;
    for key in keys {
        let dict = key.as_opt::<Dict>();
        let values = dict.as_ref().map_or(key, |d| d.codes());
        if !values.all_valid(ctx)? {
            return Ok(None);
        }
        if values.dtype().is_int() {
            let prim = values.clone().execute::<PrimitiveArray>(ctx)?;
            match_each_integer_ptype!(prim.ptype(), |T| {
                for (start, pair) in starts[1..].iter_mut().zip(prim.as_slice::<T>().windows(2)) {
                    *start |= pair[0] != pair[1];
                }
            });
        } else if matches!(values.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            let views = values.clone().execute::<VarBinViewArray>(ctx)?;
            let pairs = starts[1..].iter_mut().zip(views.views().windows(2));
            if keys.len() == 1 {
                let buffers = (0..views.data_buffers().len())
                    .map(|i| views.buffer(i).as_slice()).collect::<Vec<_>>();
                let referenced = views.views().iter().filter(|v| !v.is_inlined())
                    .map(|v| u64::from(v.len())).sum::<u64>();
                let retained = buffers.iter().map(|b| b.len() as u64).sum::<u64>();
                // Even if every key is unique, compacting views and adding
                // counts costs less than carrying the unselected payload.
                if referenced + 8 * (n as u64) < retained / 2 {
                    return Ok(None);
                }
                if referenced > retained {
                    return shared_views(batch, keys, aggs, &views, ctx).map(Some);
                }
                for (start, pair) in pairs {
                    let (a, b) = (&pair[0], &pair[1]);
                    *start = a != b && (a.head() != b.head() || a.bytes(&buffers) != b.bytes(&buffers));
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
    let starts = BitBuffer::from(starts);
    let len = starts.true_count();
    if len > n / 2 {
        // A single integer may still have a small direct-index domain.
        // Avoid another pass over a scattered tuple.
        if single_integer {
            return Ok(None);
        }
        return singleton_groups(batch, keys.to_vec(), aggs, ctx).map(Some);
    }
    let first: Vec<_> = starts.set_indices().map(|i| i as u64).collect();
    let counts = (!aggs.is_empty()).then(|| {
        PrimitiveArray::from_iter(first.iter().enumerate().map(|(i, &start)| {
            first.get(i + 1).copied().unwrap_or(n as u64) - start
        }))
    });
    emit_groups(batch, keys, aggs, first, counts, ctx).map(Some)
}

/// Dictionary cardinality and the byte range of a one-byte string
/// both bound a component without building a trial group table.
fn small_string_domain(keys: &[ArrayRef], rows: usize, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
    let mut domain = 1usize;
    for key in keys {
        if !matches!(key.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            return Ok(false);
        }
        let width = if let Some(dict) = key.as_opt::<Dict>() {
            dict.values().len()
        } else {
            let array = key.clone().execute::<VarBinViewArray>(ctx)?;
            let (mut lo, mut hi) = (u8::MAX, 0u8);
            for view in array.views() {
                if view.len() != 1 { return Ok(false); }
                let value = view.prefix()[0];
                lo = lo.min(value);
                hi = hi.max(value);
            }
            usize::from(hi - lo) + 1
        };
        domain = domain.saturating_mul(width + usize::from(key.dtype().is_nullable()));
        if domain > rows / 2 { return Ok(false); }
    }
    Ok(true)
}

/// Repeated references to outlined bytes act like dictionary codes. Compare
/// only the 16-byte views. One candidate per bucket suffices because a
/// collision just starts another partial for the host to merge.
fn shared_views(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    views: &VarBinViewArray,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let values = views.views();
    let mut slots = vec![usize::MAX; values.len().next_power_of_two()];
    let mut first = Vec::<u64>::new();
    let mut counts = Vec::<u64>::new();
    for (row, value) in values.iter().enumerate() {
        let bucket = FxBuildHasher.hash_one(value) as usize & (slots.len() - 1);
        let slot = &mut slots[bucket];
        if *slot == usize::MAX || values[first[*slot] as usize] != *value {
            if first.len() == values.len() / 2 {
                return singleton_groups(batch, keys.to_vec(), aggs, ctx);
            }
            *slot = first.len();
            first.push(row as u64);
            counts.push(0);
        }
        counts[*slot] += 1;
    }
    let counts = Some(PrimitiveArray::from_iter(counts));
    emit_groups(batch, keys, aggs, first, counts, ctx)
}

fn emit_groups(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    first: Vec<u64>,
    counts: Option<PrimitiveArray>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let len = first.len();
    let take = PrimitiveArray::from_iter(first).into_array();
    let mut fields = keys.iter().map(|k| k.take(take.clone())).collect::<VortexResult<Vec<_>>>()?;
    if let Some(column) = counts {
        if aggs.iter().all(AggRequest::is_row_count) {
            fields.extend(std::iter::repeat_n(column.into_array(), aggs.len()));
        } else {
            let counts = column.as_slice::<u64>();
            // Only measures other than count need the row-to-slot mapping.
            let mut rows = Vec::with_capacity(batch.len());
            for (slot, &count) in counts.iter().enumerate() {
                rows.resize(rows.len() + count as usize, u32::try_from(slot)?);
            }
            let active = (0..len).collect::<Vec<_>>();
            let slots = Slots { rows: &rows, counts, active: &active, reorderable_floats: false };
            let out = slots.aggregate(batch, fields, aggs, ctx)?;
            return compact(out, keys.len(), ctx);
        }
    }
    let names = group_by_field_names(keys.len(), aggs.len());
    let out = StructArray::try_new(names, fields, len, Validity::NonNullable)?.into_array();
    let out = compact(out, keys.len(), ctx)?;
    if out.nbytes() < batch.nbytes() { Ok(out) } else { singleton_groups(batch, keys.to_vec(), aggs, ctx) }
}
