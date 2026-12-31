//! Runs are in batch coordinates. Codes are comparable only within one
//! dictionary. Gather the run heads in order and translate only their
//! codes to the output domain.

use super::*;
use crate::kernel::cost::{GATHER_NS, host_row_ns};
use rustc_hash::FxHashMap;
use vortex_array::arrays::ScalarFn;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArrayExt;
use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::arrays::{DictArray, VarBinViewArray};
use vortex_array::optimizer::ArrayOptimizer;

/// Push a region slice or selection through to the codes. Execute them
/// once for both grouping and gathering, sharing computed values across slices.
pub(super) fn prepare(
    key: ArrayRef,
    ctx: &mut ExecutionCtx,
    values: &mut Values<'_>,
) -> VortexResult<ArrayRef> {
    if key.is_canonical() || key.is::<Constant>() {
        return Ok(key);
    }
    let key = key.optimize_ctx(ctx)?;
    let key = if !key.is::<Chunked>() && crate::kernel::project::contains_scalar_fn(&key) {
        // A lazy input dictionary can contain errors in slots outside
        // this selection. Let the dictionary select codes before evaluation.
        if let Some(dict) = key.as_opt::<Dict>()
            && !dict.has_all_values_referenced()
            && dict.values().depth_first_traversal().any(|a| {
                a.as_opt::<ScalarFn>()
                    .is_some_and(|f| !f.scalar_fn().signature().is_infallible())
            })
        {
            return Ok(key.execute::<Canonical>(ctx)?.into_array());
        }
        crate::kernel::project::execute_with(key, ctx, values)?
    } else {
        key
    };
    if let Some(dict) = key.as_opt::<Dict>() {
        if !dict.codes().is_canonical() {
            let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            return Ok(DictArray::try_new(codes.into_array(), dict.values().clone())?.into_array());
        }
    } else if let Some(parts) = key.as_opt::<Chunked>() {
        let chunks = parts
            .iter_chunks()
            .map(|c| prepare(c.clone(), ctx, values))
            .collect::<VortexResult<Vec<_>>>()?;
        if let [only] = chunks.as_slice() {
            return Ok(only.clone());
        }
        if chunks.iter().any(|c| c.is::<Dict>() || c.is::<Chunked>()) {
            return Ok(ChunkedArray::try_new(chunks, key.dtype().clone())?.into_array());
        }
        if key.dtype().is_int() || crate::kernel::project::contains_scalar_fn(&key) {
            let resolved = ChunkedArray::try_new(chunks, key.dtype().clone())?;
            return Ok(resolved
                .into_array()
                .execute::<Canonical>(ctx)?
                .into_array());
        }
    }
    Ok(key)
}

/// Mark changes independently for each key, including unaligned chunk
/// boundaries. A boundary needs one logical comparison, never a comparison
/// of codes from different domains.
pub(super) fn changes(
    key: &ArrayRef,
    starts: &mut [bool],
    ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    if let Some(parts) = key.as_opt::<Chunked>() {
        let mut base = 0;
        for part in parts.iter_chunks().filter(|p| !p.is_empty()) {
            let end = base + part.len();
            if base != 0 && !starts[base] {
                starts[base] = key.execute_scalar(base - 1, ctx)? != part.execute_scalar(0, ctx)?;
            }
            if !changes(part, &mut starts[base..end], ctx)? {
                return Ok(false);
            }
            base = end;
        }
        return Ok(true);
    }
    let dict = key.as_opt::<Dict>();
    let codes = dict.as_ref().map_or(key, |d| d.codes());
    // A concat may also contain plain chunks. As with codes, compare
    // references only within one backing array.
    if matches!(codes.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        let views = codes.clone().execute::<VarBinViewArray>(ctx)?;
        let valid = views.validity()?.execute_mask(views.len(), ctx)?;
        let resolved = views.resolved_views();
        for (i, start) in starts.iter_mut().enumerate().skip(1) {
            let left = valid.value(i - 1);
            *start |= left != valid.value(i)
                || left
                    && views.views()[i - 1] != views.views()[i]
                    && resolved.bytes(i - 1) != resolved.bytes(i);
        }
        return Ok(true);
    }
    if !codes.dtype().is_int() {
        return Ok(false);
    }
    let prim = codes.clone().execute::<PrimitiveArray>(ctx)?;
    let valid = prim.validity()?.execute_mask(prim.len(), ctx)?;
    match_each_integer_ptype!(prim.ptype(), |T| {
        let pairs = starts[1..].iter_mut().zip(prim.as_slice::<T>().windows(2));
        if valid.all_true() {
            for (start, pair) in pairs {
                *start |= pair[0] != pair[1];
            }
        } else {
            for (i, (start, pair)) in pairs.enumerate() {
                let left = valid.value(i);
                *start |= left != valid.value(i + 1) || left && pair[0] != pair[1];
            }
        }
    });
    Ok(true)
}

/// Keep a string key encoded across a concat. Taking the chunked array
/// directly appends each selected string to a builder, even if many run
/// heads share it. Disjoint code ranges let the host decode once per entry.
pub(super) fn representatives(
    key: &ArrayRef,
    first: &[u64],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let Some(parts) = key.as_opt::<Chunked>() else {
        return Ok(None);
    };
    let mut values = Vec::new();
    let mut size = 0usize;
    for part in parts.iter_chunks() {
        let Some(dict) = part.as_opt::<Dict>() else {
            return Ok(None);
        };
        size = size.saturating_add(dict.values().len());
        if size > first.len()
            || size > u32::MAX as usize
            || dict.values().dtype() != key.dtype()
            || !dict.codes().all_valid(ctx)?
        {
            return Ok(None);
        }
        values.push(dict.values().clone());
    }
    let mut codes = Vec::with_capacity(first.len());
    let mut base = 0;
    let mut offset = 0u32;
    for part in parts.iter_chunks() {
        let Some(dict) = part.as_opt::<Dict>() else {
            return Ok(None);
        };
        let prim = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
        let width = dict.values().len() as u32;
        let end = base + part.len();
        let rows = &first[codes.len()..];
        let count = rows.partition_point(|&r| r < end as u64);
        match_each_integer_ptype!(prim.ptype(), |T| {
            let input = prim.as_slice::<T>();
            for &row in &rows[..count] {
                let code = i128::from(input[row as usize - base]);
                if !(0..i128::from(width)).contains(&code) {
                    return Ok(None);
                }
                codes.push(offset + code as u32);
            }
        });
        offset += width;
        base = end;
    }
    let entries = ChunkedArray::try_new(values, key.dtype().clone())?.into_array();
    let codes = output::primitive(ctx.allocator(), codes).into_array();
    Ok(Some(DictArray::try_new(codes, entries)?.into_array()))
}

/// For scattered keys, index each code domain independently. Only the
/// first row for each local code participates in value hashing. The map
/// back to rows also resolves duplicate values and both forms of null.
pub(super) fn indexed(
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = batch.len();
    if n > u32::MAX as usize || !keys.iter().any(|k| k.is::<Chunked>()) {
        return Ok(None);
    }
    // Even with perfect overlap between chunks, independent dictionaries
    // can imply an enormous tuple table. Estimate its initialization before
    // hashing any values. Runs need no product of the code domains.
    let mut domain = 1usize;
    for key in keys {
        let width = |part: &ArrayRef| {
            part.as_opt::<Dict>()
                .map(|d| d.values().len().min(part.len()))
        };
        let entries = if let Some(parts) = key.as_opt::<Chunked>() {
            let mut largest = 0;
            for part in parts.iter_chunks() {
                let Some(w) = width(part) else {
                    return Ok(None);
                };
                largest = largest.max(w);
            }
            largest
        } else if let Some(w) = width(key) {
            w
        } else {
            return Ok(None);
        };
        domain = domain.saturating_mul(entries);
        if domain as f64 * GATHER_NS > n as f64 * host_row_ns(keys.len() + aggs.len()) {
            return Ok(None);
        }
    }
    let mut size = 1usize;
    scratch.codes.clear();
    scratch.codes.resize(n, 0);
    let mut local = Vec::with_capacity(n);
    for key in keys {
        local.clear();
        let mut first = Vec::new();
        let mut visit = |part: &ArrayRef| -> VortexResult<()> {
            let dict = part.as_opt::<Dict>().ok_or_else(|| {
                vortex_error::vortex_err!("expected a dictionary after domain validation")
            })?;
            let slots = dictionary::DictionaryCodes::new(dict, ctx)?;
            let mut insert = |id: &mut u32| {
                if *id == u32::MAX {
                    *id = first.len() as u32;
                    first.push(local.len() as u64);
                }
                local.push(*id);
            };
            if dict.values().len() <= part.len() {
                let mut ids = vec![u32::MAX; dict.values().len() + 1];
                slots.for_each(|i| insert(&mut ids[i]))?;
            } else {
                let mut ids = FxHashMap::default();
                slots.for_each(|i| insert(ids.entry(i).or_insert(u32::MAX)))?;
            }
            Ok(())
        };
        if let Some(parts) = key.as_opt::<Chunked>() {
            for part in parts.iter_chunks() {
                visit(part)?;
            }
        } else {
            visit(key)?;
        }
        // A single key already has dense slots. Equal strings in different
        // dictionaries can split a partial, just like aliases within one.
        // Ordered reductions need the same value unification as tuples.
        if keys.len() == 1 && aggs.iter().all(AggRequest::permits_reordered_partials) {
            size = first.len();
            for (code, id) in scratch.codes.iter_mut().zip(local) {
                *code = id as usize;
            }
            break;
        }
        let reps = key.take(output::primitive(ctx.allocator(), first).into_array())?;
        let Some(width) = hashed::unify(&reps, scratch, ctx)? else {
            return Ok(None);
        };
        size = size.saturating_mul(width);
        if size > n {
            return Ok(None);
        }
        for (code, &id) in scratch.codes.iter_mut().zip(&local) {
            *code = *code * width + scratch.groups.rows[id as usize] as usize;
        }
    }
    let groups = &mut scratch.groups;
    if groups
        .indexed(
            size,
            scratch.codes.iter().copied(),
            (batch, aggs),
            |_, _| true,
        )
        .is_none()
    {
        return Ok(None);
    }
    groups.aggregate(batch, keys, aggs, ctx)
}
