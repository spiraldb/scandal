//! Partial states have the same schema with or without local grouping.

use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::*;
use rustc_hash::FxBuildHasher;
use vortex_array::arrays::VarBinViewArray;
use vortex_buffer::BitBuffer;

/// A scan shares one hint. Racing workers can finish their own trial independently.
#[derive(Default)]
pub struct PartialGrouping {
    skip_hash: AtomicBool,
}

impl PartialGrouping {
    /// Start with no observations from earlier scans.
    pub fn new() -> Self {
        Self::default()
    }

    /// Emit mergeable states for one surviving batch.
    pub fn group(
        &self,
        batch: &ArrayRef,
        keys: &[BoundExpression],
        measures: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        self.group_with_scratch(batch, keys, measures, &mut GroupScratch::default(), ctx)
    }

    /// Like [Self::group], reusing the calling worker's allocations.
    pub fn group_with_scratch(
        &self,
        batch: &ArrayRef,
        keys: &[BoundExpression],
        measures: &[AggRequest],
        scratch: &mut GroupScratch,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let opts = GroupByExecOpts { slots: None, reorderable_floats: false, scratch };
        let result = eval_group_by_chunk_inner(batch, keys, measures, &mut PolicyHandle::Adaptive(self), opts, ctx);
        scratch.release();
        result
    }

    pub(super) fn should_hash(&self) -> bool {
        !self.skip_hash.load(Relaxed)
    }

    pub(super) fn observe(&self, batch: &ArrayRef, out: &ArrayRef) {
        // Each local group needs another host probe. Require at least one
        // eliminated row per group and an actual reduction in encoded bytes.
        if out.len() > batch.len() / 2 || out.nbytes() >= batch.nbytes() {
            self.skip_hash.store(true, Relaxed);
        }
    }
}

/// Resolve lazy gathers before export. Gathering views alone still retains
/// every outlined string in the source buffers.
pub(super) fn compact(out: ArrayRef, keys: usize, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let groups = out.execute::<StructArray>(ctx)?;
    let mut fields = groups.iter_unmasked_fields().cloned().collect::<Vec<_>>();
    for key in &mut fields[..keys] {
        *key = if matches!(key.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            key.clone().execute::<VarBinViewArray>(ctx)?.compact_with_threshold(1.0, ctx)?.into_array()
        } else {
            key.clone().execute::<Canonical>(ctx)?.into_array()
        };
    }
    Ok(StructArray::try_new(groups.names().clone(), fields, groups.len(), Validity::NonNullable)?.into_array())
}

/// A run is already a partial group. Compare
/// adjacent rows column-wise, so integers need neither hashing nor sorting.
/// Equal dictionary codes suffice: aliases just start extra partials.
pub(super) fn runs(
    feedback: &PartialGrouping,
    batch: &ArrayRef,
    keys: &[ArrayRef],
    aggs: &[AggRequest],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let n = keys[0].len();
    let counts_only = aggs.iter().all(AggRequest::is_row_count);
    let single_integer = keys.len() == 1 && keys[0].dtype().is_int();
    if !counts_only && (!single_integer || n > u32::MAX as usize) {
        return Ok(None);
    }
    let single_string = keys.len() == 1 && matches!(keys[0].dtype(), DType::Utf8(_) | DType::Binary(_));
    // DISTINCT can use the keys-only hash kernel. A failed trial also
    // rules out repeated scans of string payloads for adjacent matches.
    if single_string && (aggs.is_empty() || !feedback.should_hash()) {
        return Ok(None);
    }
    let starts = &mut scratch.starts;
    starts.clear();
    starts.resize(n, false);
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
                if referenced > buffers.iter().map(|b| b.len() as u64).sum::<u64>() {
                    return shared_views(batch, keys, aggs, scratch, &views, ctx).map(Some);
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
    let starts = BitBuffer::from(starts.as_slice());
    let len = starts.true_count();
    if len > n / 2 {
        // A single integer may still have a small direct-index domain.
        // Avoid another pass over a scattered tuple.
        if single_integer {
            return Ok(None);
        }
        if single_string {
            feedback.skip_hash.store(true, Relaxed);
        }
        return singleton_groups(batch, keys.to_vec(), aggs, ctx).map(Some);
    }
    let first: Vec<_> = starts.set_indices().map(|i| i as u64).collect();
    let counts = (!aggs.is_empty()).then(|| {
        PrimitiveArray::from_iter(first.iter().enumerate().map(|(i, &start)| {
            first.get(i + 1).copied().unwrap_or(n as u64) - start
        }))
    });
    emit_groups(batch, keys, aggs, scratch, first, counts, ctx).map(Some)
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
    emit_groups(batch, keys, aggs, scratch, first, counts, ctx)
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
    let take = PrimitiveArray::from_iter(first).into_array();
    let mut fields = keys.iter().map(|k| k.take(take.clone())).collect::<VortexResult<Vec<_>>>()?;
    if let Some(column) = counts {
        if aggs.iter().all(AggRequest::is_row_count) {
            fields.extend(std::iter::repeat_n(column.into_array(), aggs.len()));
        } else {
            let counts = column.as_slice::<u64>();
            // Only measures other than count need the row-to-slot mapping.
            let rows = &mut scratch.groups.rows;
            rows.clear();
            rows.reserve(batch.len());
            for (slot, &count) in counts.iter().enumerate() {
                rows.resize(rows.len() + count as usize, u32::try_from(slot)?);
            }
            let active = &mut scratch.groups.active;
            active.clear();
            active.extend(0..len);
            let slots = Slots { rows, counts, active, reorderable_floats: false };
            let out = slots.aggregate_with_sums(batch, fields, aggs, &mut scratch.groups.sums, ctx)?;
            return compact(out, keys.len(), ctx);
        }
    }
    let names = group_by_field_names(keys.len(), aggs.len());
    let out = StructArray::try_new(names, fields, len, Validity::NonNullable)?.into_array();
    let out = compact(out, keys.len(), ctx)?;
    if out.nbytes() < batch.nbytes() { Ok(out) } else { singleton_groups(batch, keys.to_vec(), aggs, ctx) }
}
