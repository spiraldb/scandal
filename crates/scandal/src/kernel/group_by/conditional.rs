//! Group all keys once, then restrict each reduction to its contributing rows.

use super::*;
use crate::kernel::Selected;
use vortex_mask::Mask;

pub(crate) fn conditional(
    batch: &ArrayRef,
    keys: &[BoundExpression],
    requests: &[AggRequest],
    selected: &[Selected],
    scratch: &mut GroupScratch,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if batch.is_empty() {
        return build_empty_group_batch(keys, requests);
    }
    let mut cols = keys
        .iter()
        .map(|k| eval_expr_preserving_encoding(batch, k))
        .collect::<VortexResult<Vec<_>>>()?;
    let dense = matches!(&cols[..], [key] if scratch.groups.compact(key, ctx)?);
    if !dense && !hashed::index(&cols, None, scratch, ctx)? {
        // Unsupported keys stream one partial per input row.
        scratch.groups.reset();
        scratch.groups.rows.extend(0..u32::try_from(batch.len())?);
    }
    let groups = &mut scratch.groups;
    if groups.counts.is_empty() {
        groups.counts.resize(batch.len(), 1);
    } else {
        let take = indices(groups.first.iter().copied(), ctx);
        for key in &mut cols {
            *key = key.take(take.clone())?;
        }
    }
    let n = groups.counts.len();
    groups.active.extend(0..n);
    let all = Slots {
        rows: &groups.rows,
        counts: &groups.counts,
        active: &groups.active,
    };
    for (req, input) in requests.iter().zip(selected) {
        let sums = &mut groups.sums;
        cols.push(match input {
            None => all.column(batch, req, sums, ctx)?,
            Some((mask, input, _)) if mask.all_true() => all.column(input, req, sums, ctx)?,
            Some((mask, input, zero)) => all.selected(input, req, mask, *zero, sums, ctx)?,
        });
    }
    let names = group_by_field_names(keys.len(), requests.len());
    let out = StructArray::try_new(names, cols, n, Validity::NonNullable)?.into_array();
    scratch.release();
    Ok(out)
}

fn indices(values: impl ExactSizeIterator<Item = u32>, ctx: &ExecutionCtx) -> ArrayRef {
    let mut buf = ctx.allocator().with_capacity(values.len());
    buf.extend(values);
    PrimitiveArray::new(buf.freeze(), Validity::NonNullable).into_array()
}

impl Slots<'_> {
    fn column(
        &self,
        batch: &ArrayRef,
        req: &AggRequest,
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let partial =
            self.reduce_separately(batch, vec![], std::slice::from_ref(req), sums, ctx)?;
        Ok(partial
            .execute::<StructArray>(ctx)?
            .unmasked_field(0)
            .clone())
    }

    fn selected(
        &self,
        input: &ArrayRef,
        req: &AggRequest,
        mask: &Mask,
        zero: bool,
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let n = self.counts.len();
        let mut rows = Vec::with_capacity(mask.true_count());
        let mut counts = vec![0u64; n];
        if let Mask::Values(values) = mask {
            for &row in values.indices() {
                let slot = self.rows[row];
                rows.push(slot);
                counts[slot as usize] += 1;
            }
        }
        if zero {
            // One actual zero per group with a miss distinguishes all-NULL
            // matches from a group whose every row contributed NULL.
            for (i, count) in counts.iter_mut().enumerate() {
                if *count < self.counts[i] {
                    rows.push(i as u32);
                    *count += 1;
                }
            }
            let dtype = req.input_dtype();
            let zeros =
                ConstantArray::new(Scalar::zero_value(&dtype), rows.len() - mask.true_count());
            let values = if mask.all_false() {
                zeros.into_array()
            } else {
                let x = eval_expr_preserving_encoding(input, req.input().unwrap())?;
                ChunkedArray::try_new(vec![x, zeros.into_array()], dtype.clone())?.into_array()
            };
            let req = AggRequest::root(dtype, req.func().clone());
            return Slots {
                rows: &rows,
                counts: &counts,
                active: self.active,
            }
            .column(&values, &req, sums, ctx);
        }
        let active = (0..n).filter(|&i| counts[i] != 0).collect::<Vec<_>>();
        let empty = |len| -> VortexResult<ArrayRef> {
            let state = PartialMerger::try_new(std::slice::from_ref(req))?;
            Ok(ConstantArray::new(state.export_partials()?.remove(0), len).into_array())
        };
        if active.is_empty() {
            return empty(n);
        }
        let slots = Slots {
            rows: &rows,
            counts: &counts,
            active: &active,
        };
        let partial = slots.column(input, req, sums, ctx)?;
        if active.len() == n {
            return Ok(partial);
        }
        // Missing groups share one identity state, including zero for COUNT.
        counts.fill(active.len() as u64);
        for (rank, &slot) in active.iter().enumerate() {
            counts[slot] = rank as u64;
        }
        let take = indices(counts.into_iter().map(|rank| rank as u32), ctx);
        ChunkedArray::try_new(vec![partial, empty(1)?], output_dtype(req)?)?
            .into_array()
            .take(take)
    }
}
