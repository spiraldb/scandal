// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Materialize groups only for functions without a direct slot kernel.

use super::*;
use vortex_array::arrays::{FixedSizeListArray, ListViewArray};

/// Stable counting permutation. The output order follows the keys, and rows
/// within each group keep input order even for order-sensitive functions.
struct GroupLists {
    permutation: ArrayRef,
    offsets: ArrayRef,
    sizes: ArrayRef,
}

impl GroupLists {
    fn new(slots: &Slots<'_>) -> Self {
        let mut next = vec![0; slots.counts.len()];
        let mut start = 0;
        let mut offsets = Vec::with_capacity(slots.active.len());
        let mut sizes = Vec::with_capacity(slots.active.len());
        for &slot in slots.active {
            next[slot] = start;
            offsets.push(start as u64);
            sizes.push(slots.counts[slot]);
            start += slots.counts[slot] as usize;
        }
        let mut permutation = vec![0u64; slots.rows.len()];
        for (row, &slot) in slots.rows.iter().enumerate() {
            let index = &mut next[slot as usize];
            permutation[*index] = row as u64;
            *index += 1;
        }
        Self {
            permutation: PrimitiveArray::from_iter(permutation).into_array(),
            offsets: PrimitiveArray::from_iter(offsets).into_array(),
            sizes: PrimitiveArray::from_iter(sizes).into_array(),
        }
    }

    fn gather(&self, input: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(ListViewArray::try_new(
            input.take(self.permutation.clone())?,
            self.offsets.clone(),
            self.sizes.clone(),
            Validity::NonNullable,
            ctx,
        )?
        .into_array())
    }
}

pub(super) struct Slots<'a> {
    pub(super) rows: &'a [u32],
    pub(super) counts: &'a [u64],
    pub(super) active: &'a [usize],
}

impl Slots<'_> {
    pub(super) fn aggregate(
        &self,
        batch: &ArrayRef,
        key: ArrayRef,
        aggs: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut lists = None;
        let mut cols = Vec::with_capacity(1 + aggs.len());
        cols.push(key);
        for req in aggs {
            let input = req
                .input
                .as_ref()
                .map(|expr| eval_expr_preserving_encoding(batch, expr))
                .transpose()?;
            let column = if let Some(kind) = FastAggKind::classify(req, &req.input_dtype()) {
                self.accumulate(&kind, input, &output_dtype(req)?, ctx)?
            } else {
                let input = input.ok_or_else(|| vortex_err!("missing aggregate input"))?;
                let groups = lists
                    .get_or_insert_with(|| GroupLists::new(self))
                    .gather(input, ctx)?;
                aggregate_lists(req, groups, ctx)?
            };
            cols.push(column);
        }
        Ok(StructArray::try_new(
            group_by_field_names(1, aggs.len()),
            cols,
            self.active.len(),
            Validity::NonNullable,
        )?
        .into_array())
    }
}

fn aggregate_lists(
    req: &AggRequest,
    groups: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut acc = req.func.accumulator_grouped(&req.input_dtype())?;
    acc.accumulate_list(&groups, ctx)?;
    acc.flush()
}

/// One partial per row for arbitrary keys and high cardinalities. Only
/// identity-on-singletons functions can be implemented as a cast.
pub(super) fn singleton_groups(
    batch: &ArrayRef,
    mut cols: Vec<ArrayRef>,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
    let names = group_by_field_names(cols.len(), aggs.len());
    for req in aggs {
        let Some(inp) = &req.input else {
            cols.push(ConstantArray::new(Scalar::from(1u64), n).into_array());
            continue;
        };
        let input = eval_expr_preserving_encoding(batch, inp)?;
        let col = match FastAggKind::classify(req, input.dtype()) {
            Some(kind @ (FastAggKind::CountExpr | FastAggKind::NullCount)) => {
                let valid = input.validity()?.execute_mask(n, ctx)?;
                let count_valid = matches!(kind, FastAggKind::CountExpr);
                if valid.all_true() || valid.all_false() {
                    ConstantArray::new(Scalar::from(u64::from(valid.all_true() == count_valid)), n)
                        .into_array()
                } else {
                    PrimitiveArray::from_iter(valid.iter().map(|v| u64::from(v == count_valid)))
                        .into_array()
                }
            }
            Some(
                FastAggKind::MinI64
                | FastAggKind::MaxI64
                | FastAggKind::MinU64
                | FastAggKind::MaxU64
                | FastAggKind::TotalMinF64
                | FastAggKind::TotalMaxF64,
            ) => input.cast(output_dtype(req)?)?,
            _ => {
                let groups = FixedSizeListArray::try_new(input, 1, Validity::NonNullable, n)?;
                aggregate_lists(req, groups.into_array(), ctx)?
            }
        };
        cols.push(col);
    }
    Ok(StructArray::try_new(names, cols, n, Validity::NonNullable)?.into_array())
}
