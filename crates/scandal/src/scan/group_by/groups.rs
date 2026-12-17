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
        self.aggregate_multi(batch, vec![key], aggs, ctx)
    }

    pub(super) fn aggregate_multi(
        &self,
        batch: &ArrayRef,
        keys: Vec<ArrayRef>,
        aggs: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let num_keys = keys.len();
        let mut lists = None;
        let mut cols = Vec::with_capacity(num_keys + aggs.len());
        cols.extend(keys);
        for req in aggs {
            let input = req
                .input()
                .map(|expr| eval_expr_preserving_encoding(batch, expr))
                .transpose()?;
            let kind = FastAggKind::classify(req, &req.input_dtype());
            // Vortex groups SumV2 by contiguous valid runs, but Mean uses
            // masked lanes. Keep those distinct reduction orders for nulls.
            let masked_float = match (&kind, &input) {
                (Some(FastAggKind::Sum(_)), Some(arr)) if arr.dtype().is_float() => {
                    !arr.validity()?.execute_mask(arr.len(), ctx)?.all_true()
                }
                _ => false,
            };
            let column = if let Some(kind) = kind
                && !masked_float
            {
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
            group_by_field_names(num_keys, aggs.len()),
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
    let mut acc = req.func().accumulator_grouped(&req.input_dtype())?;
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
        let Some(inp) = req.input() else {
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
                FastAggKind::ByteExtremum(_)
                | FastAggKind::Integer(_)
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

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::mean::Mean;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_array::arrays::VarBinViewArray;
    use vortex_expr::root;
    use vortex_session::VortexSession;

    #[test]
    fn byte_extrema_match_grouped_and_singleton_partials() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let slots = Slots {
            rows: &[1, 3, 4, 3, 1, 4, 3, 1],
            counts: &[0, 3, 0, 3, 2],
            active: &[4, 1, 3],
        };
        let opts = NumericalAggregateOpts::include_nans();
        for input in [
            VarBinViewArray::from_iter_nullable_str([
                None,
                Some("long common prefix z"),
                None,
                Some("long common prefix a"),
                Some(""),
                None,
                Some("long common prefix z"),
                Some("é"),
            ])
            .into_array(),
            VarBinViewArray::from_iter_bin([b"\xff", b"b", b"a", b"a", b"\0", b"a", b"c", b"z"])
                .into_array(),
        ] {
            let expr = root().bind(input.dtype())?;
            let reqs = [
                AggRequest::expr(expr.clone(), Min.bind(opts)),
                AggRequest::expr(expr, Max.bind(opts)),
            ];
            let keys = PrimitiveArray::from_iter([4u32, 1, 3]).into_array();
            let actual = slots
                .aggregate(&input, keys, &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            let groups = GroupLists::new(&slots).gather(input.clone(), &mut ctx)?;
            let singles = singleton_groups(&input, vec![], &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            for (i, req) in reqs.iter().enumerate() {
                let expected = aggregate_lists(req, groups.clone(), &mut ctx)?;
                let partial = actual.unmasked_field(i + 1);
                assert_eq!(partial.dtype(), expected.dtype());
                for group in 0..expected.len() {
                    assert_eq!(
                        partial.execute_scalar(group, &mut ctx)?,
                        expected.execute_scalar(group, &mut ctx)?
                    );
                }
                let single = singles.unmasked_field(i);
                assert_eq!(single.dtype(), expected.dtype());
                let lists = FixedSizeListArray::try_new(
                    input.clone(),
                    1,
                    Validity::NonNullable,
                    input.len(),
                )?;
                let expected = aggregate_lists(req, lists.into_array(), &mut ctx)?;
                for row in 0..input.len() {
                    assert_eq!(
                        single.execute_scalar(row, &mut ctx)?,
                        expected.execute_scalar(row, &mut ctx)?
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn float_partials_match_vortex_group_order_across_lane_boundaries() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let skip = NumericalAggregateOpts { skip_nans: true };
        let include = NumericalAggregateOpts::include_nans();
        for n in [15usize, 16, 17, 65] {
            let rows: Vec<_> = (0..n).flat_map(|_| [1u32, 4]).collect();
            let counts = [0, n as u64, 0, 0, n as u64];
            let slots = Slots {
                rows: &rows,
                counts: &counts,
                active: &[1, 4],
            };
            for masked in [false, true] {
                // The first three values cancel differently under a left
                // fold and a tree reduction. A skipped NaN keeps its lane.
                let input = PrimitiveArray::from_option_iter((0..n).flat_map(|i| {
                    let value = match i {
                        0 => 1e30,
                        1 => 1.0,
                        2 => -1e30,
                        7 => f64::NAN,
                        _ => 1.0,
                    };
                    [Some(value), (!(masked && i == 3)).then_some(-value)]
                }))
                .into_array();
                let expr = root().bind(input.dtype())?;
                let keys = PrimitiveArray::from_iter([1u32, 4]).into_array();
                let reqs = [
                    AggRequest::expr(expr.clone(), SumV2.bind(skip)),
                    AggRequest::expr(expr.clone(), Mean::combined().bind(PairOptions(skip, skip))),
                    AggRequest::expr(expr, Mean::combined().bind(PairOptions(skip, include))),
                ];
                let actual = slots
                    .aggregate(&input, keys, &reqs, &mut ctx)?
                    .execute::<StructArray>(&mut ctx)?;
                let groups = GroupLists::new(&slots).gather(input, &mut ctx)?;
                for (i, req) in reqs.iter().enumerate() {
                    let expected = aggregate_lists(req, groups.clone(), &mut ctx)?;
                    for group in 0..2 {
                        assert_eq!(
                            actual
                                .unmasked_field(i + 1)
                                .execute_scalar(group, &mut ctx)?,
                            expected.execute_scalar(group, &mut ctx)?,
                            "n={n}, masked={masked}, {req:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
