// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Materialize groups only for functions without a direct slot kernel.

use super::fast::IntegerOp;
use super::sums::singleton_sum;
use super::*;
use crate::kernel::agg::{AggregateExprCse, ExprUseCounts, unwrap_int_to_f64_cast};
use crate::kernel::dict_projection::try_eval_dict_pushdown_canonical;
use crate::plan::SumKind;
use crate::plan::SumWidth;
use vortex_array::arrays::{FixedSizeListArray, ListViewArray, Primitive};
use vortex_buffer::Buffer;
use vortex_mask::Mask;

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
    pub(super) alloc: BufferAllocatorRef,
    pub(super) rows: &'a [u32],
    pub(super) counts: &'a [u64],
    pub(super) active: &'a [usize],
}

fn unwrap_group_by_widened(req: &AggRequest) -> Option<&BoundExpression> {
    let expr = req.input()?;
    let inner = unwrap_int_to_f64_cast(expr)?;
    match FastAggKind::classify(req, expr.dtype()) {
        Some(
            FastAggKind::CountExpr
            | FastAggKind::NullCount
            | FastAggKind::Sum(
                SumKind::SumV2 { .. } | SumKind::Nullable { .. } | SumKind::Mean { .. },
            ),
        ) => Some(inner),
        _ => None,
    }
}

/// A single primitive input can be reduced as IDs are produced. No row
/// permutation, presence bits or materialized ID vector are needed.
pub(super) struct Integers {
    input: Buffer<i64>,
    mins: Vec<i64>,
    proven: bool,
}

impl Integers {
    pub(super) fn new(
        batch: &ArrayRef,
        aggs: &[AggRequest],
        size: usize,
        sums: &mut Vec<i64>,
    ) -> Option<Self> {
        let expr = aggs.iter().find_map(AggRequest::input)?;
        if !matches!(expr.dtype(), DType::Primitive(PType::I64, _)) {
            return None;
        }
        let (mut sum, mut min, mut exact) = (false, false, false);
        for req in aggs {
            if req.input().is_some_and(|e| e != expr) {
                return None;
            }
            match FastAggKind::classify(req, expr.dtype()) {
                Some(FastAggKind::RowCount | FastAggKind::CountExpr) => {}
                Some(FastAggKind::Integer(IntegerOp::Min)) => min = true,
                Some(FastAggKind::Integer(IntegerOp::WrappingSum)) => sum = true,
                Some(FastAggKind::Sum(_)) => {
                    sum = true;
                    exact = true;
                }
                _ => return None,
            }
        }
        if !sum && !min {
            return None;
        }
        // Never evaluate a computed expression speculatively.
        if !expr.is_root() && expr.pure_field_path().is_none() {
            return None;
        }
        let arr = eval_expr_preserving_encoding(batch, expr).ok()?;
        if !matches!(
            arr.validity().ok()?,
            Validity::NonNullable | Validity::AllValid
        ) {
            return None;
        }
        let buffer = arr
            .as_opt::<Primitive>()?
            .buffer_handle()
            .as_host_opt()?
            .clone();
        sums.clear();
        if sum {
            sums.resize(size, 0);
        }
        Some(Self {
            input: Buffer::from_byte_buffer(buffer),
            mins: if min { vec![i64::MAX; size] } else { vec![] },
            proven: !exact || SumWidth::Wide.narrow(&arr),
        })
    }

    #[inline]
    pub(super) fn update(&mut self, sums: &mut [i64], row: usize, slot: usize) -> Option<()> {
        let v = self.input[row];
        if !self.mins.is_empty() {
            self.mins[slot] = self.mins[slot].min(v);
        }
        if !sums.is_empty() {
            let sum = &mut sums[slot];
            *sum = if self.proven {
                sum.wrapping_add(v)
            } else {
                sum.checked_add(v)?
            };
        }
        Some(())
    }

    pub(super) fn finish(
        self,
        slots: &Slots<'_>,
        aggs: &[AggRequest],
        mut cols: Vec<ArrayRef>,
        sums: &[i64],
    ) -> VortexResult<ArrayRef> {
        let names = group_by_field_names(cols.len(), aggs.len());
        let n = slots.active.len();
        let count = || {
            output::primitive(&slots.alloc, slots.active.iter().map(|&s| slots.counts[s]))
                .into_array()
        };
        let column = |v: &[i64]| {
            output::primitive(&slots.alloc, slots.active.iter().map(|&s| v[s])).into_array()
        };
        for req in aggs {
            cols.push(match FastAggKind::classify(req, &req.input_dtype()) {
                Some(FastAggKind::Integer(IntegerOp::Min)) => {
                    column(&self.mins).cast(output_dtype(req)?)?
                }
                Some(FastAggKind::Integer(IntegerOp::WrappingSum)) => {
                    column(sums).cast(output_dtype(req)?)?
                }
                Some(FastAggKind::Sum(kind)) => {
                    slots.finish_narrow(kind, sums, output_dtype(req)?.as_decimal_opt().copied())?
                }
                _ => count(),
            });
        }
        Ok(StructArray::try_new(names, cols, n, Validity::NonNullable)?.into_array())
    }
}

impl Slots<'_> {
    #[cfg(test)]
    pub(super) fn aggregate(
        &self,
        batch: &ArrayRef,
        cols: Vec<ArrayRef>,
        aggs: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        self.aggregate_with_sums(batch, cols, aggs, &mut Vec::new(), ctx)
    }

    pub(super) fn aggregate_with_sums(
        &self,
        batch: &ArrayRef,
        mut cols: Vec<ArrayRef>,
        aggs: &[AggRequest],
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let num_keys = cols.len();
        if let Some(outputs) = self.fused(fused::Layout::Indexed, batch, aggs, sums, ctx)? {
            cols.extend(outputs);
            let names = group_by_field_names(num_keys, aggs.len());
            return Ok(StructArray::try_new(
                names,
                cols,
                self.active.len(),
                Validity::NonNullable,
            )?
            .into_array());
        }
        self.reduce_separately(batch, cols, aggs, sums, ctx)
    }

    pub(super) fn reduce_separately(
        &self,
        batch: &ArrayRef,
        mut cols: Vec<ArrayRef>,
        aggs: &[AggRequest],
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let num_keys = cols.len();
        let mut lists = None;
        let use_counts = ExprUseCounts::from_requests(aggs, unwrap_group_by_widened);
        let mut cse = AggregateExprCse::new(&use_counts);
        cols.reserve(aggs.len());
        if let Some(mut ints) = Integers::new(batch, aggs, self.counts.len(), sums)
            && self
                .rows
                .iter()
                .enumerate()
                .all(|(row, &id)| ints.update(sums, row, id as usize).is_some())
        {
            return ints.finish(self, aggs, cols, sums);
        }
        for req in aggs {
            let kind = FastAggKind::classify(req, &req.input_dtype());
            if let Some(kind) = &kind
                && let Some((mask, mut values, zero)) = cse.selected(batch, req, ctx)?
            {
                let (mut rows, mut counts);
                let slots = if mask.all_true() {
                    self
                } else {
                    rows = Vec::with_capacity(mask.true_count());
                    counts = vec![0; self.counts.len()];
                    if let Mask::Values(bits) = &mask {
                        for &i in bits.indices() {
                            let id = self.rows[i];
                            rows.push(id);
                            counts[id as usize] += 1;
                        }
                    }
                    // Every active group must have a row. An unmatched group
                    // gets one NULL. ELSE 0 needs one zero for any rejection.
                    for &id in self.active {
                        if counts[id] == 0 || zero && counts[id] < self.counts[id] {
                            rows.push(id as u32);
                            counts[id] += 1;
                        }
                    }
                    if rows.len() > values.len() {
                        let dtype = req.input_dtype();
                        let default = if zero {
                            Scalar::zero_value(&dtype)
                        } else {
                            Scalar::null(dtype.clone())
                        };
                        let tail = ConstantArray::new(default, rows.len() - values.len());
                        values = ChunkedArray::try_new(vec![values, tail.into_array()], dtype)?
                            .into_array();
                    }
                    &Slots {
                        alloc: self.alloc.clone(),
                        rows: &rows,
                        counts: &counts,
                        active: self.active,
                    }
                };
                cols.push(slots.accumulate(
                    kind,
                    Some(values),
                    &output_dtype(req)?,
                    false,
                    sums,
                    ctx,
                )?);
                continue;
            }
            let widened_inner = unwrap_group_by_widened(req);
            let widen_to_f64 = widened_inner.is_some();
            let mut input = if let Some(inner_expr) = widened_inner {
                Some(eval_group_by_input(batch, inner_expr, &mut cse, ctx)?)
            } else {
                req.input()
                    .map(|expr| eval_group_by_input(batch, expr, &mut cse, ctx))
                    .transpose()?
            };
            if let (Some(FastAggKind::Sum(SumKind::Mean { .. })), Some(arr)) = (&kind, &input)
                && (arr.dtype().is_float() || widen_to_f64)
                && arr.is::<Dict>()
                && !arr.all_valid(ctx)?
            {
                input = Some(arr.clone().execute::<PrimitiveArray>(ctx)?.into_array());
            }
            // Vortex groups SumV2 by contiguous valid runs, but Mean uses
            // masked lanes. Keep those distinct reduction orders for nulls
            // to preserve the requested rounding.
            let masked_float = match (&kind, &input) {
                (
                    Some(FastAggKind::Sum(SumKind::SumV2 { .. } | SumKind::Nullable { .. })),
                    Some(arr),
                ) if (arr.dtype().is_float() || widen_to_f64) && arr.dtype().is_nullable() => {
                    !arr.validity()?.execute_mask(arr.len(), ctx)?.all_true()
                }
                _ => false,
            };
            let column = if let Some(kind) = kind
                && !masked_float
            {
                self.accumulate(&kind, input, &output_dtype(req)?, widen_to_f64, sums, ctx)?
            } else {
                let mut input = input.ok_or_else(|| vortex_err!("missing aggregate input"))?;
                if widen_to_f64 {
                    input = input.cast(req.input_dtype())?;
                }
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

fn eval_group_by_input(
    batch: &ArrayRef,
    expr: &BoundExpression,
    cse: &mut AggregateExprCse<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let arr = cse.eval_with(batch, expr, &mut try_eval_dict_pushdown_canonical, ctx)?;
    if arr.dtype() == expr.dtype() {
        Ok(arr)
    } else if arr.dtype().eq_ignore_nullability(expr.dtype()) {
        arr.cast(expr.dtype().clone())
    } else {
        vortex_bail!(
            "expected grouped input {}, got {}",
            expr.dtype(),
            arr.dtype()
        )
    }
}

/// Evaluates `expr` over `batch`, pushing single-column dict-pushable scalar expressions
/// (such as `CAST(OCTET_LENGTH(url) AS Float64)`) directly onto `DictArray::values()` so
/// downstream slot accumulators never expand the full row array.
#[cfg(test)]
fn eval_expr_preserving_dict(
    batch: &ArrayRef,
    expr: &BoundExpression,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(pushed) = try_eval_dict_pushdown_canonical(batch, expr, ctx)? {
        return Ok(pushed);
    }
    eval_expr_preserving_encoding(batch, expr)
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

/// One partial per row for arbitrary keys and high cardinalities. Vectorizes
/// counts, sums, means, and identity-on-singletons extrema without per-row `Scalar` calls.
pub(super) fn singleton_groups(
    batch: &ArrayRef,
    mut cols: Vec<ArrayRef>,
    aggs: &[AggRequest],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let n = batch.len();
    let names = group_by_field_names(cols.len(), aggs.len());
    if let Some(sum) = fused::ordered_sum(batch, aggs, None, ctx)? {
        cols.push(sum);
        return Ok(StructArray::try_new(names, cols, n, Validity::NonNullable)?.into_array());
    }
    let use_counts = ExprUseCounts::from_requests(aggs, unwrap_group_by_widened);
    let mut cse = AggregateExprCse::new(&use_counts);
    for req in aggs {
        let Some(inp) = req.input() else {
            cols.push(ConstantArray::new(Scalar::from(1u64), n).into_array());
            continue;
        };
        let kind = FastAggKind::classify(req, inp.dtype());
        let widened_inner = unwrap_group_by_widened(req);
        let widen_to_f64 = widened_inner.is_some();
        let eval_target = widened_inner.unwrap_or(inp);
        let input = eval_group_by_input(batch, eval_target, &mut cse, ctx)?;
        let col = match kind {
            Some(kind @ (FastAggKind::CountExpr | FastAggKind::NullCount)) => {
                let valid = input.validity()?.execute_mask(n, ctx)?;
                let count_valid = matches!(kind, FastAggKind::CountExpr);
                if valid.all_true() || valid.all_false() {
                    ConstantArray::new(Scalar::from(u64::from(valid.all_true() == count_valid)), n)
                        .into_array()
                } else {
                    output::primitive(
                        ctx.allocator(),
                        valid.iter().map(|v| u64::from(v == count_valid)),
                    )
                    .into_array()
                }
            }
            Some(kind @ (FastAggKind::MinF64 { .. } | FastAggKind::MaxF64 { .. }))
                if n <= u32::MAX as usize =>
            {
                Slots {
                    alloc: ctx.allocator().clone(),
                    rows: &(0..n as u32).collect::<Vec<_>>(),
                    counts: &vec![1; n],
                    active: &(0..n).collect::<Vec<_>>(),
                }
                .accumulate(
                    &kind,
                    Some(input),
                    &output_dtype(req)?,
                    false,
                    &mut Vec::new(),
                    ctx,
                )?
            }
            Some(FastAggKind::Sum(sum)) => {
                singleton_sum(sum, input, &output_dtype(req)?, widen_to_f64, ctx)?
            }
            Some(
                FastAggKind::ByteExtremum(_)
                | FastAggKind::Integer(_)
                | FastAggKind::Boolean(_)
                | FastAggKind::Decimal(_)
                | FastAggKind::FloatExtremum { .. },
            ) => input.cast(output_dtype(req)?)?,
            _ => {
                let input = if widen_to_f64 {
                    input.cast(req.input_dtype())?
                } else {
                    input
                };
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
    use vortex_array::aggregate_fn::fns::sum::Sum;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_array::arrays::{DictArray, VarBinViewArray};
    use vortex_array::scalar_fn::ScalarFnVTableExt;
    use vortex_expr::root;
    use vortex_session::VortexSession;

    #[test]
    fn byte_extrema_match_grouped_and_singleton_partials() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let slots = Slots {
            alloc: ctx.allocator().clone(),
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
                .aggregate(&input, vec![keys], &reqs, &mut ctx)?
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
    fn integer_sum_preserves_prefix_overflow_and_all_null_groups() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let slots = Slots {
            alloc: ctx.allocator().clone(),
            rows: &[1, 0, 2, 1, 0, 2, 1],
            counts: &[2, 3, 2],
            active: &[2, 0, 1],
        };
        for input in [
            PrimitiveArray::from_option_iter([
                Some(i64::MAX),
                None,
                Some(-3),
                Some(1),
                None,
                Some(4),
                Some(-1),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(u64::MAX),
                None,
                Some(3),
                Some(1),
                None,
                Some(4),
                Some(0),
            ])
            .into_array(),
        ] {
            let req = AggRequest::expr(root().bind(input.dtype())?, Sum.bind(Default::default()));
            let groups = GroupLists::new(&slots).gather(input.clone(), &mut ctx)?;
            let expected = aggregate_lists(&req, groups, &mut ctx)?;
            let keys = PrimitiveArray::from_iter([2u32, 0, 1]).into_array();
            let actual = slots
                .aggregate(&input, vec![keys], &[req], &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            let partial = actual.unmasked_field(1);
            assert_eq!(partial.dtype(), expected.dtype());
            for group in 0..3 {
                assert_eq!(
                    partial.execute_scalar(group, &mut ctx)?,
                    expected.execute_scalar(group, &mut ctx)?
                );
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
                alloc: ctx.allocator().clone(),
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
                    .aggregate(&input, vec![keys], &reqs, &mut ctx)?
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

    #[test]
    fn dict_pushed_byte_length_matches_oracle_without_expanding_values() -> VortexResult<()> {
        use vortex_array::aggregate_fn::fns::mean::Mean;
        use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
        use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
        use vortex_array::arrays::VarBinViewArray;
        use vortex_array::dtype::Nullability;
        use vortex_array::scalar_fn::builtin::cast::Cast;
        use vortex_expr::get_item;
        use vortex_functions::byte_length::ByteLength;
        use vortex_session::VortexSession;

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let f64_nn = DType::Primitive(PType::F64, Nullability::NonNullable);
        let skip = NumericalAggregateOpts { skip_nans: true };

        for nullable_codes in [false, true] {
            let unique_urls = VarBinViewArray::from_iter_str([
                "",
                "https://example.com",
                "https://google.com/search?q=vortex",
                "a",
            ])
            .into_array();
            let codes_vec: Vec<Option<u16>> = (0..64)
                .map(|i| {
                    if nullable_codes && i % 11 == 0 {
                        None
                    } else {
                        Some((i % 4) as u16)
                    }
                })
                .collect();
            let codes = if nullable_codes {
                PrimitiveArray::from_option_iter(codes_vec).into_array()
            } else {
                PrimitiveArray::from_iter(codes_vec.into_iter().flatten()).into_array()
            };
            let url_dict = DictArray::try_new(codes, unique_urls)?.into_array();
            let batch = StructArray::try_new(
                FieldNames::from(["url"]),
                vec![url_dict],
                64,
                Validity::NonNullable,
            )?
            .into_array();

            let url_expr = get_item("url", root()).bind(batch.dtype())?;
            let bl_expr = BoundExpression::try_new(
                ByteLength.bind(vortex_array::scalar_fn::EmptyOptions),
                [url_expr],
            )?;
            let cast_expr = BoundExpression::try_new(
                Cast.bind(f64_nn.with_nullability(bl_expr.dtype().nullability())),
                [bl_expr],
            )?;

            // Verify pushdown preserves DictArray encoding without expanding rows.
            let pushed = eval_expr_preserving_dict(&batch, &cast_expr, &mut ctx)?;
            assert!(
                pushed.is::<Dict>(),
                "expected DictArray after pushdown, got {}",
                pushed.encoding_id()
            );
            let pushed_dict = pushed.as_opt::<Dict>().unwrap();
            assert_eq!(pushed_dict.values().len(), 4);

            // Verify group-by SumV2 & Mean match the expanded oracle exactly.
            let rows: Vec<u32> = (0..64).map(|i| (i % 3) as u32).collect();
            let mut counts = [0u64; 3];
            for &r in &rows {
                counts[r as usize] += 1;
            }
            let slots = Slots {
                alloc: ctx.allocator().clone(),
                rows: &rows,
                counts: &counts,
                active: &[0, 1, 2],
            };
            let keys = PrimitiveArray::from_iter([0u32, 1, 2]).into_array();
            let reqs = [
                AggRequest::expr(cast_expr.clone(), SumV2.bind(skip)),
                AggRequest::expr(
                    cast_expr.clone(),
                    Mean::combined().bind(PairOptions(skip, skip)),
                ),
            ];
            let actual = slots
                .aggregate(&batch, vec![keys], &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            let expanded_input = apply_bound_rebound(batch, &cast_expr)?
                .execute::<Canonical>(&mut ctx)?
                .into_array();
            let groups = GroupLists::new(&slots).gather(expanded_input, &mut ctx)?;
            for (i, req) in reqs.iter().enumerate() {
                let expected = aggregate_lists(req, groups.clone(), &mut ctx)?;
                for g in 0..3 {
                    assert_eq!(
                        actual.unmasked_field(i + 1).execute_scalar(g, &mut ctx)?,
                        expected.execute_scalar(g, &mut ctx)?,
                        "nullable_codes={nullable_codes}, agg={i}, group={g}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn sum_dict_supports_signed_codes_and_singleton_groups_preserves_dict() -> VortexResult<()> {
        use vortex_array::dtype::Nullability;
        use vortex_array::scalar_fn::ScalarFnVTableExt;
        use vortex_array::scalar_fn::builtin::cast::Cast;
        use vortex_expr::get_item;
        use vortex_functions::byte_length::ByteLength;

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let skip = NumericalAggregateOpts { skip_nans: true };
        let f64_nn = DType::Primitive(PType::F64, Nullability::NonNullable);
        let vals_i64 = PrimitiveArray::from_iter([10i64, -3, 25, 0]).into_array();
        let vals_f64 = PrimitiveArray::from_iter([1.5f64, 2.5, -0.5, 4.0]).into_array();
        let unique_urls = VarBinViewArray::from_iter_str(["a", "bb", "ccc", "dddd"]).into_array();

        let rows: Vec<u32> = (0..16).map(|i| (i % 3) as u32).collect();
        let mut counts = [0u64; 3];
        for &r in &rows {
            counts[r as usize] += 1;
        }
        let slots = Slots {
            alloc: ctx.allocator().clone(),
            rows: &rows,
            counts: &counts,
            active: &[0, 1, 2],
        };
        let keys = PrimitiveArray::from_iter([0u32, 1, 2]).into_array();

        // Test both i16 and i32 signed codes (including null rows).
        for use_i32 in [false, true] {
            let codes_nullable = if use_i32 {
                PrimitiveArray::from_option_iter((0..16i32).map(|i| (i % 5 != 0).then_some(i % 4)))
                    .into_array()
            } else {
                PrimitiveArray::from_option_iter((0..16i16).map(|i| (i % 5 != 0).then_some(i % 4)))
                    .into_array()
            };
            let codes_nn = if use_i32 {
                PrimitiveArray::from_iter((0..16i32).map(|i| i % 4)).into_array()
            } else {
                PrimitiveArray::from_iter((0..16i16).map(|i| i % 4)).into_array()
            };

            let dict_i64 =
                DictArray::try_new(codes_nullable.clone(), vals_i64.clone())?.into_array();
            let dict_f64 = DictArray::try_new(codes_nn, vals_f64.clone())?.into_array();
            let dict_url = DictArray::try_new(codes_nullable, unique_urls.clone())?.into_array();

            let batch = StructArray::try_new(
                FieldNames::from(["vi", "vf", "url"]),
                vec![dict_i64, dict_f64, dict_url],
                16,
                Validity::NonNullable,
            )?
            .into_array();

            let vi_expr = get_item("vi", root()).bind(batch.dtype())?;
            let vf_expr = get_item("vf", root()).bind(batch.dtype())?;
            let url_expr = get_item("url", root()).bind(batch.dtype())?;
            let bl_expr = BoundExpression::try_new(
                ByteLength.bind(vortex_array::scalar_fn::EmptyOptions),
                [url_expr],
            )?;
            let cast_expr = BoundExpression::try_new(
                Cast.bind(f64_nn.with_nullability(bl_expr.dtype().nullability())),
                [bl_expr],
            )?;

            let reqs = [
                AggRequest::expr(vi_expr.clone(), Sum.bind(skip)),
                AggRequest::expr(vi_expr.clone(), SumV2.bind(skip)),
                AggRequest::expr(vf_expr.clone(), SumV2.bind(skip)),
                AggRequest::expr(
                    vf_expr.clone(),
                    Mean::combined().bind(PairOptions(skip, skip)),
                ),
                AggRequest::expr(cast_expr.clone(), SumV2.bind(skip)),
            ];
            let actual = slots
                .aggregate(&batch, vec![keys.clone()], &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            for (i, req) in reqs.iter().enumerate() {
                let expanded_input = apply_bound_rebound(batch.clone(), req.input().unwrap())?
                    .execute::<Canonical>(&mut ctx)?
                    .into_array();
                let groups = GroupLists::new(&slots).gather(expanded_input, &mut ctx)?;
                let expected = aggregate_lists(req, groups, &mut ctx)?;
                for g in 0..3 {
                    assert_eq!(
                        actual.unmasked_field(i + 1).execute_scalar(g, &mut ctx)?,
                        expected.execute_scalar(g, &mut ctx)?,
                        "use_i32={use_i32}, agg={i}, group={g}"
                    );
                }
            }

            // Exercise `singleton_groups` with a dict-pushable expression.
            let sum_req = AggRequest::expr(cast_expr.clone(), SumV2.bind(skip));
            let row_keys = PrimitiveArray::from_iter(0u32..16).into_array();
            let singleton = singleton_groups(
                &batch,
                vec![row_keys],
                std::slice::from_ref(&sum_req),
                &mut ctx,
            )?
            .execute::<StructArray>(&mut ctx)?;
            let expected_url = apply_bound_rebound(batch, &cast_expr)?
                .execute::<Canonical>(&mut ctx)?
                .into_array();
            let expected_groups =
                FixedSizeListArray::try_new(expected_url, 1, Validity::NonNullable, 16)?;
            let expected_partials =
                aggregate_lists(&sum_req, expected_groups.into_array(), &mut ctx)?;
            for row in 0..16 {
                assert_eq!(
                    singleton.unmasked_field(1).execute_scalar(row, &mut ctx)?,
                    expected_partials.execute_scalar(row, &mut ctx)?,
                    "singleton_groups mismatch use_i32={use_i32}, row={row}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn singleton_mean_sum_v2_and_widened_int_to_f64_match_oracle() -> VortexResult<()> {
        use vortex_array::dtype::Nullability;
        use vortex_array::scalar_fn::builtin::cast::Cast;
        use vortex_expr::get_item;

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let skip = NumericalAggregateOpts { skip_nans: true };
        let include = NumericalAggregateOpts::include_nans();

        let i32_col = PrimitiveArray::from_option_iter([
            Some(-10_i32),
            None,
            Some(0),
            Some(42),
            None,
            Some(100),
        ])
        .into_array();
        let u16_col =
            PrimitiveArray::from_option_iter([Some(1_u16), Some(2), None, Some(5), Some(8), None])
                .into_array();
        let f64_col = PrimitiveArray::from_option_iter([
            Some(1.5_f64),
            None,
            Some(f64::NAN),
            Some(-3.25),
            Some(0.0),
            None,
        ])
        .into_array();
        let all_null_f64 = PrimitiveArray::from_option_iter([None::<f64>; 6]).into_array();

        let batch = StructArray::try_new(
            FieldNames::from(["i", "u", "f", "n"]),
            vec![i32_col, u16_col, f64_col, all_null_f64],
            6,
            Validity::NonNullable,
        )?
        .into_array();

        let i_e = get_item("i", root()).bind(batch.dtype())?;
        let u_e = get_item("u", root()).bind(batch.dtype())?;
        let f_e = get_item("f", root()).bind(batch.dtype())?;
        let n_e = get_item("n", root()).bind(batch.dtype())?;
        let i_f64 = BoundExpression::try_new(
            Cast.bind(DType::Primitive(PType::F64, Nullability::Nullable)),
            [i_e.clone()],
        )?;

        let reqs = [
            AggRequest::expr(i_e.clone(), Mean::combined().bind(PairOptions(skip, skip))),
            AggRequest::expr(u_e.clone(), Mean::combined().bind(PairOptions(skip, skip))),
            AggRequest::expr(f_e.clone(), Mean::combined().bind(PairOptions(skip, skip))),
            AggRequest::expr(
                f_e.clone(),
                Mean::combined().bind(PairOptions(skip, include)),
            ),
            AggRequest::expr(
                f_e.clone(),
                Mean::combined().bind(PairOptions(include, include)),
            ),
            AggRequest::expr(n_e.clone(), Mean::combined().bind(PairOptions(skip, skip))),
            AggRequest::expr(
                i_f64.clone(),
                Mean::combined().bind(PairOptions(skip, skip)),
            ),
            AggRequest::expr(i_f64.clone(), SumV2.bind(skip)),
            AggRequest::expr(f_e.clone(), SumV2.bind(skip)),
            AggRequest::expr(f_e, SumV2.bind(include)),
            AggRequest::expr(i_e.clone(), Sum.bind(skip)),
            AggRequest::expr(u_e.clone(), Sum.bind(skip)),
            AggRequest::expr(i_e, SumV2.bind(skip)),
            AggRequest::expr(u_e, SumV2.bind(skip)),
            AggRequest::expr(n_e, SumV2.bind(skip)),
        ];

        let row_keys = PrimitiveArray::from_iter(0_u32..6).into_array();
        let actual = singleton_groups(&batch, vec![row_keys], &reqs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;

        for (idx, req) in reqs.iter().enumerate() {
            let expanded = apply_bound_rebound(batch.clone(), req.input().unwrap())?
                .execute::<Canonical>(&mut ctx)?
                .into_array();
            let lists = FixedSizeListArray::try_new(expanded, 1, Validity::NonNullable, 6)?;
            let expected = aggregate_lists(req, lists.into_array(), &mut ctx)?;
            assert_eq!(actual.unmasked_field(idx + 1).dtype(), expected.dtype());
            for row in 0..6 {
                assert_eq!(
                    actual
                        .unmasked_field(idx + 1)
                        .execute_scalar(row, &mut ctx)?,
                    expected.execute_scalar(row, &mut ctx)?,
                    "singleton mismatch agg={idx} row={row}"
                );
            }
        }

        // Verify masked floats + direct int->f64 widening on grouped `Slots`.
        let rows = [0_u32, 1, 0, 1, 0, 1];
        let counts = [3_u64, 3];
        let slots = Slots {
            alloc: ctx.allocator().clone(),
            rows: &rows,
            counts: &counts,
            active: &[0, 1],
        };
        let keys = PrimitiveArray::from_iter([0_u32, 1]).into_array();
        let grouped = slots
            .aggregate(&batch, vec![keys], &reqs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        for (idx, req) in reqs.iter().enumerate() {
            let expanded = apply_bound_rebound(batch.clone(), req.input().unwrap())?
                .execute::<Canonical>(&mut ctx)?
                .into_array();
            let groups = GroupLists::new(&slots).gather(expanded, &mut ctx)?;
            let expected = aggregate_lists(req, groups, &mut ctx)?;
            for g in 0..2 {
                assert_eq!(
                    grouped
                        .unmasked_field(idx + 1)
                        .execute_scalar(g, &mut ctx)?,
                    expected.execute_scalar(g, &mut ctx)?,
                    "grouped mismatch agg={idx} group={g}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn decimal_grouped_and_singleton_match_aggregate_lists() -> VortexResult<()> {
        use vortex_array::arrays::DecimalArray;
        use vortex_array::dtype::DecimalDType;

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let opts = NumericalAggregateOpts::default();

        // Cover Decimal(I8, I16, I32, I64, I128), non-null & nullable, all-null group,
        // DictArray<Decimal>, and precision/backing overflow!
        let d8 = DecimalArray::from_option_iter(
            [Some(12i8), None, Some(-5), Some(90), None, Some(10)],
            DecimalDType::new(2, 1),
        )
        .into_array();
        let d16 =
            DecimalArray::from_iter([100i16, -250, 300, 400, -100, 50], DecimalDType::new(4, 2))
                .into_array();
        let d32 = DecimalArray::from_option_iter(
            [Some(1_000i32), Some(2_000), None, Some(-500), None, Some(0)],
            DecimalDType::new(8, 2),
        )
        .into_array();
        let d64 = DecimalArray::from_option_iter(
            [
                Some(100_000_000i64),
                None,
                Some(-50_000_000),
                Some(25_000_000),
                None,
                Some(75_000_000),
            ],
            DecimalDType::new(15, 2),
        )
        .into_array();
        // TPC-H Q18 shape: non-null Decimal128(15, 2) stored as i128 (zero-copy singleton path!)
        let d128_nn = DecimalArray::from_iter(
            [1500i128, 2500, 3500, 4500, 5500, 6500],
            DecimalDType::new(15, 2),
        )
        .into_array();
        // Nullable Decimal128(38, 2) with values summing past i128::MAX into i256 partial!
        let d128_wide = DecimalArray::from_option_iter(
            [
                Some(10i128.pow(37)),
                None,
                Some(10i128.pow(37)),
                Some(-5i128 * 10i128.pow(36)),
                None,
                Some(10i128.pow(37)),
            ],
            DecimalDType::new(38, 2),
        )
        .into_array();
        // Dict-encoded DecimalArray.
        let dict_vals = DecimalArray::from_option_iter(
            [Some(1234i64), None, Some(-5678)],
            DecimalDType::new(10, 2),
        )
        .into_array();
        let dict_codes = PrimitiveArray::from_iter([0u32, 1, 2, 0, 1, 2]).into_array();
        let d_dict = DictArray::try_new(dict_codes, dict_vals)?.into_array();

        let slots = Slots {
            alloc: ctx.allocator().clone(),
            rows: &[0, 1, 0, 2, 1, 0],
            counts: &[3, 2, 1],
            active: &[2, 0, 1],
        };

        for input in [d8, d16, d32, d64, d128_nn, d128_wide, d_dict] {
            let expr = root().bind(input.dtype())?;
            let reqs = [
                AggRequest::expr(expr.clone(), SumV2.bind(opts)),
                AggRequest::expr(expr.clone(), Mean::combined().bind(PairOptions(opts, opts))),
                AggRequest::expr(expr.clone(), Min.bind(opts)),
                AggRequest::expr(expr.clone(), Max.bind(opts)),
                AggRequest::expr(expr, Count.bind(opts)),
            ];
            for req in &reqs {
                assert!(
                    FastAggKind::classify(req, &req.input_dtype()).is_some(),
                    "expected FastAggKind fast path for Decimal agg {:?}",
                    req.func()
                );
            }

            let keys = PrimitiveArray::from_iter([2u32, 0, 1]).into_array();
            let grouped = slots
                .aggregate(&input, vec![keys], &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            let canonical_in = input.clone().execute::<Canonical>(&mut ctx)?.into_array();
            let groups = GroupLists::new(&slots).gather(canonical_in.clone(), &mut ctx)?;
            for (idx, req) in reqs.iter().enumerate() {
                let expected = aggregate_lists(req, groups.clone(), &mut ctx)?;
                let actual_col = grouped.unmasked_field(idx + 1);
                assert_eq!(actual_col.dtype(), expected.dtype());
                for g in 0..3 {
                    assert_eq!(
                        actual_col.execute_scalar(g, &mut ctx)?,
                        expected.execute_scalar(g, &mut ctx)?,
                        "grouped decimal mismatch dtype={} agg={idx} group={g}",
                        input.dtype()
                    );
                }
            }

            let single_keys = PrimitiveArray::from_iter(0u32..6).into_array();
            let singles = singleton_groups(&input, vec![single_keys], &reqs, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
            let lists = FixedSizeListArray::try_new(canonical_in, 1, Validity::NonNullable, 6)?;
            for (idx, req) in reqs.iter().enumerate() {
                let expected = aggregate_lists(req, lists.clone().into_array(), &mut ctx)?;
                let actual_col = singles.unmasked_field(idx + 1);
                assert_eq!(actual_col.dtype(), expected.dtype());
                for row in 0..6 {
                    assert_eq!(
                        actual_col.execute_scalar(row, &mut ctx)?,
                        expected.execute_scalar(row, &mut ctx)?,
                        "singleton decimal mismatch dtype={} agg={idx} row={row}",
                        input.dtype()
                    );
                }
            }
        }
        Ok(())
    }
}
