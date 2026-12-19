// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Materialize groups only for functions without a direct slot kernel.

use super::*;
use crate::compile::ScanProgram;
use crate::compile::dict_pushdown::DictPushdownCompiler;
use crate::morsel::Shared;
use crate::plan::Field;
use vortex_array::arrays::dict::{DictArrayExt, DictArraySlotsExt};
use vortex_array::arrays::{DictArray, FixedSizeListArray, ListViewArray};
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_expr::traversal::{NodeExt, Transformed};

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
        mut cols: Vec<ArrayRef>,
        aggs: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let num_keys = cols.len();
        let mut lists = None;
        cols.reserve(aggs.len());
        for req in aggs {
            let input = req
                .input()
                .map(|expr| eval_expr_preserving_dict(batch, expr, ctx))
                .transpose()?;
            let kind = FastAggKind::classify(req, &req.input_dtype());
            // Vortex groups SumV2 by contiguous valid runs, but Mean uses
            // masked lanes. Keep those distinct reduction orders for nulls.
            let masked_float = match (&kind, &input) {
                (Some(FastAggKind::Sum(_)), Some(arr))
                    if arr.dtype().is_float() && arr.dtype().is_nullable() =>
                {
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

fn try_resolve_dict_target(
    node: &BoundExpression,
    batch: &ArrayRef,
) -> Option<(ArrayRef, BoundExpression)> {
    let (fp, leaf_expr) = DictPushdownCompiler::rewrite_single_field_path(node)?;
    let mut cur = batch.clone();
    for (idx_in_path, part) in fp.parts().iter().enumerate() {
        if cur.is::<Dict>() {
            let mut sub_expr = BoundExpression::new_root(cur.dtype().clone());
            for rem in &fp.parts()[idx_in_path..] {
                let Field::Name(fname) = rem else {
                    return None;
                };
                sub_expr =
                    BoundExpression::try_new(GetItem.bind(fname.clone()), [sub_expr]).ok()?;
            }
            let rewrapped = leaf_expr
                .transform_down(|n| {
                    if n.is_root() {
                        return Ok(Transformed::yes(sub_expr.clone()));
                    }
                    Ok(Transformed::no(n))
                })
                .ok()?
                .into_inner();
            return Some((cur, rewrapped));
        }
        let Field::Name(fname) = part else {
            return None;
        };
        let st = cur.as_opt::<Struct>()?;
        if cur.dtype().is_nullable()
            && !matches!(
                st.struct_validity(),
                Validity::NonNullable | Validity::AllValid
            )
        {
            return None;
        }
        cur = st.unmasked_field_by_name(fname).ok()?.clone();
    }
    Some((cur, leaf_expr))
}

/// Evaluates `expr` over `batch`, pushing single-column dict-pushable scalar expressions
/// (such as `CAST(OCTET_LENGTH(url) AS Float64)`) directly onto `DictArray::values()` so
/// downstream slot accumulators never expand the full row array.
fn eval_expr_preserving_dict(
    batch: &ArrayRef,
    expr: &BoundExpression,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if expr.is_root() || expr.pure_field_path().is_some() {
        return eval_expr_preserving_encoding(batch, expr);
    }
    if let Some((target_arr, col_expr)) = try_resolve_dict_target(expr, batch)
        && let Some(dict) = target_arr.as_opt::<Dict>()
        && ScanProgram::is_dict_pushable_col_expr(&col_expr, dict.codes().dtype().is_nullable())
    {
        // Unwrap `Shared` so negative-cost kernels (e.g. FSST `byte_length`) run directly on the
        // uncanonical source without triggering lazy canonicalization.
        let uncanonical_vals = Shared::unwrap_current(dict.values());
        let applied = apply_bound_rebound(uncanonical_vals, &col_expr)?;
        let mut eval_values = applied.execute::<Canonical>(ctx)?.into_array();
        if expr.dtype().is_nullable()
            && !eval_values.dtype().is_nullable()
            && !dict.codes().dtype().is_nullable()
        {
            eval_values = eval_values
                .cast(eval_values.dtype().as_nullable())?
                .execute::<Canonical>(ctx)?
                .into_array();
        }
        let mut out_dict_arr = DictArray::try_new(dict.codes().clone(), eval_values)?;
        if dict.has_all_values_referenced() {
            // SAFETY: evaluating a per-entry scalar expression preserves 1-to-1 value indexing.
            out_dict_arr = unsafe { out_dict_arr.set_all_values_referenced(true) };
        }
        let mut out_dict = out_dict_arr.into_array();
        if out_dict.dtype() != expr.dtype() && out_dict.dtype().eq_ignore_nullability(expr.dtype())
        {
            out_dict = out_dict.cast(expr.dtype().clone())?;
        }
        return Ok(out_dict);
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
        let input = eval_expr_preserving_dict(batch, inp, ctx)?;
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
    fn eval_expr_preserving_dict_byte_length_does_not_canonicalize_shared_values() -> VortexResult<()>
    {
        use crate::morsel::SharedArrayExt;
        use vortex_array::arrays::ConstantArray;
        use vortex_array::dtype::Nullability;
        use vortex_array::scalar::Scalar;
        use vortex_array::scalar_fn::builtin::cast::Cast;
        use vortex_expr::get_item;
        use vortex_functions::byte_length::ByteLength;
        use vortex_session::VortexSession;

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let raw_urls = ConstantArray::new(Scalar::from("https://example.com"), 4).into_array();
        assert!(!raw_urls.is_canonical());
        let shared_urls = Shared::wrap(raw_urls);
        assert!(shared_urls.is::<Shared>());

        let codes = PrimitiveArray::from_iter([0u8, 1, 2, 3, 0, 1, 2, 3]).into_array();
        let url_dict = DictArray::try_new(codes, shared_urls.clone())?.into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["url"]),
            vec![url_dict],
            8,
            Validity::NonNullable,
        )?
        .into_array();

        let url_expr = get_item("url", root()).bind(batch.dtype())?;
        let bl_expr = BoundExpression::try_new(
            ByteLength.bind(vortex_array::scalar_fn::EmptyOptions),
            [url_expr],
        )?;
        let f64_nn = DType::Primitive(PType::F64, Nullability::NonNullable);
        let cast_expr = BoundExpression::try_new(
            Cast.bind(f64_nn.with_nullability(bl_expr.dtype().nullability())),
            [bl_expr],
        )?;

        let pushed = eval_expr_preserving_dict(&batch, &cast_expr, &mut ctx)?;
        assert!(pushed.is::<Dict>());
        let shared_view = shared_urls.as_opt::<Shared>().unwrap();
        assert!(
            shared_view.cached_canonical().is_none(),
            "byte_length in group_by must not trigger Shared canonicalization"
        );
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
                rows: &rows,
                counts: &counts,
                active: &[0, 1, 2],
            };
            let keys = PrimitiveArray::from_iter([0u32, 1, 2]).into_array();
            let reqs = [
                AggRequest::expr(cast_expr.clone(), SumV2.bind(skip)),
                AggRequest::expr(cast_expr.clone(), Mean::combined().bind(PairOptions(skip, skip))),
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
                        actual
                            .unmasked_field(i + 1)
                            .execute_scalar(g, &mut ctx)?,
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

            let dict_i64 = DictArray::try_new(codes_nullable.clone(), vals_i64.clone())?.into_array();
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
                AggRequest::expr(vi_expr.clone(), SumV2.bind(skip)),
                AggRequest::expr(vf_expr.clone(), SumV2.bind(skip)),
                AggRequest::expr(vf_expr.clone(), Mean::combined().bind(PairOptions(skip, skip))),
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
                        actual
                            .unmasked_field(i + 1)
                            .execute_scalar(g, &mut ctx)?,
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
                    singleton
                        .unmasked_field(1)
                        .execute_scalar(row, &mut ctx)?,
                    expected_partials.execute_scalar(row, &mut ctx)?,
                    "singleton_groups mismatch use_i32={use_i32}, row={row}"
                );
            }
        }
        Ok(())
    }
}
