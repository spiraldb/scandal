//! Scalar partials and shared expression evaluation for grouped and scalar aggregates.
mod checked;
mod float;
mod selection;
#[cfg(test)]
mod strict_float;
mod widen;
mod zone;
pub(crate) use widen::unwrap_int_to_f64_cast;

use crate::plan::{Reduction, SumKind};
use std::fmt;

use rustc_hash::FxHashMap;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Constant, ConstantArray, Dict, RunEnd, ScalarFnArray, Struct, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::plan::{AccumulatorRef, AggRequest, AggregateFnRef, BoundFieldExt, Field};

/// Per-aggregate accumulator slot for a scan worker.
enum AccumulatorSlot {
    /// 0-I/O row counter for `COUNT(*)`.
    CountStar(u64),
    /// Open Vortex `AccumulatorRef` (built-in or custom `AggregateFnVTable`).
    Accumulator {
        func: AggregateFnRef,
        partial_dtype: Option<DType>,
        reduction: Reduction,
        acc: AccumulatorRef,
        unrestricted: bool,
    },
}

impl AccumulatorSlot {
    fn new(req: &AggRequest) -> VortexResult<Self> {
        let Some(input) = req.input() else {
            return Ok(Self::CountStar(0));
        };
        Ok(Self::Accumulator {
            func: req.func().clone(),
            partial_dtype: req.partial_dtype(),
            reduction: req.reduction(),
            acc: Self::accumulator(req.func(), input.dtype())?,
            unrestricted: req.permits_concatenated_partials(),
        })
    }

    fn accumulate_array(
        &mut self,
        request: &AggRequest,
        batch: &ArrayRef,
        cse: &mut AggregateExprCse<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let n = batch.len() as u64;
        match self {
            AccumulatorSlot::CountStar(total) => {
                *total = AccumulatorSet::checked_count(*total, n)?;
            }
            AccumulatorSlot::Accumulator { acc, reduction, .. } => {
                let expr = request.input().unwrap();
                if let Some(kind) = request.strict_float_sum() {
                    return kind.fold_float(acc, cse.eval(batch, expr, ctx)?, ctx);
                }
                if let Some(inner_expr) = request.widened_input() {
                    let inner = cse.eval(batch, inner_expr, ctx)?;
                    widen::accumulate_widened(*reduction, acc, &inner, expr.dtype(), ctx)?;
                    return Ok(());
                }
                let evaluated =
                    if let Some((mask, values, zero)) = cse.selected(batch, request, ctx)? {
                        if zero && !mask.all_true() {
                            let zero = ConstantArray::new(Scalar::zero_value(expr.dtype()), 1);
                            acc.accumulate(&zero.into_array(), ctx)?;
                        }
                        if values.is_empty() {
                            return Ok(());
                        }
                        values
                    } else {
                        cse.eval(batch, expr, ctx)?
                    };
                let input_dtype = expr.dtype();
                let typed_batch = if evaluated.dtype() != input_dtype
                    && evaluated.dtype().eq_ignore_nullability(input_dtype)
                {
                    ArrayBuiltins::cast(&evaluated, input_dtype.clone())?
                } else {
                    evaluated
                };
                AccumulatorSlot::accumulate(*reduction, acc, typed_batch, ctx)?;
            }
        }
        Ok(())
    }
}

impl fmt::Debug for AccumulatorSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CountStar(n) => f.debug_tuple("CountStar").field(n).finish(),
            Self::Accumulator { func, .. } => {
                f.debug_struct("Accumulator").field("func", func).finish()
            }
        }
    }
}

/// Worker-local aggregate state across all [`AggRequest`]s in `Emit::Aggregate`.
#[derive(Debug)]
pub struct AccumulatorSet {
    slots: Vec<AccumulatorSlot>,
    use_counts: ExprUseCounts,
}

impl AccumulatorSet {
    fn checked_count(a: u64, b: u64) -> VortexResult<u64> {
        a.checked_add(b)
            .ok_or_else(|| vortex_err!("COUNT(*) overflow"))
    }
    /// A host may accept additional functions for unordered merging.
    pub fn new(
        requests: &[AggRequest],
        accepts: impl Fn(&AggRequest) -> bool,
    ) -> VortexResult<Self> {
        for req in requests {
            vortex_ensure!(
                req.permits_reordered_partials() || accepts(req),
                "aggregate does not permit parallel merge: {:?}",
                req.func()
            );
        }
        Self::try_new(requests)
    }

    pub fn merge(&mut self, batch: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        vortex_ensure!(batch.len() == 1, "expected a single scalar partial");
        let row = batch.execute_scalar(0, ctx)?;
        let states = row
            .as_struct_opt()
            .ok_or_else(|| vortex_err!("expected a state row"))?;
        let fields = states
            .fields_iter()
            .ok_or_else(|| vortex_err!("expected a row of partials"))?;
        vortex_ensure!(fields.len() == self.slots.len(), "invalid state row");
        for (slot, partial) in fields.enumerate() {
            self.merge_planned_partial(slot, &partial)?;
        }
        Ok(())
    }

    pub(crate) fn try_new(requests: &[AggRequest]) -> VortexResult<Self> {
        let slots = requests
            .iter()
            .map(AccumulatorSlot::new)
            .collect::<VortexResult<_>>()?;
        let use_counts = if requests
            .iter()
            .filter_map(AggRequest::input)
            .any(crate::condition::is_dynamic)
        {
            ExprUseCounts::default()
        } else {
            ExprUseCounts::from_requests(requests, AggRequest::widened_input)
        };
        Ok(Self { slots, use_counts })
    }

    /// Adds an exact row count directly into all `CountStar` slots (`0` leaf reads/decodes).
    pub(crate) fn add_row_count(&mut self, rows: u64) -> VortexResult<()> {
        for slot in &mut self.slots {
            match slot {
                AccumulatorSlot::CountStar(total) => *total = Self::checked_count(*total, rows)?,
                AccumulatorSlot::Accumulator { .. } => {}
            }
        }
        Ok(())
    }

    pub(crate) fn merge_partial(&mut self, idx: usize, partial: &Scalar) -> VortexResult<()> {
        if let Some(AccumulatorSlot::Accumulator {
            unrestricted: false,
            ..
        }) = self.slots.get(idx)
        {
            vortex_bail!("cannot append an unproven aggregate partial at slot {idx}");
        }
        self.merge_planned_partial(idx, partial)
    }

    /// Fold a summary, cache record or projected state admitted by the planner.
    pub(crate) fn merge_planned_partial(
        &mut self,
        idx: usize,
        partial: &Scalar,
    ) -> VortexResult<()> {
        let Some(slot) = self.slots.get_mut(idx) else {
            vortex_bail!("Aggregate slot index {idx} out of bounds");
        };
        match slot {
            AccumulatorSlot::CountStar(total) => {
                let n = partial
                    .as_primitive_opt()
                    .and_then(|p| p.as_::<u64>())
                    .ok_or_else(|| {
                        vortex_err!(
                            "COUNT(*) partial must be u64 scalar, got {}",
                            partial.dtype()
                        )
                    })?;
                *total = Self::checked_count(*total, n)?;
                Ok(())
            }
            AccumulatorSlot::Accumulator {
                partial_dtype, acc, ..
            } => {
                if let Some(expected_dt) = partial_dtype
                    && partial.dtype() != expected_dt
                    && partial.dtype().eq_ignore_nullability(expected_dt)
                    && (!partial.is_null() || expected_dt.is_nullable())
                {
                    let aligned = align_scalar_nullability(partial, expected_dt)?;
                    acc.combine_partials(&aligned)?;
                } else {
                    acc.combine_partials(partial)?;
                }
                Ok(())
            }
        }
    }

    /// Evaluate this batch’s inputs, deduplicating
    /// shared input expressions and subexpressions across slots (e.g. `COUNT(expr)` + `SUM(expr)`
    /// or TPC-H Q1 `ext * (1 - disc)` reused inside `ext * (1 - disc) * (1 + tax)`).
    pub(crate) fn accumulate_batch(
        &mut self,
        requests: &[AggRequest],
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let mut cse = AggregateExprCse::new(&self.use_counts);
        for (slot, request) in self.slots.iter_mut().zip(requests) {
            slot.accumulate_array(request, batch, &mut cse, ctx)?;
        }
        Ok(())
    }

    /// Export and reset one partial row, including identities for empty inputs.
    pub(crate) fn flush_partials(&mut self, names: FieldNames) -> VortexResult<ArrayRef> {
        self.flush_group(names, Vec::with_capacity(self.slots.len()))
    }

    /// One group, including the global group with no keys.
    pub(crate) fn flush_group(
        &mut self,
        names: FieldNames,
        mut columns: Vec<ArrayRef>,
    ) -> VortexResult<ArrayRef> {
        columns.reserve(self.slots.len());
        for slot in &mut self.slots {
            let value = match slot {
                AccumulatorSlot::CountStar(n) => Scalar::from(std::mem::take(n)),
                AccumulatorSlot::Accumulator { acc, .. } => acc.flush()?,
            };
            columns.push(ConstantArray::new(value, 1).into_array());
        }
        let row = StructArray::try_new(names, columns, 1, Validity::NonNullable)?.into_array();
        Ok(row)
    }

    /// Snapshot attained extrema without resetting any state.
    pub(crate) fn export_partials(&self) -> VortexResult<Vec<Scalar>> {
        self.slots
            .iter()
            .map(|slot| match slot {
                AccumulatorSlot::CountStar(n) => Ok(Scalar::from(*n)),
                AccumulatorSlot::Accumulator { acc, .. } => acc.partial_scalar(),
            })
            .collect()
    }

    /// Finalizes all accumulators into output `Scalar`s, surfacing checked integer/decimal `SUM`
    /// overflow as `Err` rather than silent `NULL`.
    pub fn finish(mut self) -> VortexResult<Vec<Scalar>> {
        self.finish_reset()
    }

    pub(crate) fn finish_reset(&mut self) -> VortexResult<Vec<Scalar>> {
        let mut out = Vec::with_capacity(self.slots.len());
        for slot in &mut self.slots {
            match slot {
                AccumulatorSlot::CountStar(n) => {
                    let count = *n;
                    *n = 0;
                    out.push(Scalar::from(count));
                }
                AccumulatorSlot::Accumulator { reduction, acc, .. } => {
                    match reduction {
                        Reduction::Sum(SumKind::SumV2 { .. }) => {
                            let ps = acc.partial_scalar()?;
                            let overflowed = ps
                                .as_struct_opt()
                                .and_then(|st| st.field("is_overflow"))
                                .and_then(|f| f.as_bool_opt().and_then(|b| b.value()))
                                .unwrap_or(false);
                            if overflowed {
                                vortex_bail!("Arithmetic overflow in SUM aggregate");
                            }
                        }
                        Reduction::Sum(SumKind::Legacy { .. })
                            if acc.partial_scalar()?.is_null() =>
                        {
                            vortex_bail!("Arithmetic overflow in SUM aggregate");
                        }
                        _ => {}
                    }
                    out.push(acc.finish()?);
                }
            }
        }
        Ok(out)
    }
}

/// DAG-deduplicated expression reuse counts across a set of [`AggRequest`]s.
///
/// Counts each distinct subexpression at most once per parent occurrence so multi-use
/// columns and intermediate expressions (e.g. TPC-H Q1 `ext * (1 - disc)` reused in
/// `ext * (1 - disc) * (1 + tax)`) are materialized to `Columnar` once while single-use
/// expressions and compressed `Dict`/`Constant`/`Shared` arrays remain unexpanded.
#[derive(Clone, Debug, Default)]
pub(crate) struct ExprUseCounts {
    counts: FxHashMap<BoundExpression, usize>,
    has_shared: bool,
}

impl ExprUseCounts {
    #[expect(clippy::mutable_key_type)]
    pub(crate) fn from_requests<'a>(
        requests: &'a [AggRequest],
        unwrap_widened: impl Fn(&'a AggRequest) -> Option<&'a BoundExpression>,
    ) -> Self {
        if let [req] = requests
            && req
                .input()
                .is_none_or(|e| e.children().is_empty() || e.pure_field_path().is_some())
        {
            return Self::default();
        }
        let mut counts = FxHashMap::default();
        for req in requests {
            let expr = unwrap_widened(req).or_else(|| req.input());
            if let Some(expr) = expr {
                Self::count_expr(expr, &mut counts);
            }
        }
        let has_shared = counts.values().any(|&c| c > 1);
        if !has_shared {
            return Self::default();
        }
        Self { counts, has_shared }
    }

    #[expect(clippy::mutable_key_type)]
    fn count_expr(expr: &BoundExpression, counts: &mut FxHashMap<BoundExpression, usize>) {
        if expr.is_root() || expr.is::<Literal>() {
            return;
        }
        let entry = counts.entry(expr.clone()).or_insert(0);
        *entry += 1;
        // Only descend on first visit: later occurrences reuse this cached node.
        // Never hoist fallible subexpressions (e.g. `a / b`, checked `CAST`) out of
        // conditional/short-circuiting branches like `CaseWhen` or `Boolean`.
        if *entry == 1 {
            let conditional = expr.as_opt::<Boolean>().is_some()
                || expr.as_scalar().is_some_and(|sf| {
                    !sf.signature().is_strict() || sf.id().as_ref().contains("case_when")
                });
            for child in expr.children() {
                if !conditional || crate::expr::is_infallible_expr(child) {
                    Self::count_expr(child, counts);
                }
            }
        }
    }

    #[inline]
    pub(crate) fn is_shared(&self, expr: &BoundExpression) -> bool {
        self.has_shared && self.counts.get(expr).copied().unwrap_or(0) > 1
    }

    fn has_shared_descendant(&self, expr: &BoundExpression) -> bool {
        if !self.has_shared {
            return false;
        }
        expr.children()
            .iter()
            .any(|child| self.is_shared(child) || self.has_shared_descendant(child))
    }
}

/// Per-batch CSE evaluator shared across ungrouped (`scan/agg.rs`) and grouped
/// (`kernel/group_by/groups.rs`) aggregate execution.
pub(crate) struct AggregateExprCse<'a> {
    uses: &'a ExprUseCounts,
    cache: FxHashMap<BoundExpression, ArrayRef>,
    masks: FxHashMap<BoundExpression, Mask>,
}

impl<'a> AggregateExprCse<'a> {
    #[inline]
    pub(crate) fn new(uses: &'a ExprUseCounts) -> Self {
        Self {
            uses,
            cache: FxHashMap::default(),
            masks: FxHashMap::default(),
        }
    }

    pub(crate) fn eval(
        &mut self,
        batch: &ArrayRef,
        expr: &BoundExpression,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        self.eval_with(batch, expr, &mut |_, _, _| Ok(None), ctx)
    }

    pub(crate) fn eval_with<F>(
        &mut self,
        batch: &ArrayRef,
        expr: &BoundExpression,
        dict_pushdown: &mut F,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef>
    where
        F: FnMut(&ArrayRef, &BoundExpression, &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>>,
    {
        if expr.is_root() {
            return Ok(batch.clone());
        }
        if let Some(lit) = expr.as_opt::<Literal>() {
            return Ok(ConstantArray::new(lit.clone(), batch.len()).into_array());
        }
        if let Some(cached) = self.cache.get(expr) {
            return Ok(cached.clone());
        }

        let evaluated = if let Some(field) = field_values(batch, expr)? {
            field
        } else if crate::recipes::is_guarded(expr)? {
            crate::recipes::apply(batch, expr, ctx)?
        } else if let Some(pushed) = dict_pushdown(batch, expr, ctx)? {
            pushed
        } else if !expr.children().is_empty()
            && let Some(sf) = expr.as_scalar()
            && self.uses.has_shared_descendant(expr)
        {
            let mut children = Vec::with_capacity(expr.children().len());
            for child in expr.children() {
                let mut arr = self.eval_with(batch, child, dict_pushdown, ctx)?;
                if arr.dtype() != child.dtype() && arr.dtype().eq_ignore_nullability(child.dtype())
                {
                    arr = ArrayBuiltins::cast(&arr, child.dtype().clone())?;
                }
                children.push(arr);
            }
            ScalarFnArray::try_new(sf.clone(), children)?.into_array()
        } else {
            crate::fields::apply_bound_rebound(batch.clone(), expr)?
        };

        if self.uses.is_shared(expr) {
            // Preserve dictionaries, runs and constants so downstream compressed kernels
            // keep their fast paths; materialize multi-use `ScalarFnArray` / encoded columns
            // once to `Columnar` so consumers share the decoded/computed buffer.
            let materialized = if evaluated.is::<Dict>()
                || evaluated.is::<RunEnd>()
                || evaluated.is::<Constant>()
                || evaluated.is_canonical()
            {
                evaluated
            } else {
                match evaluated.execute::<Columnar>(ctx)? {
                    Columnar::Canonical(c) => c.into_array(),
                    Columnar::Constant(c) => c.into_array(),
                }
            };
            self.cache.insert(expr.clone(), materialized.clone());
            return Ok(materialized);
        }

        Ok(evaluated)
    }
}

/// The stored array of a plain field, with its encoding, where no enclosing row can be null.
pub(crate) fn field_values(
    batch: &ArrayRef,
    expr: &BoundExpression,
) -> VortexResult<Option<ArrayRef>> {
    let Some(path) = expr.pure_field_path() else {
        return Ok(None);
    };
    let mut array = batch.clone();
    for part in path.parts() {
        let Field::Name(name) = part else {
            return Ok(None);
        };
        let child = match array.as_opt::<Struct>() {
            Some(fields)
                if matches!(
                    fields.validity()?,
                    Validity::NonNullable | Validity::AllValid
                ) =>
            {
                fields.unmasked_field_by_name_opt(name).cloned()
            }
            _ => None,
        };
        let Some(child) = child else {
            return Ok(None);
        };
        array = child;
    }
    Ok(Some(array))
}

fn align_scalar_nullability(scalar: &Scalar, expected_dt: &DType) -> VortexResult<Scalar> {
    if expected_dt.is_nullable() {
        Ok(scalar.clone().into_nullable())
    } else {
        scalar.cast(expected_dt)
    }
}

#[cfg(test)]
mod cse_tests {
    use super::*;
    use crate::plan::{NumericOperator, col, lit, numeric};
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::mean::Mean;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::dtype::FieldNames;
    use vortex_session::VortexSession;

    use crate::plan::{IntegerSum, SumWidth};
    use vortex_array::aggregate_fn::fns::count::Count;

    #[test]
    fn shared_average_states_keep_sliced_runs() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let runs = RunEnd::try_new_offset_length(
            PrimitiveArray::from_iter([4_u32, 7, 10]).into_array(),
            PrimitiveArray::from_option_iter([Some(i64::MAX), None, Some(-1)]).into_array(),
            2,
            6,
            &mut ctx,
        )?
        .into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["x"]),
            vec![runs],
            6,
            Validity::NonNullable,
        )?
        .into_array();
        let x = col("x").bind(batch.dtype())?;
        let requests = [
            AggRequest::expr(x.clone(), Count.bind(Default::default())),
            AggRequest::expr(x.clone(), IntegerSum.bind(SumWidth::Wide)),
        ];
        let mut states = AccumulatorSet::try_new(&requests)?;
        let mut cse = AggregateExprCse::new(&states.use_counts);
        assert!(cse.eval(&batch, &x, &mut ctx)?.is::<RunEnd>());
        assert!(cse.cache[&x].is::<RunEnd>());
        states.accumulate_batch(&requests, &batch, &mut ctx)?;
        let result = states.finish()?;
        assert_eq!(u64::try_from(&result[0])?, 3);
        assert_eq!(
            IntegerSum::wide_value(&result[1])?,
            Some(2 * i128::from(i64::MAX) - 1)
        );
        Ok(())
    }

    #[test]
    fn tpch_q1_cse_counts_shared_subexpressions_and_materializes_once() -> VortexResult<()> {
        let ext = PrimitiveArray::from_iter([100.0_f64, 200.0, 300.0, 400.0]).into_array();
        let disc = PrimitiveArray::from_iter([0.1_f64, 0.05, 0.0, 0.2]).into_array();
        let tax = PrimitiveArray::from_iter([0.08_f64, 0.04, 0.02, 0.06]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["ext", "disc", "tax"]),
            vec![ext, disc, tax],
            4,
            Validity::NonNullable,
        )?
        .into_array();

        let ext_e = col("ext").bind(batch.dtype())?;
        let disc_e = col("disc").bind(batch.dtype())?;
        let one_minus_disc = numeric(NumericOperator::Sub, lit(1.0_f64), col("disc"));
        let disc_price_expr = numeric(NumericOperator::Mul, col("ext"), one_minus_disc.clone());
        let one_plus_tax = numeric(NumericOperator::Add, lit(1.0_f64), col("tax"));
        let charge_expr = numeric(
            NumericOperator::Mul,
            disc_price_expr.clone(),
            one_plus_tax.clone(),
        );

        let one_minus_disc_b = one_minus_disc.bind(batch.dtype())?;
        let disc_price = disc_price_expr.bind(batch.dtype())?;
        let one_plus_tax_b = one_plus_tax.bind(batch.dtype())?;
        let charge = charge_expr.bind(batch.dtype())?;

        let opts = NumericalAggregateOpts::default();
        let reqs = [
            AggRequest::expr(ext_e.clone(), SumV2.bind(opts)),
            AggRequest::expr(disc_price.clone(), SumV2.bind(opts)),
            AggRequest::expr(charge.clone(), SumV2.bind(opts)),
            AggRequest::expr(
                ext_e.clone(),
                Mean::combined().bind(PairOptions(opts, opts)),
            ),
            AggRequest::expr(
                disc_e.clone(),
                Mean::combined().bind(PairOptions(opts, opts)),
            ),
        ];

        let uses = ExprUseCounts::from_requests(&reqs, |_| None);
        assert!(uses.is_shared(&ext_e));
        assert!(uses.is_shared(&disc_e));
        assert!(uses.is_shared(&disc_price));
        // Single-parent subexpressions must NOT be cached separately.
        assert!(!uses.is_shared(&one_minus_disc_b));
        assert!(!uses.is_shared(&one_plus_tax_b));
        assert!(!uses.is_shared(&charge));

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let mut cse = AggregateExprCse::new(&uses);
        let first_dp = cse.eval(&batch, &disc_price, &mut ctx)?;
        let second_dp = cse.eval(&batch, &disc_price, &mut ctx)?;
        assert!(first_dp.is_canonical());
        assert_eq!(first_dp.addr(), second_dp.addr());

        // AccumulatorSet produces exact results matching independent evaluation.
        let mut acc = AccumulatorSet::try_new(&reqs)?;
        acc.accumulate_batch(&reqs, &batch, &mut ctx)?;
        let actual = acc.finish()?;
        for (i, req) in reqs.iter().enumerate() {
            let mut single = AccumulatorSet::try_new(std::slice::from_ref(req))?;
            single.accumulate_batch(std::slice::from_ref(req), &batch, &mut ctx)?;
            assert_eq!(actual[i], single.finish()?[0], "slot {i}");
        }
        Ok(())
    }
}
