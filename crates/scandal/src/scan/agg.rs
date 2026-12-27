//! Open Vortex v3 pushdown aggregate execution (`AggregateFnRef` + `AccumulatorRef`)
//! with 0-I/O `ZoneSource::eval_aggregate` / `LazyNode::exact_summary` partial merging,
//! automatic per-zone leaf-decode fallback, expression evaluation, and cross-worker merge.

mod checked;
mod cursor;
mod merge;
mod partials;
mod position;
mod widen;
pub(in crate::scan) use cursor::PartialCursor;
use merge::MergeDomain;
pub(in crate::scan) use partials::PartialWindow;
pub(in crate::scan) use position::SelectorScratch;
use position::WinningSourcePosition;
pub(crate) use widen::unwrap_int_to_f64_cast;

use std::fmt;

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Constant, ConstantArray, Dict, ScalarFnArray, Struct, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::compute::subset_positional_mask;
use super::planner::metadata_aggregates::AggregateInputs;
use crate::morsel::Shared;
use crate::plan::{AccumulatorRef, AggRequest, AggregateFnRef, BoundFieldExt, Field};

/// Projection batches are aligned with the input plan, not with the
/// output schema. The ordinary case retains one encoded array.
pub(crate) enum AggregateBatch {
    Dense(ArrayRef),
    Projected {
        inputs: Box<AggregateInputs>,
        batches: Vec<ArrayRef>,
        row_count: u64,
    },
}

impl AggregateBatch {
    pub(super) fn row_count(&self) -> u64 {
        match self {
            Self::Dense(batch) => batch.len() as u64,
            Self::Projected { row_count, .. } => *row_count,
        }
    }
}

/// Overflow checking policy applied before `AccumulatorRef::finish`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SumOverflowCheck {
    None,
    LegacySum,
    SqlSumV2,
}

/// Per-aggregate accumulator slot for a scan worker.
enum AccumulatorSlot {
    /// 0-I/O row counter for `COUNT(*)`.
    CountStar(u64),
    /// Open Vortex `AccumulatorRef` (built-in or custom `AggregateFnVTable`).
    Accumulator {
        input: BoundExpression,
        func: AggregateFnRef,
        partial_dtype: Option<DType>,
        overflow_check: SumOverflowCheck,
        acc: AccumulatorRef,
        winner: WinningSourcePosition,
        domain: MergeDomain,
    },
    /// Deferred initialization error surfaced cleanly on first step/finish (keeps `Scan::worker` infallible).
    Invalid(String),
}

impl AccumulatorSlot {
    fn new(req: &AggRequest) -> Self {
        let Some(input) = req.input() else {
            return AccumulatorSlot::CountStar(0);
        };
        let partial_dtype = req.partial_dtype();
        let overflow_check = if req.func().is::<SumV2>() {
            SumOverflowCheck::SqlSumV2
        } else if req.func().is::<Sum>() {
            SumOverflowCheck::LegacySum
        } else {
            SumOverflowCheck::None
        };
        match Self::accumulator(req.func(), input.dtype()) {
            Ok(acc) => AccumulatorSlot::Accumulator {
                input: input.clone(),
                func: req.func().clone(),
                partial_dtype,
                overflow_check,
                acc,
                winner: WinningSourcePosition::default(),
                domain: if req.permits_concatenated_partials() {
                    MergeDomain::Unrestricted
                } else {
                    MergeDomain::Fresh
                },
            },
            Err(e) => AccumulatorSlot::Invalid(e.to_string()),
        }
    }
    fn same_measure(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::CountStar(_), Self::CountStar(_)) => true,
            (
                Self::Accumulator { input, func, .. },
                Self::Accumulator {
                    input: other_input,
                    func: other_func,
                    ..
                },
            ) => input == other_input && func == other_func,
            _ => false,
        }
    }

    fn accumulate_array(
        &mut self,
        batch: &ArrayRef,
        cse: &mut AggregateExprCse<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let n = batch.len() as u64;
        match self {
            AccumulatorSlot::CountStar(total) => {
                *total = AccumulatorSet::checked_count(*total, n)?;
            }
            AccumulatorSlot::Accumulator {
                input: expr,
                domain,
                acc,
                winner,
                func,
                ..
            } => {
                if n > 0 {
                    domain.record_input();
                }
                if widen::supports_widened_cast(func)
                    && let Some(inner_expr) = widen::unwrap_int_to_f64_cast(expr)
                {
                    let inner = cse.eval(batch, inner_expr, ctx)?;
                    widen::accumulate_widened(func, acc, &inner, expr.dtype(), ctx)?;
                    return Ok(());
                }
                let evaluated = cse.eval(batch, expr, ctx)?;
                let input_dtype = expr.dtype();
                let typed_batch = if evaluated.dtype() != input_dtype
                    && evaluated.dtype().eq_ignore_nullability(input_dtype)
                {
                    ArrayBuiltins::cast(&evaluated, input_dtype.clone())?
                } else {
                    evaluated
                };
                let replaces = winner.can_be_replaced(func) && !typed_batch.all_invalid(ctx)?;
                AccumulatorSlot::accumulate(func, acc, typed_batch, ctx)?;
                if replaces {
                    *winner = WinningSourcePosition::default();
                }
            }
            AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
        }
        Ok(())
    }
}

impl fmt::Debug for AccumulatorSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CountStar(n) => f.debug_tuple("CountStar").field(n).finish(),
            Self::Accumulator { func, input, .. } => f
                .debug_struct("Accumulator")
                .field("func", func)
                .field("input", input)
                .finish(),
            Self::Invalid(msg) => f.debug_tuple("Invalid").field(msg).finish(),
        }
    }
}

/// Worker-local aggregate state across all [`AggRequest`]s in `Emit::Aggregate`.
#[derive(Debug, Default)]
pub struct AccumulatorSet {
    slots: Vec<AccumulatorSlot>,
    use_counts: ExprUseCounts,
}

impl AccumulatorSet {
    fn checked_count(a: u64, b: u64) -> VortexResult<u64> {
        a.checked_add(b)
            .ok_or_else(|| vortex_err!("COUNT(*) overflow"))
    }
    /// Initializes empty accumulators for `requests` (deferring any unsupported-dtype errors into `AccumulatorSlot::Invalid`).
    #[must_use]
    pub fn new(requests: &[AggRequest]) -> Self {
        let slots = requests.iter().map(AccumulatorSlot::new).collect();
        let use_counts = ExprUseCounts::from_requests(requests, |req| {
            if widen::supports_widened_cast(req.func()) {
                req.input().and_then(widen::unwrap_int_to_f64_cast)
            } else {
                None
            }
        });
        Self { slots, use_counts }
    }

    /// Fallible constructor returning `Err` immediately if any `AggRequest` cannot build an accumulator.
    pub fn try_new(requests: &[AggRequest]) -> VortexResult<Self> {
        let state = Self::new(requests);
        state.check_valid()?;
        Ok(state)
    }

    /// Checks whether any slot failed accumulator construction.
    pub fn check_valid(&self) -> VortexResult<()> {
        for slot in &self.slots {
            if let AccumulatorSlot::Invalid(msg) = slot {
                vortex_bail!("{msg}");
            }
        }
        Ok(())
    }

    /// Returns `true` if `self` has no aggregate slots.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Number of aggregate slots currently owned by this set.
    #[inline]
    pub(crate) fn slot_count(&self) -> usize {
        self.slots.len()
    }

    /// Adds an exact row count directly into all `CountStar` slots (`0` leaf reads/decodes).
    pub fn add_row_count(&mut self, rows: u64) -> VortexResult<()> {
        for slot in &mut self.slots {
            match slot {
                AccumulatorSlot::CountStar(total) => *total = Self::checked_count(*total, rows)?,
                AccumulatorSlot::Accumulator { .. } => {}
                AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
            }
        }
        Ok(())
    }

    /// Append an exact scalar state in caller order. A bare scalar carries
    /// no proof of the input domain for checked sums or ordered arithmetic.
    /// For those measures, use the scan's collected worker states with
    /// [Self::merge_from]. Hosts consuming a stream of raw partials must
    /// enforce its merge law in their own final aggregation.
    pub fn merge_partial(&mut self, idx: usize, partial: &Scalar) -> VortexResult<()> {
        if let Some(AccumulatorSlot::Accumulator { domain, .. }) = self.slots.get(idx)
            && !matches!(domain, MergeDomain::Unrestricted)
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
                partial_dtype,
                domain,
                acc,
                winner,
                func,
                ..
            } => {
                domain.record_input();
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
                if winner.can_be_replaced(func) && !partial.is_null() {
                    *winner = WinningSourcePosition::default();
                }
                Ok(())
            }
            AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
        }
    }

    /// Evaluate the inputs bound at construction against this batch, deduplicating
    /// shared input expressions and subexpressions across slots (e.g. `COUNT(expr)` + `SUM(expr)`
    /// or TPC-H Q1 `ext * (1 - disc)` reused inside `ext * (1 - disc) * (1 + tax)`).
    pub fn accumulate_batch(
        &mut self,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let mut cse = AggregateExprCse::new(&self.use_counts);
        for slot in &mut self.slots {
            slot.accumulate_array(batch, &mut cse, ctx)?;
        }
        Ok(())
    }

    pub(super) fn merge_partials(&mut self, inputs: &AggregateInputs) -> VortexResult<()> {
        for (slot, states) in inputs.partials.iter().enumerate() {
            for partial in states {
                self.merge_planned_partial(slot, partial)?;
            }
        }
        Ok(())
    }

    pub(super) fn accumulate_inputs(
        &mut self,
        output: &AggregateBatch,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        match output {
            AggregateBatch::Dense(array) => self.accumulate_batch(array, ctx),
            AggregateBatch::Projected {
                inputs, batches, ..
            } => {
                self.merge_partials(inputs)?;
                let use_counts = &self.use_counts;
                let slots = &mut self.slots;
                Self::visit_projected(inputs, batches, use_counts, |slot, batch, cse| {
                    slots[slot].accumulate_array(batch, cse, ctx)
                })
            }
        }
    }

    /// Each residual slot belongs to just one projection. Restrict its rows
    /// before evaluating expressions, since even a discarded row could raise
    /// an overflow or conversion error.
    fn visit_projected<'a>(
        inputs: &AggregateInputs,
        batches: &[ArrayRef],
        use_counts: &'a ExprUseCounts,
        mut visit: impl FnMut(usize, &ArrayRef, &mut AggregateExprCse<'a>) -> VortexResult<()>,
    ) -> VortexResult<()> {
        if inputs.projections.len() != batches.len() {
            vortex_bail!("aggregate projection count does not match the batch count");
        }
        for (group, batch) in inputs.projections.iter().zip(batches) {
            let mut full_cse = AggregateExprCse::new(use_counts);
            for &slot in &group.slots {
                let rows = &inputs.remaining[slot];
                if rows.is_empty() {
                    continue;
                }
                if rows.len() == group.rows.len() {
                    visit(slot, batch, &mut full_cse)?;
                } else {
                    let selected = batch.filter(subset_positional_mask(&group.rows, rows))?;
                    let mut filtered_cse = AggregateExprCse::new(use_counts);
                    visit(slot, &selected, &mut filtered_cse)?;
                }
            }
        }
        Ok(())
    }

    /// Expected partial scalar [`DType`]s aligned 1-to-1 with `requests` (for decoding cached
    /// [`crate::cache::CacheNamespace::AggregatePartial`] entries), returning `None` if any
    /// aggregate function lacks a partial state `DType`.
    #[must_use]
    pub fn expected_partial_dtypes(requests: &[AggRequest]) -> Option<Vec<DType>> {
        requests.iter().map(AggRequest::partial_dtype).collect()
    }

    /// Accumulate one measure on its own selected rows after exact zone answers.
    pub fn accumulate_slot(
        &mut self,
        index: usize,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let slot = self
            .slots
            .get_mut(index)
            .ok_or_else(|| vortex_err!("unknown aggregate slot {index}"))?;
        slot.accumulate_array(batch, &mut AggregateExprCse::new(&self.use_counts), ctx)
    }

    /// Export and reset one partial row, including identities for empty inputs.
    pub fn flush_partials(&mut self, names: FieldNames) -> VortexResult<ArrayRef> {
        let mut columns = Vec::with_capacity(self.slots.len());
        for slot in &mut self.slots {
            let value = match slot {
                AccumulatorSlot::CountStar(n) => Scalar::from(std::mem::take(n)),
                AccumulatorSlot::Accumulator { acc, .. } => acc.flush()?,
                AccumulatorSlot::Invalid(msg) => return Err(vortex_err!("{msg}")),
            };
            columns.push(ConstantArray::new(value, 1).into_array());
        }
        let row = StructArray::try_new(names, columns, 1, Validity::NonNullable)?.into_array();
        Ok(row)
    }

    /// Exports the current partial scalar vector (`Vec<Option<Scalar>>`) across all slots without
    /// consuming or resetting `self`.
    pub fn export_partials(&self) -> VortexResult<Vec<Option<Scalar>>> {
        let mut out = Vec::with_capacity(self.slots.len());
        for slot in &self.slots {
            match slot {
                AccumulatorSlot::CountStar(n) => out.push(Some(Scalar::from(*n))),
                AccumulatorSlot::Accumulator { acc, .. } => out.push(Some(acc.partial_scalar()?)),
                AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
            }
        }
        Ok(out)
    }

    /// Finalizes all accumulators into output `Scalar`s, surfacing checked integer/decimal `SUM`
    /// overflow as `Err` rather than silent `NULL`.
    pub fn finish(&mut self) -> VortexResult<Vec<Scalar>> {
        let mut out = Vec::with_capacity(self.slots.len());
        for slot in &mut self.slots {
            match slot {
                AccumulatorSlot::CountStar(n) => {
                    let count = *n;
                    *n = 0;
                    out.push(Scalar::from(count));
                }
                AccumulatorSlot::Accumulator {
                    overflow_check,
                    domain,
                    winner,
                    acc,
                    ..
                } => {
                    match overflow_check {
                        SumOverflowCheck::SqlSumV2 => {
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
                        SumOverflowCheck::LegacySum => {
                            if acc.partial_scalar()?.is_null() {
                                vortex_bail!("Arithmetic overflow in SUM aggregate");
                            }
                        }
                        SumOverflowCheck::None => {}
                    }
                    out.push(acc.finish()?);
                    domain.reset();
                    *winner = WinningSourcePosition::default();
                }
                AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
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
                if !conditional || crate::compile::DictPushdownCompiler::is_infallible_expr(child) {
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
}

impl<'a> AggregateExprCse<'a> {
    #[inline]
    pub(crate) fn new(uses: &'a ExprUseCounts) -> Self {
        Self {
            uses,
            cache: FxHashMap::default(),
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

        let evaluated = if expr.pure_field_path().is_some() {
            extract_pure_field_path(batch, expr)?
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
            crate::compile::apply_bound_rebound(batch.clone(), expr)?
        };

        if self.uses.is_shared(expr) {
            // Preserve `Dict`, `Constant`, and `Shared` so downstream compressed kernels
            // keep their fast paths; materialize multi-use `ScalarFnArray` / encoded columns
            // once to `Columnar` so consumers share the decoded/computed buffer.
            let materialized = if evaluated.is::<Dict>()
                || evaluated.is::<Constant>()
                || evaluated.is::<Shared>()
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

fn extract_pure_field_path(batch: &ArrayRef, expr: &BoundExpression) -> VortexResult<ArrayRef> {
    if let Some(fp) = expr.pure_field_path() {
        let mut cur = batch.clone();
        let mut ok = true;
        for part in fp.parts() {
            let Field::Name(name) = part else {
                ok = false;
                break;
            };
            if let Some(st) = cur.as_opt::<Struct>()
                && matches!(st.validity()?, Validity::NonNullable | Validity::AllValid)
                && let Some(child) = st.unmasked_field_by_name_opt(name)
            {
                cur = child.clone();
            } else {
                ok = false;
                break;
            }
        }
        if ok {
            return Ok(cur);
        }
    }
    crate::compile::apply_bound_rebound(batch.clone(), expr)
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
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::dtype::FieldNames;
    use vortex_session::VortexSession;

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
        acc.accumulate_batch(&batch, &mut ctx)?;
        let actual = acc.finish()?;
        for (i, req) in reqs.iter().enumerate() {
            let mut single = AccumulatorSet::try_new(std::slice::from_ref(req))?;
            single.accumulate_batch(&batch, &mut ctx)?;
            assert_eq!(actual[i], single.finish()?[0], "slot {i}");
        }
        Ok(())
    }
}
