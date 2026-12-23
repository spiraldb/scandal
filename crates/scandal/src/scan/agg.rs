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

use std::fmt;

use smallvec::SmallVec;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::Struct;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::compute::subset_positional_mask;
use super::planner::metadata_aggregates::AggregateInputs;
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
        cse: &mut SmallVec<[(BoundExpression, ArrayRef); 4]>,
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
                    let inner = eval_expr_cached(batch, inner_expr, cse)?;
                    widen::accumulate_widened(func, acc, &inner, expr.dtype(), ctx)?;
                    return Ok(());
                }
                let evaluated = eval_expr_cached(batch, expr, cse)?;
                let input_dtype = expr.dtype();
                let typed_batch = if evaluated.dtype() != input_dtype
                    && evaluated.dtype().eq_ignore_nullability(input_dtype)
                {
                    vortex_array::builtins::ArrayBuiltins::cast(&evaluated, input_dtype.clone())?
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
        Self { slots }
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
    pub(in crate::scan) fn slot_count(&self) -> usize {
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
    pub(super) fn merge_planned_partial(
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
    /// shared input expressions across slots (e.g. `COUNT(expr)` + `SUM(expr)`).
    pub fn accumulate_batch(
        &mut self,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let mut cse = SmallVec::new();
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
                Self::visit_projected(inputs, batches, |slot, batch, cse| {
                    self.slots[slot].accumulate_array(batch, cse, ctx)
                })
            }
        }
    }

    /// Each residual slot belongs to just one projection. Restrict its rows
    /// before evaluating expressions, since even a discarded row could raise
    /// an overflow or conversion error.
    fn visit_projected(
        inputs: &AggregateInputs,
        batches: &[ArrayRef],
        mut visit: impl FnMut(
            usize,
            &ArrayRef,
            &mut SmallVec<[(BoundExpression, ArrayRef); 4]>,
        ) -> VortexResult<()>,
    ) -> VortexResult<()> {
        if inputs.projections.len() != batches.len() {
            vortex_bail!("aggregate projection count does not match the batch count");
        }
        for (group, batch) in inputs.projections.iter().zip(batches) {
            let mut full_cse = SmallVec::new();
            for &slot in &group.slots {
                let rows = &inputs.remaining[slot];
                if rows.is_empty() {
                    continue;
                }
                if rows.len() == group.rows.len() {
                    visit(slot, batch, &mut full_cse)?;
                } else {
                    let selected = batch.filter(subset_positional_mask(&group.rows, rows))?;
                    let mut filtered_cse = SmallVec::new();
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

fn eval_expr_cached(
    batch: &ArrayRef,
    expr: &BoundExpression,
    cse: &mut SmallVec<[(BoundExpression, ArrayRef); 4]>,
) -> VortexResult<ArrayRef> {
    if expr.is_root() {
        return Ok(batch.clone());
    }
    if let Some((_, arr)) = cse.iter().find(|(cached, _)| cached == expr) {
        return Ok(arr.clone());
    }
    let evaluated = if let Some(fp) = expr.pure_field_path() {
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
            cur
        } else {
            crate::compile::apply_bound_rebound(batch.clone(), expr)?
        }
    } else {
        crate::compile::apply_bound_rebound(batch.clone(), expr)?
    };
    cse.push((expr.clone(), evaluated.clone()));
    Ok(evaluated)
}

fn align_scalar_nullability(scalar: &Scalar, expected_dt: &DType) -> VortexResult<Scalar> {
    if expected_dt.is_nullable() {
        Ok(scalar.clone().into_nullable())
    } else {
        scalar.cast(expected_dt)
    }
}
