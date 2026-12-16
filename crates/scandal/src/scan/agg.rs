//! Open Vortex v3 pushdown aggregate execution (`AggregateFnRef` + `AccumulatorRef`)
//! with 0-I/O `ZoneSource::eval_aggregate` / `LazyNode::exact_summary` partial merging,
//! automatic per-zone leaf-decode fallback, expression evaluation, and cross-worker merge.

mod checked;
mod cursor;
mod partials;
mod position;
pub(in crate::scan) use cursor::PartialCursor;
pub(in crate::scan) use partials::PartialWindow;
pub(in crate::scan) use position::SelectorScratch;
use position::WinningSourcePosition;

use std::fmt;

use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::compute::subset_positional_mask;
use super::planner::metadata_aggregates::AggregateInputs;
use crate::plan::{AccumulatorRef, AggRequest, AggregateFnRef};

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
    /// 0-I/O row counter for `COUNT(*)` (`req.input.is_none()`).
    CountStar(u64),
    /// Open Vortex `AccumulatorRef` (built-in or custom `AggregateFnVTable`).
    Accumulator {
        input: BoundExpression,
        func: AggregateFnRef,
        partial_dtype: Option<DType>,
        overflow_check: SumOverflowCheck,
        acc: AccumulatorRef,
        winner: WinningSourcePosition,
    },
    /// Deferred initialization error surfaced cleanly on first step/finish (keeps `Scan::worker` infallible).
    Invalid(String),
}

impl AccumulatorSlot {
    fn new(req: &AggRequest) -> Self {
        let Some(input) = &req.input else {
            return AccumulatorSlot::CountStar(0);
        };
        let partial_dtype = req.partial_dtype();
        let overflow_check = if req.func.is::<SumV2>() {
            SumOverflowCheck::SqlSumV2
        } else if req.func.is::<Sum>() {
            SumOverflowCheck::LegacySum
        } else {
            SumOverflowCheck::None
        };
        match Self::accumulator(&req.func, input.dtype()) {
            Ok(acc) => AccumulatorSlot::Accumulator {
                input: input.clone(),
                func: req.func.clone(),
                partial_dtype,
                overflow_check,
                acc,
                winner: WinningSourcePosition::default(),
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

    fn accumulate_array(&mut self, batch: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let n = batch.len() as u64;
        match self {
            AccumulatorSlot::CountStar(total) => {
                *total = total.saturating_add(n);
            }
            AccumulatorSlot::Accumulator {
                input: expr,
                acc,
                winner,
                func,
                ..
            } => {
                let evaluated = if expr.is_root() {
                    batch.clone()
                } else {
                    crate::compile::apply_bound_rebound(batch.clone(), expr)?
                };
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

    /// Adds an exact row count directly into all `CountStar` slots (`0` leaf reads/decodes).
    pub fn add_row_count(&mut self, rows: u64) -> VortexResult<()> {
        for slot in &mut self.slots {
            match slot {
                AccumulatorSlot::CountStar(total) => *total = total.saturating_add(rows),
                AccumulatorSlot::Accumulator { .. } => {}
                AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
            }
        }
        Ok(())
    }

    /// Merges a 0-I/O partial `Scalar` (from `ZoneSource::eval_aggregate` or `LazyNode::exact_summary`)
    /// into slot `idx` via `AccumulatorRef::combine_partials`.
    pub fn merge_partial(&mut self, idx: usize, partial: &Scalar) -> VortexResult<()> {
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
                *total = total.saturating_add(n);
                Ok(())
            }
            AccumulatorSlot::Accumulator {
                partial_dtype,
                acc,
                winner,
                func,
                ..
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
                if winner.can_be_replaced(func) && !partial.is_null() {
                    *winner = WinningSourcePosition::default();
                }
                Ok(())
            }
            AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
        }
    }

    /// Evaluate the inputs bound at construction against this batch.
    pub fn accumulate_batch(
        &mut self,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        for slot in &mut self.slots {
            slot.accumulate_array(batch, ctx)?;
        }
        Ok(())
    }

    pub(super) fn merge_partials(&mut self, inputs: &AggregateInputs) -> VortexResult<()> {
        for (slot, states) in inputs.partials.iter().enumerate() {
            for partial in states {
                self.merge_partial(slot, partial)?;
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
                Self::visit_projected(inputs, batches, |slot, batch| {
                    self.slots[slot].accumulate_array(batch, ctx)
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
        mut visit: impl FnMut(usize, &ArrayRef) -> VortexResult<()>,
    ) -> VortexResult<()> {
        if inputs.projections.len() != batches.len() {
            vortex_bail!("aggregate projection count does not match the batch count");
        }
        for (group, batch) in inputs.projections.iter().zip(batches) {
            for &slot in &group.slots {
                let rows = &inputs.remaining[slot];
                if rows.is_empty() {
                    continue;
                }
                if rows.len() == group.rows.len() {
                    visit(slot, batch)?;
                } else {
                    let selected = batch.filter(subset_positional_mask(&group.rows, rows))?;
                    visit(slot, &selected)?;
                }
            }
        }
        Ok(())
    }

    /// Drains and merges `other` into `self` across workers via `AccumulatorRef::merge_from`.
    /// FIRST/LAST order worker contributions within one scan by physical position.
    /// Append completed scans and unpositioned contributions in caller order.
    pub fn merge_from(&mut self, other: &mut Self) -> VortexResult<()> {
        // A whole-set transfer must account for every measure before we
        // drain the first one. Explicit slot mappings use merge_slot_from.
        if self.slots.len() != other.slots.len() {
            vortex_bail!("cannot merge aggregate sets with different slot counts");
        }
        if let Some(i) = self
            .slots
            .iter()
            .zip(&other.slots)
            .position(|(dst, src)| !dst.same_measure(src))
        {
            vortex_bail!("incompatible aggregate requests at slot {i}");
        }
        for (dst, src) in self.slots.iter_mut().zip(&mut other.slots) {
            dst.merge_slot(src, None)?;
        }
        Ok(())
    }

    /// Drains and merges slot `src_idx` of `other` into slot `dst_idx` of `self`.
    pub fn merge_slot_from(
        &mut self,
        dst_idx: usize,
        other: &mut Self,
        src_idx: usize,
    ) -> VortexResult<()> {
        let Some(dst) = self.slots.get_mut(dst_idx) else {
            vortex_bail!("Destination aggregate slot {dst_idx} out of bounds");
        };
        let Some(src) = other.slots.get_mut(src_idx) else {
            vortex_bail!("Source aggregate slot {src_idx} out of bounds");
        };
        dst.merge_slot(src, None)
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
                    *winner = WinningSourcePosition::default();
                }
                AccumulatorSlot::Invalid(msg) => vortex_bail!("{msg}"),
            }
        }
        Ok(out)
    }
}

fn align_scalar_nullability(scalar: &Scalar, expected_dt: &DType) -> VortexResult<Scalar> {
    if expected_dt.is_nullable() {
        Ok(scalar.clone().into_nullable())
    } else {
        scalar.cast(expected_dt)
    }
}
