//! Open Vortex v3 pushdown aggregate execution (`AggregateFnRef` + `AccumulatorRef`)
//! with 0-I/O `EvidenceSource::eval_aggregate` / `LazyNode::exact_summary` partial folding,
//! automatic per-zone leaf-decode fallback, expression evaluation, and cross-worker merge.

mod checked;
mod cursor;
mod partials;
mod position;
pub(in crate::scan) use cursor::PartialCursor;
pub(in crate::scan) use partials::PartialWindow;
pub(in crate::scan) use position::SelectorScratch;
use position::Winner;

use std::fmt;

use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::compute::subset_positional_mask;
use super::planner::fold::AggregateInputs;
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
pub enum SumOverflowCheck {
    None,
    LegacySum,
    SqlSumV2,
}

/// Per-aggregate accumulator slot for a scan worker.
pub enum ScanAggSlot {
    /// 0-I/O row counter for `COUNT(*)` (`req.input.is_none()`).
    CountStar(u64),
    /// Open Vortex `AccumulatorRef` (built-in or custom `AggregateFnVTable`).
    Accumulator {
        func: AggregateFnRef,
        input_dtype: DType,
        partial_dtype: Option<DType>,
        overflow_check: SumOverflowCheck,
        acc: AccumulatorRef,
        winner: Winner,
    },
    /// Deferred initialization error surfaced cleanly on first step/finish (keeps `Scan::worker` infallible).
    Invalid(String),
}

impl ScanAggSlot {
    fn new(req: &AggRequest) -> Self {
        if req.is_row_count() {
            return ScanAggSlot::CountStar(0);
        }
        let input_dtype = req.input_dtype();
        let partial_dtype = req.partial_dtype();
        let overflow_check = if req.func.is::<SumV2>() {
            SumOverflowCheck::SqlSumV2
        } else if req.func.is::<Sum>() {
            SumOverflowCheck::LegacySum
        } else {
            SumOverflowCheck::None
        };
        match Self::accumulator(&req.func, &input_dtype) {
            Ok(acc) => ScanAggSlot::Accumulator {
                func: req.func.clone(),
                input_dtype,
                partial_dtype,
                overflow_check,
                acc,
                winner: Winner::default(),
            },
            Err(e) => ScanAggSlot::Invalid(e.to_string()),
        }
    }
}

impl fmt::Debug for ScanAggSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CountStar(n) => f.debug_tuple("CountStar").field(n).finish(),
            Self::Accumulator {
                func, input_dtype, ..
            } => f
                .debug_struct("Accumulator")
                .field("func", func)
                .field("input_dtype", input_dtype)
                .finish(),
            Self::Invalid(msg) => f.debug_tuple("Invalid").field(msg).finish(),
        }
    }
}

/// Worker-local aggregate state across all [`AggRequest`]s in `Emit::Aggregate`.
#[derive(Debug, Default)]
pub struct ScanAggState {
    pub slots: Vec<ScanAggSlot>,
}

impl ScanAggState {
    /// Initializes empty accumulators for `requests` (deferring any unsupported-dtype errors into `ScanAggSlot::Invalid`).
    #[must_use]
    pub fn new(requests: &[AggRequest]) -> Self {
        let slots = requests.iter().map(ScanAggSlot::new).collect();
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
            if let ScanAggSlot::Invalid(msg) = slot {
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

    /// Folds an exact row count directly into all `CountStar` slots (`0` leaf reads/decodes).
    pub fn fold_row_count(&mut self, rows: u64) -> VortexResult<()> {
        for slot in &mut self.slots {
            match slot {
                ScanAggSlot::CountStar(total) => *total = total.saturating_add(rows),
                ScanAggSlot::Accumulator { .. } => {}
                ScanAggSlot::Invalid(msg) => vortex_bail!("{msg}"),
            }
        }
        Ok(())
    }

    /// Folds a 0-I/O partial `Scalar` (from `EvidenceSource::eval_aggregate` or `LazyNode::exact_summary`)
    /// into slot `idx` via `AccumulatorRef::combine_partials`.
    pub fn fold_partial(&mut self, idx: usize, partial: &Scalar) -> VortexResult<()> {
        let Some(slot) = self.slots.get_mut(idx) else {
            vortex_bail!("Aggregate slot index {idx} out of bounds");
        };
        match slot {
            ScanAggSlot::CountStar(total) => {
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
            ScanAggSlot::Accumulator {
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
                    *winner = Winner::default();
                }
                Ok(())
            }
            ScanAggSlot::Invalid(msg) => vortex_bail!("{msg}"),
        }
    }

    /// Evaluates each `req.input` (`BoundExpression`) over `batch` and accumulates into the corresponding slot.
    pub fn fold_batch(
        &mut self,
        batch: &ArrayRef,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if self.slots.len() != requests.len() {
            vortex_bail!("aggregate slot count does not match the request count");
        }
        for (idx, request) in requests.iter().enumerate() {
            self.fold_array(idx, request, batch, ctx)?;
        }
        Ok(())
    }

    pub(super) fn fold_partials(&mut self, inputs: &AggregateInputs) -> VortexResult<()> {
        for (slot, states) in inputs.partials.iter().enumerate() {
            for partial in states {
                self.fold_partial(slot, partial)?;
            }
        }
        Ok(())
    }

    pub(super) fn fold_inputs(
        &mut self,
        output: &AggregateBatch,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        match output {
            AggregateBatch::Dense(array) => self.fold_batch(array, requests, ctx),
            AggregateBatch::Projected {
                inputs, batches, ..
            } => {
                self.fold_partials(inputs)?;
                Self::visit_projected(inputs, batches, |slot, batch| {
                    self.fold_array(slot, &requests[slot], batch, ctx)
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

    fn fold_array(
        &mut self,
        idx: usize,
        req: &AggRequest,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let n = batch.len() as u64;
        let slot = &mut self.slots[idx];
        match slot {
            ScanAggSlot::CountStar(total) => {
                *total = total.saturating_add(n);
            }
            ScanAggSlot::Accumulator {
                input_dtype,
                acc,
                winner,
                func,
                ..
            } => {
                let Some(expr) = &req.input else {
                    return Ok(());
                };
                let evaluated = if expr.is_root() {
                    batch.clone()
                } else {
                    crate::compile::apply_bound_rebound(batch.clone(), expr)?
                };
                let typed_batch = if evaluated.dtype() != input_dtype
                    && evaluated.dtype().eq_ignore_nullability(input_dtype)
                {
                    vortex_array::builtins::ArrayBuiltins::cast(&evaluated, input_dtype.clone())?
                } else {
                    evaluated
                };
                let replaces = winner.can_be_replaced(func) && !typed_batch.all_invalid(ctx)?;
                ScanAggSlot::accumulate(func, acc, typed_batch, ctx)?;
                if replaces {
                    *winner = Winner::default();
                }
            }
            ScanAggSlot::Invalid(msg) => vortex_bail!("{msg}"),
        }
        Ok(())
    }

    /// Drains and merges `other` into `self` across workers via `AccumulatorRef::merge_from`.
    /// FIRST/LAST order worker contributions within one scan by physical position.
    /// Append completed scans and unpositioned contributions in caller order.
    pub fn merge_from(&mut self, other: &mut Self) -> VortexResult<()> {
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
                ScanAggSlot::CountStar(n) => out.push(Some(Scalar::from(*n))),
                ScanAggSlot::Accumulator { acc, .. } => out.push(Some(acc.partial_scalar()?)),
                ScanAggSlot::Invalid(msg) => vortex_bail!("{msg}"),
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
                ScanAggSlot::CountStar(n) => {
                    let count = *n;
                    *n = 0;
                    out.push(Scalar::from(count));
                }
                ScanAggSlot::Accumulator {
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
                    *winner = Winner::default();
                }
                ScanAggSlot::Invalid(msg) => vortex_bail!("{msg}"),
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
