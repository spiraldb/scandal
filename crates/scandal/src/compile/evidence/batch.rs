//! Bind each static statistic once across a sequence of zone proofs.

#[cfg(test)]
mod tests;

use std::sync::LazyLock;
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::all_nan::AllNan;
use vortex_array::aggregate_fn::fns::all_non_nan::AllNonNan;
use vortex_array::aggregate_fn::fns::all_non_null::AllNonNull;
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, EmptyOptions};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{BooleanOperator, CompareMode, CompareOperator};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_expr::bound::{eq, lit};
use vortex_expr::lambda::row_count::{contains_row_count, substitute_row_count};
use vortex_mask::Mask;

use crate::plan::{IoContext, ZoneBounds, ZoneSource, ZoneStatRequest};

use super::{CompiledProof, CompiledStatSlot, EvidenceEvaluator};

// Structural equality lets independently compiled conjuncts share a column.
// Aggregate options and the requested dtype are part of the format contract.
type StatKey = (BoundExpression, AggregateFnRef, DType);

/// One source, one physical partition and one request snapshot. Drop the batch
/// when the snapshot changes. No proof mask or aggregate state is retained.
pub(crate) struct ProofBatch<'a> {
    source: &'a dyn ZoneSource,
    bounds: &'a ZoneBounds,
    columns: Option<FxHashMap<StatKey, ArrayRef>>,
    row_counts: Option<ArrayRef>,
}

impl<'a> ProofBatch<'a> {
    /// Disable sharing for a single proof, whose slots are already deduplicated.
    pub(crate) fn new(
        source: &'a dyn ZoneSource,
        bounds: &'a ZoneBounds,
        share_stats: bool,
    ) -> Self {
        Self {
            source,
            bounds,
            columns: share_stats.then(FxHashMap::default),
            row_counts: None,
        }
    }

    /// Pure synchronous evaluation for `io.compute` closures using only resident zone
    /// facts and the scan's own [`ExecutionCtx`]. Zero `IoScope`/`IoSession`/`IoContext`
    /// allocation, zero I/O, and never touches `WORKER_SESSION`. Returns `Ok(None)` if
    /// the source has no resident snapshot or needs async synthesis/stats acquisition.
    pub(crate) fn eval_resident_sync(
        &mut self,
        proof: &CompiledProof,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Mask>> {
        let nzones = self.bounds.len();
        if nzones == 0 {
            return Ok(Some(Mask::new_false(0)));
        }
        if let Some(mask) = self.source.try_cached_proof(&proof.raw_proof, self.bounds)
            && mask.len() == nzones
        {
            return Ok(Some(mask));
        }
        let Some(snapshot) = self.source.resident_snapshot() else {
            return Ok(None);
        };
        let mut fields = Vec::with_capacity(proof.stat_slots.len());
        for slot in proof.stat_slots.iter() {
            if let Some(columns) = &self.columns
                && slot.shareable
                && let Some(column) = columns.get(&slot.key())
            {
                fields.push(column.clone());
                continue;
            }
            let column = if let Some(table) = snapshot.resident_zone_table(&slot.input)?
                && table.zones() == nzones
                && snapshot.zone_bounds() == *self.bounds
                && let Some(col) = table.proof_column(&slot.agg, ctx)?
                && col.len() == nzones
            {
                Some(col)
            } else {
                let Some(facts) = snapshot.resident_zone_facts(Some(&slot.input))? else {
                    return Ok(None);
                };
                if !facts.matches_bounds(self.bounds) {
                    return Ok(None);
                }
                facts.bind(ZoneStatRequest {
                    input: &slot.input,
                    agg: &slot.agg,
                    stat_dtype: &slot.stat_dtype,
                })?
            };
            if column.is_none() {
                // Missing column stat may require async synthesis (e.g. null/NaN count).
                return Ok(None);
            }
            let column = slot.column(column, nzones);
            if let Some(columns) = &mut self.columns
                && slot.shareable
            {
                columns.insert(slot.key(), column.clone());
            }
            fields.push(column);
        }
        if !fields.is_empty()
            && fields
                .iter()
                .all(|field| field.as_constant().is_some_and(Scalar::is_null))
        {
            return Ok(Some(Mask::new_false(nzones)));
        }
        proof
            .apply(fields, self.bounds, &mut self.row_counts, ctx)
            .map(Some)
    }

    pub(crate) fn eval_now(
        &mut self,
        proof: &CompiledProof,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> Option<VortexResult<Mask>> {
        let mut task = Context::from_waker(Waker::noop());
        // A one-shot proof must never enqueue a job whose receiver is
        // about to be dropped. Cold answers remain in the evidence queue.
        let mut immediate = io.immediate_proof();
        let mut future = std::pin::pin!(self.eval(proof, &mut immediate, ctx));
        match future.as_mut().poll(&mut task) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        }
    }

    /// The resident phase has its own serial task. Await its CPU jobs, but
    /// decline a callback that actually suspended for external input. Only
    /// the ordinary acquisition queue can commit to waiting for that input.
    pub(crate) async fn eval_resident(
        &mut self,
        proof: &CompiledProof,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Mask>> {
        let queue = io.compute_queue();
        let mut proof = std::pin::pin!(self.eval(proof, io, ctx));
        std::future::poll_fn(|cx| match proof.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(result.map(Some)),
            Poll::Pending if queue.as_ref().is_some_and(|q| q.awaiting_reply()) => Poll::Pending,
            Poll::Pending => Poll::Ready(Ok(None)),
        })
        .await
    }

    pub(crate) async fn eval(
        &mut self,
        proof: &CompiledProof,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        if let Some(mask) = self.cached(&proof.raw_proof, io, ctx).await? {
            return Ok(mask);
        }
        self.eval_uncached(proof, io, ctx).await
    }

    /// A proof must describe the entire requested partition. A prefix from a
    /// different window could otherwise discard the wrong rows.
    pub(super) async fn cached(
        &self,
        proof: &BoundExpression,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Mask>> {
        let zone_count = self.bounds.len();
        if zone_count == 0 {
            return Ok(Some(Mask::new_false(0)));
        }
        if let Some(mask) = self.source.try_cached_proof(proof, self.bounds) {
            return Ok((mask.len() == zone_count).then_some(mask));
        }
        let Some(future) = self.source.eval_proof_cached(proof, self.bounds, io, ctx) else {
            return Ok(None);
        };
        Ok(future.await?.filter(|mask| mask.len() == zone_count))
    }

    pub(super) async fn eval_uncached(
        &mut self,
        proof: &CompiledProof,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        let nzones = self.bounds.len();
        if nzones == 0 {
            return Ok(Mask::new_false(0));
        }
        // Keep the source's vectorized interface and short-circuit order.
        // A later proof may never be needed if this one prunes every zone.
        let mut requests = Vec::with_capacity(proof.stat_slots.len());
        let mut hits = Vec::new();
        for (idx, slot) in proof.stat_slots.iter().enumerate() {
            if let Some(columns) = &self.columns
                && slot.shareable
                && let Some(column) = columns.get(&slot.key())
            {
                hits.push((idx, column.clone()));
                continue;
            }
            requests.push(ZoneStatRequest {
                input: &slot.input,
                agg: &slot.agg,
                stat_dtype: &slot.stat_dtype,
            });
        }
        let acquired = if requests.is_empty() {
            Vec::new()
        } else {
            self.source.bind_zone_stats(&requests, io).await?
        };
        if acquired.len() != requests.len() {
            return Ok(Mask::new_false(nzones));
        }
        let mut acquired = acquired.into_iter();
        let mut fields = Vec::with_capacity(proof.stat_slots.len());
        let mut hits = hits.into_iter().peekable();
        for (idx, slot) in proof.stat_slots.iter().enumerate() {
            if let Some((_, column)) = hits.next_if(|(hit, _)| *hit == idx) {
                fields.push(column);
                continue;
            }
            let mut column = acquired.next().flatten();
            if column.is_none() {
                column = self
                    .synthesize(&slot.input, &slot.agg, slot.shareable, io, ctx)
                    .await?;
            }
            let column = slot.column(column, nzones);
            if let Some(columns) = &mut self.columns
                && slot.shareable
            {
                columns.insert(slot.key(), column.clone());
            }
            fields.push(column);
        }
        // An index-only source can describe billions of zones. If none
        // of the requested statistics supplied information, decline this
        // optional proof instead of executing a full-width null expression.
        // A proof with no statistical dependencies is still evaluated.
        if !fields.is_empty()
            && fields
                .iter()
                .all(|field| field.as_constant().is_some_and(Scalar::is_null))
        {
            return Ok(Mask::new_false(nzones));
        }
        if io.inline_compute() {
            return proof.apply(fields, self.bounds, &mut self.row_counts, ctx);
        }
        let proof = proof.clone();
        let bounds = self.bounds.clone();
        let mut counts = self.row_counts.take();
        let (mask, counts) = io
            .compute(move |ctx| {
                let mask = proof.apply(fields, &bounds, &mut counts, ctx)?;
                Ok((mask, counts))
            })
            .await?;
        self.row_counts = counts;
        Ok(mask)
    }

    /// Formats may expose counts instead of Boolean summaries. A count
    /// acquired here can also serve a later explicit statistics request.
    async fn synthesize(
        &mut self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        shareable: bool,
        io: &mut IoContext<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        static NULLS: LazyLock<AggregateFnRef> = LazyLock::new(|| NullCount.bind(EmptyOptions));
        static NANS: LazyLock<AggregateFnRef> = LazyLock::new(|| NanCount.bind(EmptyOptions));

        let nzones = self.bounds.len();
        let count: &AggregateFnRef = if agg.is::<AllNonNull>() || agg.is::<AllNull>() {
            &NULLS
        } else if agg.is::<AllNonNan>() || agg.is::<AllNan>() {
            if !input.dtype().is_float() {
                return Ok(Some(
                    ConstantArray::new(agg.is::<AllNonNan>(), nzones).into_array(),
                ));
            }
            &NANS
        } else {
            return Ok(None);
        };
        let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
        let key = (shareable && self.columns.is_some())
            .then(|| (input.clone(), count.clone(), dtype.clone()));
        let cached = key.as_ref().and_then(|key| self.columns.as_ref()?.get(key));
        let counts = if let Some(array) = cached {
            array.clone()
        } else {
            let Some(array) = self.source.bind_zone_stat(input, count, &dtype, io).await? else {
                return Ok(None);
            };
            if array.len() != nzones {
                return Ok(None);
            }
            if let (Some(columns), Some(key)) = (&mut self.columns, key)
                && array.dtype() == &dtype
            {
                columns.insert(key, array.clone());
            }
            array
        };
        let zero_count = agg.is::<AllNonNull>() || agg.is::<AllNonNan>();
        if io.inline_compute() {
            return Self::summary(counts, zero_count, self.bounds, &mut self.row_counts, ctx);
        }
        let bounds = self.bounds.clone();
        let mut rows = self.row_counts.take();
        let (summary, rows) = io
            .compute(move |ctx| {
                let summary = Self::summary(counts, zero_count, &bounds, &mut rows, ctx)?;
                Ok((summary, rows))
            })
            .await?;
        self.row_counts = rows;
        Ok(summary)
    }

    fn summary(
        counts: ArrayRef,
        zero_count: bool,
        bounds: &ZoneBounds,
        row_counts: &mut Option<ArrayRef>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if zero_count {
            let zero = eq(
                BoundExpression::new_root(counts.dtype().clone()),
                lit(0_u64),
            );
            return counts
                .apply_bound(&zero)?
                .execute::<BoolArray>(ctx)
                .map(|array| Some(array.into_array()));
        }
        let nzones = bounds.len();
        let rows = row_counts.get_or_insert_with(|| EvidenceEvaluator::build_row_counts(bounds));
        let non_empty = rows.compare(
            ConstantArray::new(0_u64, nzones).into_array(),
            CompareOperator::Gt,
            CompareMode::TOTAL_ORDER,
        )?;
        let all = counts.compare(rows.clone(), CompareOperator::Eq, CompareMode::TOTAL_ORDER)?;
        non_empty.boolean(all, BooleanOperator::And).map(Some)
    }
}

impl CompiledStatSlot {
    fn key(&self) -> StatKey {
        (
            self.input.clone(),
            self.agg.clone(),
            self.stat_dtype.clone(),
        )
    }

    pub(super) fn column(&self, array: Option<ArrayRef>, nzones: usize) -> ArrayRef {
        if let Some(array) = array
            && array.len() == nzones
        {
            if array.dtype() == &self.nullable_stat_dtype {
                return array;
            }
            if let Ok(cast) = array.cast(self.nullable_stat_dtype.clone()) {
                return cast;
            }
        }
        ConstantArray::new(Scalar::null(self.nullable_stat_dtype.clone()), nzones).into_array()
    }
}

impl CompiledProof {
    pub(super) fn apply(
        &self,
        fields: Vec<ArrayRef>,
        bounds: &ZoneBounds,
        row_counts: &mut Option<ArrayRef>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        let DType::Struct(schema, _) = &self.stats_scope else {
            unreachable!("CompiledProof::stats_scope is always DType::Struct");
        };
        let stats = StructArray::try_new(
            schema.names().clone(),
            fields,
            bounds.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let mut applied = stats.apply_bound(&self.lowered_expr)?;
        if contains_row_count(&applied) {
            let counts =
                row_counts.get_or_insert_with(|| EvidenceEvaluator::build_row_counts(bounds));
            applied = substitute_row_count(applied, counts)?;
        }
        if !matches!(applied.dtype(), DType::Bool(_)) {
            return Ok(Mask::new_false(bounds.len()));
        }
        // A constant proof applies to the whole partition.
        // Preserve that encoding through the boolean-to-selection boundary.
        if let Some(value) = applied.as_constant() {
            return Ok(if value.as_bool().value() == Some(true) {
                Mask::new_true(bounds.len())
            } else {
                Mask::new_false(bounds.len())
            });
        }
        applied
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }
}
