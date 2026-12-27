//! Whole visible zones may answer individual scalar measures. All other
//! rows contribute through the same accumulators as an ordinary batch.

use std::collections::btree_map::Entry;

use scandal::compile::ZoneStats;
use scandal::kernel::group_by::group_by_field_names;
use scandal::kernel::{AccumulatorSet, RowSet};
use scandal::plan::{AggRequest, IntegerSum, TotalOrderFloatExtremum};
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, sum::Sum, sum_v2::SumV2};
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::condition::{Zone, ZoneTable};
use crate::plan::Plan;
use crate::query::{BoundQuery, Output};
use crate::region::{Region, Rows};
use crate::scan::{Query, Shared, Wanted};

pub(crate) fn uses_stats(req: &AggRequest) -> bool {
    let func = req.func();
    req.pure_field_path()
        .is_some_and(|path| path.parts().len() == 1)
        && (func.is::<Count>()
            || func.is::<Min>()
            || func.is::<Max>()
            || func.is::<TotalOrderFloatExtremum>()
            || func.is::<IntegerSum>()
            || ((func.is::<Sum>() || func.is::<SumV2>()) && !req.is_floating_sum()))
}

impl Zone {
    /// Even two directional bounds pinpoint a value when they coincide.
    /// A nonempty zone with no nulls or NaNs then has one group.
    pub fn constant(&self, rows: u64) -> Option<&Scalar> {
        self.constant_for(rows, true)
    }

    /// The value of a whole page of so many rows, if this zone tells it.
    pub(crate) fn key(&self, dtype: &DType, rows: u64) -> Option<Scalar> {
        if dtype.is_nullable() && self.null_count == Some(rows) {
            return Some(Scalar::null(dtype.clone()));
        }
        self.constant_for(rows, dtype.is_nullable())?
            .cast(dtype)
            .ok()
    }

    fn constant_for(&self, rows: u64, nullable: bool) -> Option<&Scalar> {
        let value = self.min.as_ref()?;
        if rows == 0
            || self.null_count.or_else(|| (!nullable).then_some(0)) != Some(0)
            || self.upper.as_ref()?.0 != *value
        {
            return None;
        }
        if value.dtype().is_float() && (self.nan_count != Some(0) || value.is_zero() != Some(false))
        {
            return None;
        }
        Some(value)
    }

    #[doc(hidden)]
    pub fn partial(&self, req: &AggRequest, rows: u64, row_bound: u64) -> Option<Scalar> {
        let dtype = req.input_dtype();
        let constant = self.constant(rows).is_some();
        // Feed the shared aggregate rules only attained sides. An absent
        // upper bound does not disqualify an independently certified minimum.
        let stats = ZoneStats {
            min: self.min.clone().filter(|_| self.min_exact || constant),
            max: self
                .upper
                .as_ref()
                .map(|v| v.0.clone())
                .filter(|_| self.max_exact || constant),
            null_count: self
                .null_count
                .or_else(|| (!dtype.is_nullable()).then_some(0)),
            nan_count: self.nan_count,
            is_exact: true,
        };
        if req.stored_sum_options().is_some() {
            // Signed checked addition can overflow on an intermediate
            // prefix. Admit it only when every permutation fits.
            if !req.permits_reordered_partials() {
                let fits = match (&dtype, req.return_dtype()?) {
                    (DType::Primitive(p, _), _) if p.is_int() => {
                        AggRequest::integer_sum_fits(*p, row_bound)
                            || rows == row_bound && rows != 0 && {
                                let lo = self.min.as_ref()?.as_primitive().as_::<i64>()?;
                                let hi = self.upper.as_ref()?.0.as_primitive().as_::<i64>()?;
                                lo.unsigned_abs().max(hi.unsigned_abs()) <= i64::MAX as u64 / rows
                            }
                    }
                    (DType::Decimal(d, _), DType::Decimal(out, _)) => {
                        row_bound
                            <= 10u64.saturating_pow(u32::from(
                                out.precision().checked_sub(d.precision())?,
                            ))
                    }
                    (DType::Bool(_), _) => true,
                    _ => false,
                };
                if !fits {
                    return None;
                }
            }
            if self.null_count != Some(rows)
                && let Some(sum) = &self.sum
            {
                let witness = self.null_count.is_some_and(|n| n < rows)
                    || stats.min.is_some()
                    || stats.max.is_some()
                    || sum.is_zero() == Some(false);
                if witness
                    && req.func().is::<IntegerSum>()
                    && sum.dtype().eq_ignore_nullability(&req.partial_dtype()?)
                {
                    return Some(sum.clone().into_nullable());
                }
                // SumV2::partial_from_sum currently accepts primitives
                // only. Its decimal state is (sum, overflow, empty).
                if witness
                    && req.func().is::<SumV2>()
                    && matches!(dtype, DType::Decimal(..))
                    && sum.dtype().eq_ignore_nullability(&req.return_dtype()?)
                {
                    let value = sum.cast(&sum.dtype().as_nonnullable()).ok()?;
                    return Some(Scalar::struct_(
                        req.partial_dtype()?,
                        vec![value, false.into(), false.into()],
                    ));
                }
                if let Some(partial) = req.partial_from_stored_sum(sum, witness) {
                    return Some(partial);
                }
            }
        }
        req.try_satisfy_from_zone_stats(Some(&stats), rows, Some(&dtype))
    }
}

impl Query {
    /// A complete scalar answer from the bound snapshot. An unopened
    /// directory has gaps, so it cannot qualify just from its schema file.
    pub fn metadata_partial(&self, plan: &Plan, ctx: &mut ExecutionCtx) -> Option<ArrayRef> {
        if !self.emit.is_scalar_aggregate()
            || self.rows.is_some()
            || self.filter.is_some()
            || !matches!(self.wanted, Wanted::All)
        {
            return None;
        }
        plan.scalar_partial(self.emit.aggregates(), ctx)
    }
}

impl Plan {
    /// Fold one unfiltered file before opening a scan. Missing or inexact
    /// evidence leaves the original row plan untouched, including deletes.
    pub fn scalar_partial(
        &self,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> Option<ArrayRef> {
        if !self.is_dense() {
            return None;
        }
        let mut state = AccumulatorSet::try_new(requests).ok()?;
        state.add_row_count(self.rows()).ok()?;
        let mut fields = std::collections::BTreeMap::new();
        for (slot, req) in requests.iter().enumerate() {
            if req.is_row_count() {
                continue;
            }
            if !req.permits_reordered_partials()
                || !uses_stats(req)
                || !req.input()?.is_root_bound_to(self.dtype())
            {
                return None;
            }
            let field = req.top_field_ordinal()?;
            let table = fields
                .entry(field.0)
                .or_insert_with(|| self.resident_zones(field, ctx.session()))
                .as_ref()?
                .1
                .as_ref();
            if !table.dtype().eq_ignore_nullability(&req.input_dtype()) {
                return None;
            }
            let mut start = 0;
            for (zone, &end) in table.row_ends().iter().enumerate() {
                let rows = end.checked_sub(start)?;
                start = end;
                if rows == 0 {
                    continue;
                }
                let value = table
                    .claim(zone, ctx)
                    .ok()?
                    .partial(req, rows, self.rows())?;
                state.merge_partial(slot, &value).ok()?;
            }
        }
        state
            .flush_partials(group_by_field_names(0, requests.len()))
            .ok()
    }
}

impl BoundQuery {
    pub(crate) fn uses_zone(&self, column: usize) -> bool {
        let Some((_, Output::Aggregate { keys, requests, .. })) = &self.projection else {
            return false;
        };
        let field = &self.columns[column];
        if !keys.is_empty() {
            return field.dtype.is_int()
                && field.nullable_parents().next().is_none()
                && keys.iter().any(|key| field.matches(key));
        }
        self.measures
            .iter()
            .zip(requests)
            .any(|(input, req)| input.columns.as_slice() == [column] && uses_stats(req))
    }

    pub(crate) fn empty_group(&self) -> VortexResult<Option<ArrayRef>> {
        if let Some((_, Output::Aggregate { keys, requests, .. })) = &self.projection
            && keys.is_empty()
        {
            return AccumulatorSet::try_new(requests)?
                .flush_partials(group_by_field_names(0, requests.len()))
                .map(Some);
        }
        Ok(None)
    }
}

impl Shared {
    pub(crate) fn answers(
        &self,
        live: &mut Rows,
        base: u64,
        column: usize,
        table: &ZoneTable,
        ctx: &mut ExecutionCtx,
    ) {
        let Some((_, Output::Aggregate { keys, requests, .. })) = &self.query.projection else {
            return;
        };
        if !table
            .dtype()
            .eq_ignore_nullability(&self.query.columns[column].dtype)
        {
            return;
        }
        let mut start = 0;
        for (i, &end) in table.row_ends().iter().enumerate() {
            let from = std::mem::replace(&mut start, end);
            let zone = base + from..base + end;
            // Bounds survive filtering and deletes. Only scalar answers
            // require every row of a zone to contribute.
            if !keys.is_empty() {
                if live.overlaps(&zone)
                    && let Ok(facts) = table.claim(i, ctx)
                    && let (Some(lo), Some(hi)) = (facts.min, facts.upper)
                {
                    live.bound(column, zone, lo, hi.0);
                }
                continue;
            }
            let len = end - from;
            if len == 0
                || live.count(zone.clone()) != len
                || !live.visible(zone.clone())
                || self
                    .query
                    .conditions
                    .iter()
                    .any(|c| live.lacks(zone.clone(), &c.id()))
            {
                continue;
            }
            let Ok(facts) = table.claim(i, ctx) else {
                continue;
            };
            for (slot, (input, req)) in self.query.measures.iter().zip(requests).enumerate() {
                if input.columns.as_slice() != [column]
                    || !uses_stats(req)
                    || !table.dtype().eq_ignore_nullability(&req.input_dtype())
                {
                    continue;
                }
                if let Some(answer) = facts.partial(req, len, self.query.row_bound) {
                    live.answer(slot, zone.clone(), answer);
                }
            }
        }
    }

    pub(crate) fn residual(&self, known: &Rows, column: usize) -> RowSet {
        self.query
            .measures
            .iter()
            .enumerate()
            .filter(|(_, input)| input.columns.contains(&column))
            .fold(RowSet::default(), |rows, (i, _)| {
                rows.union(&known.residual(i))
            })
    }

    pub(crate) fn reduce(
        &self,
        region: &mut Region,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut state = AccumulatorSet::try_new(requests)?;
        // AccumulatorSet accepts bare states only for intrinsically
        // reorderable measures. Checked sums proved safe for this root
        // use the same Vortex accumulator with the decoded state below.
        let mut checked = std::collections::BTreeMap::new();
        for (slot, value) in region.rows().partials() {
            let req = &requests[slot];
            if req.permits_reordered_partials() {
                state.merge_partial(slot, value)?;
            } else {
                let acc = match checked.entry(slot) {
                    Entry::Vacant(entry) => {
                        entry.insert(req.func().accumulator(&req.input_dtype())?)
                    }
                    Entry::Occupied(entry) => entry.into_mut(),
                };
                acc.combine_partials(value)?;
            }
        }
        // Decode each column once for the union of its remaining consumers.
        let columns = (0..self.query.projected)
            .map(|i| self.residual(region.rows(), i))
            .collect::<Vec<_>>();
        for (slot, input) in self.query.measures.iter().enumerate() {
            let rows = region.rows().residual(slot);
            if rows.is_empty() {
                continue;
            }
            let root = input.build(rows.len() as usize, |i| {
                let array = region.value(
                    i,
                    self.query.columns[i].column_dtype(),
                    &columns[i],
                    true,
                    ctx,
                )?;
                if rows.len() == columns[i].len() {
                    Ok(array)
                } else {
                    array.filter(columns[i].subset_positional_mask(&rows))
                }
            })?;
            state.accumulate_slot(slot, &root, ctx)?;
        }
        let names = group_by_field_names(0, requests.len());
        if checked.is_empty() {
            return state.flush_partials(names);
        }
        let mut values = state.export_partials()?;
        for (slot, mut acc) in checked {
            acc.combine_partials(values[slot].as_ref().expect("scalar partial"))?;
            values[slot] = Some(acc.flush()?);
        }
        let arrays: Vec<_> = values
            .into_iter()
            .map(|v| ConstantArray::new(v.expect("scalar partial"), 1).into_array())
            .collect();
        Ok(StructArray::try_new(names, arrays, 1, Validity::NonNullable)?.into_array())
    }
}
