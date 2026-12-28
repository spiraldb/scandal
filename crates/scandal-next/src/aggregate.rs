use scandal::compile::ZoneStats;
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::{AggRequest, FieldOrdinal, IntegerSum, TotalOrderFloatExtremum};
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min, sum::Sum, sum_v2::SumV2};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use crate::condition::Zone;

use crate::plan::Plan;
use crate::query::{BoundQuery, Output};
use crate::scan::{Query, Wanted};
fn count_or_extremum(req: &AggRequest) -> bool {
    let func = req.func();
    func.is::<Count>()
        || func.is::<Min>()
        || func.is::<Max>()
        || func.is::<TotalOrderFloatExtremum>()
}

pub(crate) fn uses_stats(req: &AggRequest) -> bool {
    let func = req.func();
    req.pure_field_path()
        .is_some_and(|path| path.parts().len() == 1)
        && (count_or_extremum(req)
            || func.is::<IntegerSum>()
            || ((func.is::<Sum>()
                || func.is::<SumV2>()
                || func.is::<scandal::plan::NullableSum>())
                && !req.is_floating_sum()))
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
        self.scalar_state(requests, ctx)?
            .flush_partials(group_by_field_names(0, requests.len()))
            .ok()
    }

    pub(crate) fn scalar_state(
        &self,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> Option<AccumulatorSet> {
        let rows = if self.is_dense() {
            self.rows()
        } else if requests.iter().all(AggRequest::is_row_count) {
            self.resident_rows(ctx.session())?
        } else {
            return None;
        };
        let mut state = AccumulatorSet::try_new(requests).ok()?;
        state.add_row_count(rows).ok()?;
        let mut fields = std::collections::BTreeMap::new();
        for (slot, req) in requests.iter().enumerate() {
            if req.is_row_count() {
                continue;
            }
            if !req.permits_reordered_partials()
                || !(count_or_extremum(req) || uses_stats(req))
                || !req.input()?.is_root_bound_to(self.dtype())
            {
                return None;
            }
            // Only root evidence describes the entire logical path. Never
            // substitute statistics on a child below a nullable struct.
            let mut dtype = self.dtype().clone();
            let mut path = Vec::new();
            for part in req.pure_field_path()?.parts() {
                let vortex_array::dtype::Field::Name(name) = part else {
                    return None;
                };
                let children = dtype.as_struct_fields_opt()?;
                let i = children.find(name)?;
                path.push(FieldOrdinal(i));
                dtype = children.field_by_index(i)?;
            }
            if path.is_empty() {
                return None;
            }
            let table = fields
                .entry(path)
                .or_insert_with_key(|path| self.resident_path(path, ctx.session()))
                .as_ref()?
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
        Some(state)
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
