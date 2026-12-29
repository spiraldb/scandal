use crate::kernel::AccumulatorSet;
use crate::kernel::group_by::group_by_field_names;
use crate::plan::{AggRequest, Plan, Reduction, SumKind};
use crate::query::{BoundQuery, Output};
use crate::scan::{Query, Wanted};
use vortex_array::aggregate_fn::session::AggregateFnSessionExt;
use vortex_array::arrays::Dict;
use vortex_array::vtable::ArrayVTable;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

impl AggRequest {
    /// Direct sums take values unless the session can reduce the dictionary.
    /// Other reductions may delegate to a code kernel or need only validity.
    pub(crate) fn consumes_values(&self, session: &VortexSession) -> bool {
        matches!(
            self.reduction(),
            Reduction::Sum(SumKind::Legacy | SumKind::SumV2 { .. } | SumKind::Nullable { .. })
        ) && session
            .aggregate_fns()
            .find_aggregate_kernel(Dict.id(), self.func().id())
            .is_none()
    }
}

fn count_or_extremum(req: &AggRequest) -> bool {
    matches!(
        req.reduction(),
        Reduction::Count { .. } | Reduction::Nulls | Reduction::Nans | Reduction::Extremum { .. }
    )
}

pub(crate) fn uses_stats(req: &AggRequest) -> bool {
    req.pure_field_path()
        .is_some_and(|path| path.parts().len() == 1)
        && match req.reduction() {
            Reduction::Sum(SumKind::Mean { .. }) => false,
            Reduction::Sum(_) => !req.input_dtype().is_float(),
            _ => true,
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
        self.scalar_state(requests, ctx, None)?
            .flush_partials(group_by_field_names(0, requests.len()))
            .ok()
    }

    pub(crate) fn scalar_state(
        &self,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
        known: Option<u64>,
    ) -> Option<AccumulatorSet> {
        let rows = if self.is_dense() {
            self.rows()
        } else if requests.iter().all(AggRequest::is_row_count) {
            known.or_else(|| self.count(ctx.session()).exact())?
        } else {
            return None;
        };
        let mut state = AccumulatorSet::try_new(requests).ok()?;
        state.add_row_count(rows).ok()?;
        let mut schema = crate::fields::Fields::new(self.dtype());
        let mut fields = std::collections::BTreeMap::new();
        for (slot, req) in requests.iter().enumerate() {
            if req.is_row_count() {
                continue;
            }
            if !req.permits_concatenated_partials()
                || !(count_or_extremum(req) || uses_stats(req))
                || !req.input()?.is_root_bound_to(self.dtype())
            {
                return None;
            }
            // Only root evidence describes the entire logical path. Never
            // substitute statistics on a child below a nullable struct.
            let input = req.pure_field_path()?;
            let field = schema.named(input.parts()).ok()?;
            let path = field.path.clone();
            if path.is_empty() || path.len() != input.parts().len() {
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
                    .partial(req, rows, self.rows(), ctx)?;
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
