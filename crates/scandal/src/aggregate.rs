use crate::condition::{Zone, ZoneTable};
use crate::fields::Field;
use crate::plan::{AggRequest, Plan};
use crate::query::{BoundQuery, Output, StateLayout};
use crate::scan::{Query, Wanted};
use scandal_vortex_kernels::AccumulatorSet;
use scandal_vortex_kernels::group_by::group_by_field_names;
use scandal_vortex_kernels::{Reduction, SumKind};
use std::ops::Range;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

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
            Reduction::Sum(_) if req.allows_float_reassociation() => true,
            Reduction::Sum(SumKind::Mean { .. }) => false,
            Reduction::Sum(_) => !crate::condition::is_float(&req.input_dtype()),
            _ => true,
        }
}

/// Fold a complete file in physical row order. The upper bound covers
/// the whole scan, including any later additions to a checked sum.
pub(crate) struct ZoneFold {
    pub state: AccumulatorSet,
    rows: u64,
    bound: u64,
}

impl ZoneFold {
    pub fn new(requests: &[AggRequest], rows: u64, bound: u64) -> VortexResult<Self> {
        let mut state = AccumulatorSet::try_new(requests)?;
        state.add_row_count(rows)?;
        Ok(Self { state, rows, bound })
    }

    pub fn add<'a>(
        &mut self,
        slot: usize,
        req: &AggRequest,
        field: &Field,
        tables: impl IntoIterator<Item = (Range<u64>, &'a ZoneTable)>,
        ctx: &mut ExecutionCtx,
        winner: impl Fn(&ZoneTable, &mut ExecutionCtx) -> Option<Scalar>,
    ) -> VortexResult<bool> {
        if field.path.is_empty() || !(count_or_extremum(req) || uses_stats(req)) {
            return Ok(false);
        }
        let enclosing = field.nullable_parents().next().is_some();
        let dtype = req.input_dtype();
        if !enclosing
            && !dtype.is_nullable()
            && matches!(req.reduction(), Reduction::Count { .. } | Reduction::Nulls)
            && let Some(value) = Zone::default().partial(req, self.rows, self.bound, ctx)
        {
            self.state.merge_partial(slot, &value)?;
            return Ok(true);
        }

        let mut through = 0;
        for (range, table) in tables {
            if enclosing && !table.includes_parent_nulls
                || range.start != through
                || range.end > self.rows
                || !table.covers(range.end - range.start)
                || !table.dtype().eq_ignore_nullability(&dtype)
            {
                continue;
            }
            if let Some(value) = winner(table, ctx) {
                self.state.merge_partial(slot, &value)?;
            } else {
                // A failed claim must leave no contribution if another
                // table can supply the same interval.
                let Some(values) = (0..table.row_ends().len())
                    .filter(|&i| table.zone_len(i) > 0)
                    .map(|i| {
                        table
                            .claim(i, ctx)
                            .ok()?
                            .partial(req, table.zone_len(i), self.bound, ctx)
                    })
                    .collect::<Option<Vec<_>>>()
                else {
                    continue;
                };
                // A checked sum needs a single proof covering all rows.
                if !req.permits_concatenated_partials()
                    && (through != 0 || range.end != self.rows || values.len() != 1)
                {
                    continue;
                }
                for value in values {
                    self.state.merge_planned_partial(slot, &value)?;
                }
            }
            through = range.end;
            if through == self.rows {
                break;
            }
        }
        Ok(through == self.rows)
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
    /// statistics leave the original row plan untouched, including deletes.
    pub fn scalar_partial(
        &self,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> Option<ArrayRef> {
        if requests
            .iter()
            .filter_map(AggRequest::input)
            .any(|e| !e.is_root_bound_to(self.dtype()))
        {
            return None;
        }
        let mut physical = requests.to_vec();
        let layout = StateLayout::bind(&[], &mut physical).ok()?;
        let (partial, _) = self.bound_scalar_partial(&physical, ctx)?;
        layout.assemble(&partial).ok()
    }

    pub(crate) fn bound_scalar_partial(
        &self,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> Option<(ArrayRef, u64)> {
        let (mut state, rows) = self.scalar_state(requests, ctx, None)?;
        let partial = state
            .flush_partials(group_by_field_names(0, requests.len()))
            .ok()?;
        Some((partial, rows))
    }

    pub(crate) fn scalar_state(
        &self,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
        known: Option<u64>,
    ) -> Option<(AccumulatorSet, u64)> {
        let rows = if self.is_dense() {
            self.rows()
        } else if requests.iter().all(AggRequest::is_row_count) {
            known.or_else(|| self.count(ctx.session()).exact())?
        } else {
            return None;
        };
        let mut fold = ZoneFold::new(requests, rows, self.rows()).ok()?;
        let mut schema = crate::fields::Fields::new(self.dtype());
        let mut fields = std::collections::BTreeMap::new();
        for (slot, req) in requests.iter().enumerate() {
            if req.is_row_count() {
                continue;
            }
            if !req.permits_concatenated_partials() || !req.input()?.is_root_bound_to(self.dtype())
            {
                return None;
            }
            let input = req.pure_field_path()?;
            let field = schema.named(input.parts()).ok()?;
            if field.path.len() != input.parts().len() {
                return None;
            }
            let table = fields
                .entry(field.path.clone())
                .or_insert_with_key(|path| self.resident_path(path, ctx.session()));
            if !fold
                .add(
                    slot,
                    req,
                    &field,
                    table.iter().map(|t| (0..rows, t.as_ref())),
                    ctx,
                    |_, _| None,
                )
                .ok()?
            {
                return None;
            }
        }
        Some((fold.state, rows))
    }
}

impl BoundQuery {
    pub(crate) fn uses_zone(&self, column: usize) -> bool {
        let Output::Aggregate { keys, requests, .. } = self.output() else {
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
        if let Output::Aggregate { keys, requests, .. } = self.output()
            && keys.is_empty()
        {
            return AccumulatorSet::try_new(requests)?
                .flush_partials(group_by_field_names(0, requests.len()))
                .map(Some);
        }
        Ok(None)
    }
}
