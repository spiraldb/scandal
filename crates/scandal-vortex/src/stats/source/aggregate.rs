//! Sparse aggregate reads preserve original Vortex partial states.

use crate::registry::DecodedTable;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_error::VortexResult;

use scandal::plan::{AggRequest, IntegerSum, ZoneSelection, ZoneSource};

use super::{TableInput, VortexZoneSource};
use crate::stats::extract::resolve_zone_partial;

impl VortexZoneSource {
    fn needs_table(&self, req: &AggRequest) -> bool {
        req.input().is_some_and(|input| self.describes(input))
    }

    pub(super) fn aggregate_input(
        &self,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<TableInput> {
        if live.selected_count() == 0
            || live.zone_count() != self.zone_bounds().len()
            || !requests.iter().any(|req| self.needs_table(req))
            || !live
                .ordinals()
                .any(|z| self.window.whole_index(z).is_some())
        {
            return Some(TableInput::Absent);
        }
        self.resident_table()
    }

    pub(super) fn aggregate_columns(
        &self,
        input: TableInput,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> VortexResult<Vec<Vec<Option<Scalar>>>> {
        let table = self.decode_table(input)?;
        // Encodings are registered on the file's session, which may differ from the host's.
        let mut ctx = self.session.create_execution_ctx();
        requests
            .iter()
            .map(|req| self.aggregate_column(table.as_deref(), req, live, &mut ctx))
            .collect()
    }

    fn aggregate_column(
        &self,
        table: Option<&DecodedTable>,
        req: &AggRequest,
        live: &ZoneSelection,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Option<Scalar>>> {
        let bounds = self.zone_bounds();
        let n = live.selected_count();
        if n == 0 || live.zone_count() != bounds.len() {
            return Ok(vec![None; n]);
        }
        if req.is_row_count() {
            return Ok(live
                .ordinals()
                .map(|z| {
                    let range = bounds.zone_row_range(z)?;
                    req.try_satisfy_from_zone_stats(None, range.end - range.start, None)
                })
                .collect());
        }

        if !self.needs_table(req) {
            return Ok(vec![None; n]);
        }
        let Some(table) = table else {
            return Ok(vec![None; n]);
        };
        let st = &table.raw;

        // 1. Direct `can_satisfy == Exact` match against stored `ZonedLayout` `AggregateFnRef`s
        //    (covers built-ins + arbitrary custom `AggregateFnVTable`s!).
        if let Some(field_arr) = resolve_zone_partial(st, &self.aggregate_fns, req) {
            let Some(dtype) = req
                .partial_dtype()
                .filter(|dt| field_arr.dtype().eq_ignore_nullability(dt))
            else {
                return Ok(vec![None; n]);
            };
            let align = field_arr.dtype() != &dtype;
            // Retain decoder state across selected ordinals without requiring
            // a canonical copy of the entire file's statistics column.
            let mut probe = field_arr.repeated_probe();
            let mut out = Vec::with_capacity(n);
            for z in live.ordinals() {
                let Some(idx) = self.window.whole_index(z) else {
                    out.push(None);
                    continue;
                };
                let sc = probe.execute_scalar(idx, ctx)?;
                out.push(if sc.is_null() {
                    None
                } else if align {
                    sc.cast(&dtype).ok()
                } else {
                    Some(sc)
                });
            }
            return Ok(out);
        }

        if req.func().is::<IntegerSum>() {
            return self.integer_sums(st, req, live, ctx);
        }

        // A stored legacy sum may satisfy a different SQL partial type.
        let z_stats = table.stats(ctx)?;
        let mut sum_col = if let Some(opts) = req.stored_sum_options() {
            self.aggregate_fns
                .iter()
                .find(|stored| stored.as_opt::<Sum>() == Some(&opts))
                .and_then(|stored| st.unmasked_field_by_name_opt(stored.to_string()))
                .map(|c| c.repeated_probe())
        } else {
            None
        };

        let mut out = Vec::with_capacity(n);
        for z in live.ordinals() {
            let Some(range) = bounds.zone_row_range(z) else {
                out.push(None);
                continue;
            };
            let zone_rows = range.end - range.start;
            let Some(z_idx) = self.window.whole_index(z) else {
                out.push(None);
                continue;
            };

            if let Some(s_col) = &mut sum_col
                && z_idx < s_col.array().len()
                && z_stats
                    .get(z_idx)
                    .and_then(Option::as_ref)
                    .and_then(|zs| zs.null_count)
                    .is_some_and(|n| n < zone_rows)
                && let Some(partial) =
                    req.partial_from_stored_sum(&s_col.execute_scalar(z_idx, ctx)?, true)
            {
                out.push(Some(partial));
                continue;
            }

            out.push(req.try_satisfy_from_zone_stats(
                z_stats.get(z_idx).and_then(Option::as_ref),
                zone_rows,
                Some(&self.col_dtype),
            ));
        }
        Ok(out)
    }
}
