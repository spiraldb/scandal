// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use tracing::debug;
use vortex::error::VortexResult;
use vortex::expr::Expression;

use crate::convert::ConvertCtx;
use crate::convert::FilterConjuncts;
use crate::convert::try_from_projection_expression;
use crate::duckdb::ExpressionRef;
use crate::duckdb::TableFilterSetRef;

use super::BindState;

pub fn pushdown_complex_filter(
    bind_data: &mut BindState,
    expr: &ExpressionRef,
) -> VortexResult<bool> {
    let mut filters = FilterConjuncts::default();
    let ctx = if bind_data.pinned_reader {
        ConvertCtx::Scan(&bind_data.columns)
    } else {
        ConvertCtx::Output(&bind_data.columns)
    };
    if !filters.collect_bound_filter(expr, ctx)? {
        return Ok(false);
    }
    // Commit only after every conjunct binds. DuckDB retains the whole
    // expression if any part of the pushdown fails.
    for term in filters.iter() {
        if let Err(error) = term.return_dtype(&bind_data.dtype) {
            debug!(%expr, %error, "leaving filter to DuckDB");
            return Ok(false);
        }
    }
    debug!(%expr, "pushed down expression");
    bind_data.required_mut().extend(filters.required);
    bind_data.filters.advisory.extend(filters.advisory);
    Ok(true)
}

pub fn pushdown_projection_expression(
    bind_data: &mut BindState,
    expr: &ExpressionRef,
    projection_id: usize,
) -> VortexResult<bool> {
    // DuckDB may push expression over virtual columns that are absent from
    // schema
    let Some(field) = bind_data.columns.get(projection_id) else {
        return Ok(false);
    };
    debug!(%expr, %projection_id, col_name=field.name, "pushing down projection expression");
    match try_from_projection_expression(expr, field)? {
        None => {
            debug!(%expr, "failed to push down expression");
            Ok(false)
        }
        Some(vx_expr) => {
            debug!(%expr, "pushed down expression");
            let Ok(out_dtype) = vx_expr.return_dtype(&bind_data.dtype) else {
                return Ok(false);
            };
            let field = &mut bind_data.columns[projection_id];
            field.logical_type = expr.return_type().to_owned();
            field.dtype = out_dtype;
            field.projection_expr = Some(vx_expr);
            Ok(true)
        }
    }
}

pub(super) fn convert_table_filters(
    bind_data: &BindState,
    table_filters: &TableFilterSetRef,
    column_id_at: impl Fn(u64) -> usize,
) -> Option<Vec<Expression>> {
    let mut filters = FilterConjuncts::default();
    filters
        .collect_multi(table_filters, |slot| {
            bind_data.columns.get(column_id_at(slot))
        })
        .ok()?;
    for (scan_index, filter) in table_filters {
        let column_id = column_id_at(scan_index);
        let field = bind_data.columns.get(column_id)?;
        filters
            .collect_table_filter(filter, &field.name, &bind_data.dtype)
            .ok()?;
    }
    // DuckDB still checks optional bounds (including Top-N on a group
    // key). They cannot become required filters on the aggregate input.
    Some(filters.required)
}
