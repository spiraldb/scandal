// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use num_traits::AsPrimitive;
use tracing::debug;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::expr::Expression;

use crate::convert::PushedAggregate;
use crate::convert::try_from_projection_aggregate;
use crate::cpp::DUCKDB_TYPE;
use crate::duckdb::AggregateExpression;
use crate::duckdb::AggregatePushdownInputRef;
use crate::duckdb::LogicalTypeRef;
use crate::projection::DuckdbField;

use super::BindState;
use super::COUNT_STAR_PROJ_IDX;
use super::filter::convert_table_filters;
use super::reduction::{Measure, Reduction};

/// Dtype over which we accumulate
pub(super) fn aggregate_input_dtype(field: &DuckdbField, scope: &DType) -> VortexResult<DType> {
    match &field.projection_expr {
        None => Ok(field.dtype.clone()),
        Some(expr) => expr.return_dtype(scope),
    }
}

pub(super) fn can_push_projection_aggregate(
    aggregate: &PushedAggregate,
    bind_data: &BindState,
    projection_id: u64,
    output: Option<&LogicalTypeRef>,
) -> bool {
    let projection_id_usize: usize = projection_id.as_();
    // DuckDB may aggregate over columns that are absent from schema
    let Some(field) = bind_data.columns.get(projection_id_usize) else {
        return false;
    };
    let Ok(dtype) = aggregate_input_dtype(field, &bind_data.dtype) else {
        return false;
    };

    // duckdb's min() returns nan only when every value is nan.
    // vortex's min() either ignores or counts nans.
    // See slt/duckdb/nan_aggregates.slt.
    if *aggregate == PushedAggregate::Min && dtype.is_float() {
        return false;
    }

    // Match the bound DuckDB overload. Leave unsigned casts, decimal
    // overflow and temporal averages to DuckDB.
    if matches!(aggregate, PushedAggregate::Sum | PushedAggregate::Mean) {
        let expected = match aggregate {
            PushedAggregate::Sum if dtype.is_signed_int() || dtype.is_boolean() => {
                DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT
            }
            PushedAggregate::Mean if dtype.is_signed_int() => DUCKDB_TYPE::DUCKDB_TYPE_DOUBLE,
            _ if dtype.is_float() => DUCKDB_TYPE::DUCKDB_TYPE_DOUBLE,
            _ => return false,
        };
        if output.is_some_and(|ty| ty.as_type_id() != expected) {
            return false;
        }
    }

    // vortex doesn't have list comparison
    if matches!(aggregate, PushedAggregate::Min | PushedAggregate::Max)
        && matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
    {
        return false;
    }

    if matches!(
        aggregate,
        PushedAggregate::Min | PushedAggregate::Max | PushedAggregate::AnyValue
    ) && !crate::convert::supports_scalar_export(&dtype)
    {
        return false;
    }

    let func = aggregate.to_vortex_fn(&dtype);
    func.return_dtype(&dtype).is_some() && func.state_dtype(&dtype).is_some()
}

/// Turn a scan into an aggregate scan. Input is N aggregations, possibly over
/// same columns. If we return true, optimized pass expands output to N columns,
/// e.g. min(x), max(x) turns into min(x0), max(x1), 2 columns in output.
pub fn pushdown_projection_aggregates(
    bind_data: &mut BindState,
    input: &AggregatePushdownInputRef,
) -> VortexResult<bool> {
    if bind_data.unnest.is_some()
        || bind_data.has_reduction()
    {
        return Ok(false);
    }
    let len = input.len();
    let mut measures = Vec::with_capacity(len);
    let mut has_non_count_star = false;

    debug!(%len, "pushing down projection aggregates");
    for i in 0..len {
        let expression = input.get(i);
        let Some(aggregate) = try_push_projection_aggregate(bind_data, expression, i)? else {
            return Ok(false);
        };
        has_non_count_star |= aggregate.column.is_some();
        measures.push(aggregate);
    }
    // Single-file scans without a snapshot count (e.g. a remote file with a weak
    // ETag) keep DuckDB's ungrouped count to avoid re-opening for aggregate pushdown.
    // A pinned reader is already bound to the snapshot even if its row count is an estimate.
    // Multi-file scans always bind with an estimated first-file count, yet pushdown
    // answers COUNT(*) in one chunk from cached footers across all files.
    if !has_non_count_star
        && bind_data.first_cardinality.exact_rows().is_none()
        && !bind_data.multi_file
        && !bind_data.pinned_reader
    {
        return Ok(false);
    }
    // TryReplaceAggregate clears table filters, so Vortex evaluates them
    let Some(filters) = aggregate_table_filters(bind_data, input) else {
        return Ok(false);
    };
    if !Reduction::new(bind_data, vec![], measures, None)?.bind(bind_data)? {
        return Ok(false);
    }
    bind_data.filters.required.extend(filters);
    Ok(true)
}

// None if a filter is on a column absent from the files or doesn't convert
fn aggregate_table_filters(
    bind_data: &BindState,
    input: &AggregatePushdownInputRef,
) -> Option<Vec<Expression>> {
    convert_table_filters(bind_data, input.table_filters(), |scan_index| {
        input.column_id(scan_index).as_()
    })
}

fn try_push_projection_aggregate(
    bind_data: &BindState,
    aggregate: AggregateExpression<'_>,
    i: usize,
) -> VortexResult<Option<Measure>> {
    let AggregateExpression {
        expr,
        projection_id,
    } = aggregate;
    if projection_id == COUNT_STAR_PROJ_IDX {
        return Ok(Some(Measure::star()));
    }
    let Some(aggregate) = try_from_projection_aggregate(expr)? else {
        debug!(%expr, %i, "failed to push down projection aggregate");
        return Ok(None);
    };
    if !can_push_projection_aggregate(
        &aggregate,
        bind_data,
        projection_id,
        Some(expr.return_type()),
    ) {
        debug!(%expr, %i, "failed to push down projection aggregate");
        return Ok(None);
    }
    debug!(%expr, %projection_id, %i, "pushed down projection aggregate");
    Ok(Some(Measure {
        column: Some(projection_id),
        kind: aggregate.to_string(),
        expr: None,
    }))
}
