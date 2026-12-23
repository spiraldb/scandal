//! Grouped aggregate (`GROUP BY` / `DISTINCT`) rewriting for [`super::AggregatePushdownRule`].

use std::any::Any;
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{Partitioning, PhysicalExprRef};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use scandal::plan::FieldOrdinal;
use vortex_expr::Expression;

use super::lowering::{
    AggOutput, collect_table_cols, direct_table_col, extract_scandal_with_proj_exprs,
    inline_expr_to_table_schema, try_lower_aggs_full,
};
use crate::agg_exec::ScandalAggExpr;
use crate::expr::convert_table_expr;
use crate::group_by_exec::ScandalGroupByExec;

/// Maximum grouping keys lowered into [`ScandalGroupByExec`], matching the native packed
/// multi-key fast path in `scandal::scan::group_by::multikey`.
const MAX_MULTI_GROUP_KEYS: usize = 4;

pub(super) fn try_rewrite_grouped_aggregate(
    agg: &AggregateExec,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let wrap_in_final = match *agg.mode() {
        AggregateMode::Partial => {
            if matches!(agg.properties().partitioning, Partitioning::Hash(..)) {
                return Ok(None);
            }
            false
        }
        AggregateMode::Single => true,
        AggregateMode::SinglePartitioned
        | AggregateMode::Final
        | AggregateMode::FinalPartitioned
        | AggregateMode::PartialReduce => return Ok(None),
    };

    let gby = agg.group_expr();
    let num_keys = gby.expr().len();
    if agg.properties().output_ordering().is_some()
        || gby.has_grouping_set()
        || num_keys == 0
        || num_keys > MAX_MULTI_GROUP_KEYS
        || !gby.null_expr().is_empty()
        || gby.groups().len() > 1
        || gby
            .groups()
            .first()
            .is_some_and(|flags| flags.iter().any(|&is_null| is_null))
    {
        return Ok(None);
    }

    let Some((scandal_exec, proj_exprs)) = extract_scandal_with_proj_exprs(agg.input(), None)
    else {
        return Ok(None);
    };
    let table_schema = scandal_exec.table_schema().as_ref();

    let mut key_table_exprs = Vec::with_capacity(num_keys);
    for (key_input_expr, _) in gby.expr() {
        let Some(key_table_expr) =
            inline_expr_to_table_schema(key_input_expr, proj_exprs.as_deref(), &scandal_exec)
        else {
            return Ok(None);
        };
        key_table_exprs.push(key_table_expr);
    }
    // Count only non-literal grouping keys (e.g. ClickBench Q34 `GROUP BY 1, "URL"`
    // has 1 non-literal key `"URL"` and should use the single-key type policy).
    let non_literal_keys = key_table_exprs
        .iter()
        .filter(|expr| !(expr.as_ref() as &dyn Any).is::<Literal>())
        .count();

    let mut key_vx_exprs: Vec<Expression> = Vec::with_capacity(num_keys);
    let mut key_cols: Vec<Option<FieldOrdinal>> = Vec::with_capacity(num_keys);
    let mut key_ref_cols: Vec<FieldOrdinal> = Vec::new();
    let mut key_fields: Vec<FieldRef> = Vec::with_capacity(num_keys);
    let mut key_names: Vec<String> = Vec::with_capacity(num_keys);

    for (key_idx, (key_table_expr, (_, key_name))) in
        key_table_exprs.into_iter().zip(gby.expr()).enumerate()
    {
        let Some(key_field) = agg.schema().fields().get(key_idx).cloned() else {
            return Ok(None);
        };
        let dt = key_field.data_type();
        let key_type_ok = if non_literal_keys <= 1 {
            is_supported_group_key_type(dt)
        } else {
            is_supported_multikey_group_key_type(dt)
        };
        if !key_type_ok || key_table_expr.data_type(table_schema)? != *dt {
            return Ok(None);
        }
        let Some(key_vx_expr) =
            convert_table_expr(&key_table_expr, table_schema, scandal_exec.vortex_session())?
        else {
            return Ok(None);
        };
        key_cols.push(direct_table_col(&key_table_expr, table_schema));
        key_ref_cols.extend_from_slice(&collect_table_cols(&key_table_expr, table_schema));
        key_vx_exprs.push(key_vx_expr);
        key_fields.push(key_field);
        key_names.push(key_name.clone());
    }
    key_ref_cols.sort_unstable();
    key_ref_cols.dedup();

    let Some(lowered_aggs) = try_lower_aggs_full(
        agg.aggr_expr(),
        AggOutput::Partial,
        &scandal_exec,
        proj_exprs.as_deref(),
    )?
    else {
        return Ok(None);
    };
    // Grouped execution requires reorderable partials; Decimal SumV2 is only
    // proven overflow-free across arbitrary merge orders when exact rows <= 10^10.
    let has_decimal_sum = lowered_aggs.iter().any(|agg| match agg {
        ScandalAggExpr::Sum { data_type, .. }
        | ScandalAggExpr::SumExpr { data_type, .. }
        | ScandalAggExpr::AvgPartial {
            sum_data_type: data_type,
            ..
        } => matches!(
            data_type,
            DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _)
        ),
        _ => false,
    });
    if has_decimal_sum
        && !scandal_exec
            .table()
            .plan()
            .row_domain()
            .exact_rows()
            .is_some_and(|n| n <= 10_000_000_000)
    {
        return Ok(None);
    }

    let partial_schema = if wrap_in_final {
        let mut fields: Vec<FieldRef> = Vec::with_capacity(num_keys + lowered_aggs.len() * 2);
        fields.extend(key_fields);
        for aggr_expr in agg.aggr_expr() {
            fields.extend(aggr_expr.state_fields()?);
        }
        Arc::new(Schema::new_with_metadata(
            fields,
            agg.schema().metadata().clone(),
        ))
    } else {
        agg.schema()
    };

    let expected_cols = num_keys
        + lowered_aggs
            .iter()
            .map(|s| match s {
                ScandalAggExpr::AvgPartial { .. } => 2usize,
                _ => 1usize,
            })
            .sum::<usize>();
    if partial_schema.fields().len() != expected_cols {
        return Ok(None);
    }

    let out_partitions = if wrap_in_final {
        1
    } else {
        agg.properties().partitioning.partition_count().max(1)
    };

    let group_by_exec: Arc<dyn ExecutionPlan> = Arc::new(ScandalGroupByExec::new(
        scandal_exec,
        key_vx_exprs,
        key_cols,
        Arc::from(key_ref_cols),
        lowered_aggs,
        partial_schema,
        out_partitions,
    ));

    if !wrap_in_final {
        return Ok(Some(group_by_exec));
    }

    let wrapper_exprs = key_names
        .into_iter()
        .enumerate()
        .map(|(i, name)| (Arc::new(Column::new(&name, i)) as PhysicalExprRef, name))
        .collect();
    let wrapper_gby = PhysicalGroupBy::new_single(wrapper_exprs);
    let wrapped = AggregateExec::try_new(
        AggregateMode::Final,
        wrapper_gby,
        agg.aggr_expr().to_vec(),
        vec![None; agg.aggr_expr().len()],
        group_by_exec,
        agg.input_schema(),
    )?;
    if wrapped.schema() != agg.schema() {
        return Ok(None);
    }
    Ok(Some(Arc::new(wrapped)))
}

const fn is_supported_group_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

/// Multi-key `GROUP BY` restricts to integer/temporal types so high-cardinality non-dict
/// string+int groupings stay on DataFusion's hash aggregate while integer/temporal combinations
/// use Scandal's packed multi-key fast path (`multikey.rs`).
const fn is_supported_multikey_group_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    )
}
