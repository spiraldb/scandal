//! Grouped aggregate (`GROUP BY` / `DISTINCT`) rewriting for [`super::AggregatePushdownRule`].

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{Partitioning, PhysicalExprRef};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};

use super::lowering::{
    AggOutput, collect_table_cols, direct_table_col, extract_scandal_with_proj_exprs,
    inline_expr_to_table_schema, try_lower_aggs_full,
};
use crate::agg_exec::ScandalAggExpr;
use crate::expr::convert_table_expr;
use crate::group_by_exec::ScandalGroupByExec;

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
    if gby.has_grouping_set()
        || gby.expr().len() != 1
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

    let (key_input_expr, key_name) = &gby.expr()[0];
    let Some(key_table_expr) =
        inline_expr_to_table_schema(key_input_expr, proj_exprs.as_deref(), &scandal_exec)
    else {
        return Ok(None);
    };
    let Some(key_field) = agg.schema().fields().first().cloned() else {
        return Ok(None);
    };
    if !is_supported_group_key_type(key_field.data_type())
        || key_table_expr.data_type(table_schema)? != *key_field.data_type()
    {
        return Ok(None);
    }
    let Some(key_vx_expr) =
        convert_table_expr(&key_table_expr, table_schema, scandal_exec.vortex_session())?
    else {
        return Ok(None);
    };
    let key_col = direct_table_col(&key_table_expr, table_schema);
    let key_ref_cols = collect_table_cols(&key_table_expr, table_schema);

    let Some(lowered_aggs) = try_lower_aggs_full(
        agg.aggr_expr(),
        AggOutput::Partial,
        &scandal_exec,
        proj_exprs.as_deref(),
    )?
    else {
        return Ok(None);
    };

    let partial_schema = if wrap_in_final {
        let mut fields: Vec<FieldRef> = Vec::with_capacity(1 + lowered_aggs.len() * 2);
        fields.push(key_field);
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

    let expected_cols = 1 + lowered_aggs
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
        key_vx_expr,
        key_col,
        key_ref_cols,
        lowered_aggs,
        partial_schema,
        out_partitions,
    ));

    if wrap_in_final {
        let final_gby = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new(key_name, 0)) as PhysicalExprRef,
            key_name.clone(),
        )]);
        let final_agg = AggregateExec::try_new(
            AggregateMode::Final,
            final_gby,
            agg.aggr_expr().to_vec(),
            vec![None; agg.aggr_expr().len()],
            group_by_exec,
            agg.input_schema(),
        )?;
        Ok(Some(Arc::new(final_agg)))
    } else {
        Ok(Some(group_by_exec))
    }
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
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::BinaryView
    )
}
