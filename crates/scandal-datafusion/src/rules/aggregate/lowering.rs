//! Aggregate expression lowering and scan extraction for [`super::AggregatePushdownRule`].

use std::any::Any;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{Partitioning, PhysicalExprRef, conjunction_opt};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::FieldOrdinal;

use super::super::{downcast_plan, peel_coop, supports_minmax_or_count_col};
use super::AggregateSource;
use crate::exec::{ScanEmit, ScandalAggExpr};
use crate::expr::convert_table_expr;

#[derive(Clone, Copy)]
pub(super) enum AggOutput {
    Final,
    Partial,
    Grouped,
    Streamed,
}

fn all_dynamic_filters_from_agg(scandal: &impl AggregateSource, agg: &AggregateExec) -> bool {
    let produced = agg.dynamic_expressions_produced();
    scandal.dynamic_filters().iter().all(|f| {
        produced.iter().any(|p| {
            Arc::ptr_eq(f, p)
                || (f.expression_id().is_some() && f.expression_id() == p.expression_id())
        })
    })
}

pub(super) fn extract_scandal_with_proj_exprs<T: AggregateSource>(
    plan: &Arc<dyn ExecutionPlan>,
    owner_agg: Option<&AggregateExec>,
) -> Option<(Arc<T>, Option<Vec<PhysicalExprRef>>)> {
    let mut cur = Arc::clone(plan);
    let mut composed_proj: Option<Vec<PhysicalExprRef>> = None;
    let mut rows: Option<Range<usize>> = None;
    let mut filters = Vec::new();
    loop {
        cur = peel_coop(&cur);
        if let Some(limit) = downcast_plan::<GlobalLimitExec>(&cur) {
            if !filters.is_empty() {
                return None;
            }
            let n = limit.fetch().unwrap_or(usize::MAX);
            let inner = rows.take().unwrap_or(0..n);
            let shift = |i: usize| limit.skip().saturating_add(i.min(n));
            rows = Some(shift(inner.start)..shift(inner.end));
            cur = Arc::clone(limit.input());
            continue;
        }
        if let Some(limit) = downcast_plan::<LocalLimitExec>(&cur) {
            if !filters.is_empty() {
                return None;
            }
            let n = limit.fetch();
            if limit.input().properties().partitioning.partition_count() == 1 {
                // After coalescing, a local cap limits the entire input.
                let outer = rows.take().unwrap_or(0..n);
                rows = Some(outer.start.min(n)..outer.end.min(n));
            } else if !rows.as_ref().is_some_and(|r| r.end <= n) {
                // Across partitions the cap must be redundant under a tighter global one.
                return None;
            }
            cur = Arc::clone(limit.input());
            continue;
        }
        if let Some(predicate) = downcast_plan::<FilterExec>(&cur) {
            if predicate.fetch().is_some() {
                return None;
            }
            if let Some(slots) = predicate.projection() {
                let schema = predicate.input().schema();
                let step = slots
                    .iter()
                    .map(|&i| Arc::new(Column::new(schema.field(i).name(), i)) as PhysicalExprRef)
                    .collect();
                compose_projection(&mut composed_proj, &mut filters, step)?;
            }
            filters.push(Arc::clone(predicate.predicate()));
            cur = Arc::clone(predicate.input());
            continue;
        }
        if let Some(n) = cur.fetch()
            && !cur.is::<T>()
        {
            if !cur.is::<CoalescePartitionsExec>() || !filters.is_empty() {
                return None;
            }
            let outer = rows.take().unwrap_or(0..n);
            rows = Some(outer.start.min(n)..outer.end.min(n));
        }
        let projection = if let Some(scan) = downcast_plan::<T>(&cur) {
            match scan.emit() {
                ScanEmit::Columns => {
                    let cloned: Arc<dyn Any + Send + Sync> = cur;
                    let scan = Arc::downcast::<T>(cloned).ok()?;
                    let scan = if scan.dynamic_filters().is_empty() {
                        scan
                    } else if owner_agg
                        .is_some_and(|owner| all_dynamic_filters_from_agg(&*scan, owner))
                    {
                        Arc::new(scan.without_dynamic_filters())
                    } else if scan.dynamic_filters_are_hints() {
                        // A join above the reduction still owns its filter.
                        scan
                    } else {
                        return None;
                    };
                    return Some((
                        scan.aggregate_input(rows, conjunction_opt(filters).as_ref())?,
                        composed_proj,
                    ));
                }
                ScanEmit::Project(output) => Some(output.df_projection().as_ref()),
                _ => return None,
            }
        } else {
            downcast_plan::<ProjectionExec>(&cur)
        };
        if let Some(proj) = projection {
            let mut step_exprs = Vec::with_capacity(proj.expr().len());
            for pe in proj.expr() {
                if is_volatile(&pe.expr) {
                    return None;
                }
                step_exprs.push(Arc::clone(&pe.expr));
            }
            compose_projection(&mut composed_proj, &mut filters, step_exprs)?;
            cur = Arc::clone(proj.input());
            continue;
        }
        if let Some(rep) = downcast_plan::<RepartitionExec>(&cur) {
            if matches!(rep.partitioning(), Partitioning::Hash(..)) {
                return None;
            }
            cur = Arc::clone(rep.input());
            continue;
        }
        if (downcast_plan::<CoalescePartitionsExec>(&cur).is_some()
            || cur.name() == "CoalesceBatchesExec")
            && cur.children().len() == 1
        {
            let next = Arc::clone(cur.children()[0]);
            cur = next;
            continue;
        }
        return None;
    }
}

/// Filters refer to the input of their own projection. Only substitute
/// projections below each filter as we walk down to the scan.
fn compose_projection(
    projection: &mut Option<Vec<PhysicalExprRef>>,
    filters: &mut [PhysicalExprRef],
    step: Vec<PhysicalExprRef>,
) -> Option<()> {
    for expr in filters {
        *expr = substitute_proj_expr(expr, &step)?;
    }
    *projection = Some(match projection.take() {
        None => step,
        Some(outer) => outer
            .iter()
            .map(|expr| substitute_proj_expr(expr, &step))
            .collect::<Option<_>>()?,
    });
    Some(())
}

fn substitute_proj_expr(
    expr: &PhysicalExprRef,
    mapping: &[PhysicalExprRef],
) -> Option<PhysicalExprRef> {
    let mut ok = true;
    let rewritten = Arc::clone(expr)
        .transform(|n| {
            if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                if let Some(repl) = mapping.get(col.index()) {
                    return Ok(Transformed::yes(Arc::clone(repl)));
                }
                ok = false;
            }
            Ok(Transformed::no(n))
        })
        .ok()?
        .data;
    ok.then_some(rewritten)
}

pub(super) fn inline_expr_to_table_schema(
    expr: &PhysicalExprRef,
    proj_exprs: Option<&[PhysicalExprRef]>,
    scandal_exec: &impl AggregateSource,
) -> Option<PhysicalExprRef> {
    if is_volatile(expr) {
        return None;
    }
    let after_proj = match proj_exprs {
        Some(pe) => substitute_proj_expr(expr, pe)?,
        None => Arc::clone(expr),
    };
    let projection = scandal_exec.table_slot_projection()?;
    let table_schema = scandal_exec.table_schema();
    let mut ok = true;
    let inlined = after_proj
        .transform(|n| {
            if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                let Some(&tbl_idx) = projection.get(col.index()) else {
                    ok = false;
                    return Ok(Transformed::no(n));
                };
                let Some(field) = table_schema.fields().get(tbl_idx) else {
                    ok = false;
                    return Ok(Transformed::no(n));
                };
                let repl: PhysicalExprRef = Arc::new(Column::new(field.name(), tbl_idx));
                return Ok(Transformed::yes(repl));
            }
            Ok(Transformed::no(n))
        })
        .ok()?
        .data;
    (ok && !is_volatile(&inlined)).then_some(inlined)
}

pub(super) fn collect_table_cols(
    expr: &PhysicalExprRef,
    table_schema: &Schema,
) -> Arc<[FieldOrdinal]> {
    let mut cols: Vec<FieldOrdinal> = collect_columns(expr)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldOrdinal(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();
    Arc::from(cols)
}

pub(super) fn direct_table_col(
    expr: &PhysicalExprRef,
    table_schema: &Schema,
) -> Option<FieldOrdinal> {
    let col = (expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
    (col.index() < table_schema.fields().len()).then_some(FieldOrdinal(col.index()))
}

impl ScandalAggExpr {
    /// A bottom-up rewrite has already replaced the native partial. Check
    /// the remaining consumer before removing it from the physical plan.
    pub(super) fn matches_final(&self, consumer: &AggregateFunctionExpr) -> bool {
        if consumer.is_distinct() || consumer.ignore_nulls() || !consumer.order_bys().is_empty() {
            return false;
        }
        let function = consumer.fun().inner();
        let field = consumer.field();
        let dtype = field.data_type();
        match self {
            Self::CountStar | Self::CountCol { .. } | Self::CountExpr { .. } => {
                function.is::<Count>() && dtype == &DataType::Int64
            }
            Self::Min { data_type, .. } | Self::MinExpr { data_type, .. } => {
                function.is::<Min>() && dtype == data_type
            }
            Self::Max { data_type, .. } | Self::MaxExpr { data_type, .. } => {
                function.is::<Max>() && dtype == data_type
            }
            Self::Sum { data_type, .. } | Self::SumExpr { data_type, .. } => {
                function.is::<Sum>() && dtype == data_type
            }
            Self::AvgPartial { sum_data_type, .. } => {
                function.is::<Avg>()
                    && sum_data_type == &DataType::Float64
                    && dtype == &DataType::Float64
            }
            Self::CountDistinct { .. } | Self::DistinctKey { .. } | Self::AvgSingle { .. } => false,
        }
    }
}

pub(super) fn try_lower_aggs_full(
    aggs: &[Arc<AggregateFunctionExpr>],
    output: AggOutput,
    scandal_exec: &impl AggregateSource,
    proj_exprs: Option<&[PhysicalExprRef]>,
) -> DFResult<Option<Vec<ScandalAggExpr>>> {
    let table_schema = scandal_exec.table_schema().as_ref();
    let mut out = Vec::with_capacity(aggs.len());

    let is_partial = !matches!(output, AggOutput::Final);
    let streamed = matches!(output, AggOutput::Streamed);
    for agg in aggs {
        if !agg.order_bys().is_empty() || agg.ignore_nulls() {
            return Ok(None);
        }
        let function = agg.fun().inner();
        if agg.is_distinct() {
            // The list state is a contract with DataFusion's own Count accumulator.
            // A UDAF with the same SQL name need not have the same merge semantics.
            let keyed = matches!(output, AggOutput::Grouped) && scandal_exec.distinct_keys();
            if !(streamed || keyed) || !function.is::<Count>() {
                return Ok(None);
            }
            let exprs = agg.expressions();
            let [expr] = exprs.as_slice() else {
                return Ok(None);
            };
            let Some(input) = inline_expr_to_table_schema(expr, proj_exprs, scandal_exec) else {
                return Ok(None);
            };
            let dtype = input.data_type(table_schema)?;
            if !matches!(agg.state_fields()?.as_slice(), [state]
                if matches!(state.data_type(), DataType::List(item) if item.data_type() == &dtype))
            {
                return Ok(None);
            }
            if keyed && supports_minmax_or_count_col(&dtype) {
                let Some(expr) =
                    convert_table_expr(&input, table_schema, scandal_exec.vortex_session())?
                else {
                    return Ok(None);
                };
                out.push(ScandalAggExpr::DistinctKey {
                    expr,
                    cols: collect_table_cols(&input, table_schema),
                });
            } else if streamed
                && dtype == DataType::Int64
                && let Some(col) = direct_table_col(&input, table_schema)
            {
                out.push(ScandalAggExpr::CountDistinct { col });
            } else {
                return Ok(None);
            }
            continue;
        }
        let state_or_ret = if is_partial {
            agg.state_fields()?
        } else {
            vec![agg.field()]
        };
        let exprs = agg.expressions();

        if function.is::<Count>() {
            if state_or_ret.len() != 1 || state_or_ret[0].data_type() != &DataType::Int64 {
                return Ok(None);
            }
            if exprs.is_empty() {
                out.push(ScandalAggExpr::CountStar);
                continue;
            }
            if exprs.len() != 1 {
                return Ok(None);
            }
            if let Some(lit) = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Literal>() {
                if lit.value().is_null() {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::CountStar);
                continue;
            }
            let Some(raw_table_expr) =
                inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let table_expr = unwrap_count_infallible_cast(raw_table_expr, table_schema)?;
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                let col_dt = table_schema.field(col.0).data_type();
                if !supports_minmax_or_count_col(col_dt) || (streamed && !col_dt.is_integer()) {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::CountCol { col });
                continue;
            }
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            out.push(ScandalAggExpr::CountExpr {
                expr: vx_expr,
                cols: collect_table_cols(&table_expr, table_schema),
            });
        } else if function.is::<Min>() || function.is::<Max>() {
            if exprs.len() != 1 || state_or_ret.len() != 1 {
                return Ok(None);
            }
            let ret_dt = state_or_ret[0].data_type().clone();
            if !supports_minmax_or_count_col(&ret_dt) {
                return Ok(None);
            }
            let Some(raw_table_expr) =
                inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let table_expr = unwrap_count_infallible_cast(raw_table_expr, table_schema)?;
            if table_expr.data_type(table_schema)? != ret_dt {
                return Ok(None);
            }
            let is_min = function.is::<Min>();
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                out.push(if is_min {
                    ScandalAggExpr::Min {
                        col,
                        data_type: ret_dt,
                    }
                } else {
                    ScandalAggExpr::Max {
                        col,
                        data_type: ret_dt,
                    }
                });
                continue;
            }
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            let cols = collect_table_cols(&table_expr, table_schema);
            out.push(if is_min {
                ScandalAggExpr::MinExpr {
                    expr: vx_expr,
                    cols,
                    data_type: ret_dt,
                }
            } else {
                ScandalAggExpr::MaxExpr {
                    expr: vx_expr,
                    cols,
                    data_type: ret_dt,
                }
            });
        } else if function.is::<Sum>() {
            if exprs.len() != 1 || state_or_ret.len() != 1 {
                return Ok(None);
            }
            let ret_dt = state_or_ret[0].data_type().clone();
            let Some(raw_table_expr) =
                inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let table_expr = unwrap_sum_widening_cast(raw_table_expr, &ret_dt, table_schema)?;
            let in_dt = table_expr.data_type(table_schema)?;
            if !is_supported_sum_types(&in_dt, &ret_dt) {
                return Ok(None);
            }
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                out.push(ScandalAggExpr::Sum {
                    col,
                    data_type: ret_dt,
                });
                continue;
            }
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            out.push(ScandalAggExpr::SumExpr {
                expr: vx_expr,
                cols: collect_table_cols(&table_expr, table_schema),
                data_type: ret_dt,
            });
        } else if function.is::<Avg>() {
            if exprs.len() != 1 {
                return Ok(None);
            }
            let Some(raw_table_expr) =
                inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let table_expr = unwrap_avg_f64_cast(raw_table_expr, table_schema)?;
            let in_dt = table_expr.data_type(table_schema)?;
            if !is_supported_avg_input(&in_dt) {
                return Ok(None);
            }
            let non_null = !table_expr.nullable(table_schema)?;
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            let cols = collect_table_cols(&table_expr, table_schema);
            if is_partial {
                if state_or_ret.len() != 2 || state_or_ret[0].data_type() != &DataType::UInt64 {
                    return Ok(None);
                }
                let sum_dt = state_or_ret[1].data_type();
                let sum_type_ok = match &in_dt {
                    DataType::Decimal32(_, s)
                    | DataType::Decimal64(_, s)
                    | DataType::Decimal128(_, s) => matches!(
                        sum_dt,
                        DataType::Decimal64(_, sum_s) | DataType::Decimal128(_, sum_s) | DataType::Decimal256(_, sum_s)
                            if sum_s == s
                    ),
                    _ => sum_dt == &DataType::Float64,
                };
                if !sum_type_ok {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::AvgPartial {
                    expr: vx_expr,
                    cols,
                    non_null,
                    sum_data_type: sum_dt.clone(),
                });
            } else {
                if state_or_ret.len() != 1 || state_or_ret[0].data_type() != &DataType::Float64 {
                    return Ok(None);
                }
                if matches!(
                    in_dt,
                    DataType::Decimal32(_, _)
                        | DataType::Decimal64(_, _)
                        | DataType::Decimal128(_, _)
                ) {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::AvgSingle {
                    expr: vx_expr,
                    cols,
                    non_null,
                });
            }
        } else {
            return Ok(None);
        }
    }
    // Every input is bound to the same declared table. The final merge
    // needs a compatible state for every companion in the batch.
    if streamed && !out.iter().all(ScandalAggExpr::supports_streaming_partial) {
        return Ok(None);
    }
    let has_decimal_sum = out.iter().any(|agg| match agg {
        ScandalAggExpr::Sum { data_type, .. }
        | ScandalAggExpr::SumExpr { data_type, .. }
        | ScandalAggExpr::AvgPartial {
            sum_data_type: data_type,
            ..
        } => matches!(
            data_type,
            DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        ),
        _ => false,
    });
    if has_decimal_sum && !scandal_exec.can_sum_decimal(matches!(output, AggOutput::Grouped)) {
        return Ok(None);
    }
    Ok(Some(out))
}

const fn is_supported_sum_types(in_type: &DataType, out_type: &DataType) -> bool {
    match (in_type, out_type) {
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, DataType::Int64)
        | (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            DataType::UInt64,
        )
        | (DataType::Float32 | DataType::Float64, DataType::Float64) => true,
        (DataType::Decimal32(in_p, in_s), DataType::Decimal32(out_p, out_s)) => {
            *in_s == *out_s && *out_p == if *in_p + 10 > 9 { 9 } else { *in_p + 10 }
        }
        (DataType::Decimal64(in_p, in_s), DataType::Decimal64(out_p, out_s)) => {
            *in_s == *out_s && *out_p == if *in_p + 10 > 18 { 18 } else { *in_p + 10 }
        }
        (DataType::Decimal128(in_p, in_s), DataType::Decimal128(out_p, out_s)) => {
            *in_s == *out_s && *out_p == if *in_p + 10 > 38 { 38 } else { *in_p + 10 }
        }
        _ => false,
    }
}

const fn is_supported_avg_input(dt: &DataType) -> bool {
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
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
    )
}

fn unwrap_avg_f64_cast(expr: PhysicalExprRef, schema: &Schema) -> DFResult<PhysicalExprRef> {
    if let Some(cast) = (expr.as_ref() as &dyn Any).downcast_ref::<CastExpr>()
        && *cast.cast_type() == DataType::Float64
    {
        let inner = cast.expr();
        let inner_dt = inner.data_type(schema)?;
        if matches!(
            inner_dt,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
        ) {
            return Ok(Arc::clone(inner));
        }
    }
    Ok(expr)
}

fn unwrap_sum_widening_cast(
    expr: PhysicalExprRef,
    out_type: &DataType,
    schema: &Schema,
) -> DFResult<PhysicalExprRef> {
    if let Some(cast) = (expr.as_ref() as &dyn Any).downcast_ref::<CastExpr>() {
        let inner = cast.expr();
        let inner_dt = inner.data_type(schema)?;
        let matches_sum_widening = matches!(
            (&inner_dt, cast.cast_type(), out_type),
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                DataType::Int64,
                DataType::Int64,
            ) | (
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
                DataType::UInt64,
                DataType::UInt64,
            )
        );
        if matches_sum_widening {
            return Ok(Arc::clone(inner));
        }
    }
    Ok(expr)
}

fn unwrap_count_infallible_cast(
    mut expr: PhysicalExprRef,
    schema: &Schema,
) -> DFResult<PhysicalExprRef> {
    while let Some(cast) = (expr.as_ref() as &dyn Any).downcast_ref::<CastExpr>() {
        let inner = cast.expr();
        let inner_dt = inner.data_type(schema)?;
        let target_dt = cast.cast_type();
        let infallible = inner_dt == *target_dt
            || matches!(
                (&inner_dt, target_dt),
                (
                    DataType::Int8,
                    DataType::Int16 | DataType::Int32 | DataType::Int64
                ) | (DataType::Int16, DataType::Int32 | DataType::Int64)
                    | (DataType::Int32, DataType::Int64)
                    | (
                        DataType::UInt8,
                        DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                    )
                    | (DataType::UInt16, DataType::UInt32 | DataType::UInt64)
                    | (DataType::UInt32, DataType::UInt64)
                    | (
                        DataType::UInt8,
                        DataType::Int16 | DataType::Int32 | DataType::Int64
                    )
                    | (DataType::UInt16, DataType::Int32 | DataType::Int64)
                    | (DataType::UInt32, DataType::Int64)
                    | (DataType::Float32, DataType::Float64)
            );
        if !infallible {
            break;
        }
        expr = Arc::clone(inner);
    }
    Ok(expr)
}
