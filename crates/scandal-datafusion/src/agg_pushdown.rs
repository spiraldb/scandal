//! Format-agnostic aggregate, `DISTINCT`, and dictionary `GROUP BY` pushdown rule
//! ([`AggregatePushdownRule`]) over [`ScandalExec`].

use std::any::Any;
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{Partitioning, PhysicalExprRef};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::FieldId;
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};

use crate::agg_exec::{ScandalAggExec, ScandalAggExpr};
use crate::exec::ScandalExec;
use datafusion::physical_expr::ScalarFunctionExpr;
use crate::date_trunc_agg::{DateTruncGranularity, ScandalDateTruncAggExec};
use crate::group_by_exec::ScandalGroupByExec;
use crate::optimizer::{downcast_plan, peel_coop, supports_minmax_or_count_col};

/// Rewrites ungrouped `AggregateExec` (`COUNT(*)`, `COUNT(expr)`, `MIN(expr)`, `MAX(expr)`,
/// `SUM(expr)`, `AVG(expr)`) over [`ScandalExec`] directly onto [`ScandalAggExec`], and single-key
/// `DISTINCT` / `GROUP BY` onto [`ScandalGroupByExec`].
#[derive(Debug, Default, Clone)]
pub struct AggregatePushdownRule;

impl AggregatePushdownRule {
    /// Creates a new [`AggregatePushdownRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for AggregatePushdownRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            let Some(agg_exec) = downcast_plan::<AggregateExec>(&node) else {
                return Ok(Transformed::no(node));
            };
            if agg_exec.filter_expr().iter().any(Option::is_some) || agg_exec.fetch().is_some() {
                return Ok(Transformed::no(node));
            }
            if !agg_exec.group_expr().is_empty() {
                return match try_rewrite_grouped_aggregate(agg_exec)? {
                    Some(rewritten) => Ok(Transformed::yes(rewritten)),
                    None => Ok(Transformed::no(node)),
                };
            }
            if agg_exec.aggr_expr().is_empty() {
                return Ok(Transformed::no(node));
            }

            match *agg_exec.mode() {
                // Multi-partition canonical shape:
                // `AggregateExec(Final) -> CoalescePartitionsExec -> AggregateExec(Partial) | ScandalAggExec(Partial)`
                AggregateMode::Final => {
                    let mid = peel_coop(agg_exec.input());
                    if downcast_plan::<CoalescePartitionsExec>(&mid).is_none() {
                        return Ok(Transformed::no(node));
                    }
                    let mid_children = mid.children();
                    let Some(child0) = mid_children.first().copied() else {
                        return Ok(Transformed::no(node));
                    };
                    let inner = peel_coop(child0);
                    // Case A: `AggregateExec(Partial)` was already rewritten to `ScandalAggExec(Partial)`
                    // by the bottom-up walk — collapse the outer `Final -> CoalescePartitionsExec` only
                    // when single-partition; multi-partition plans keep `Final -> Coalesce -> ScandalAggExec(Partial)`.
                    if let Some(scandal_agg) = downcast_plan::<ScandalAggExec>(&inner)
                        && scandal_agg.output_partitions() <= 1
                    {
                        let single_aggs: Vec<ScandalAggExpr> = scandal_agg
                            .aggs()
                            .iter()
                            .cloned()
                            .map(ScandalAggExpr::into_single_mode)
                            .collect();
                        let expected_cols: usize = single_aggs
                            .iter()
                            .map(|a| match a {
                                ScandalAggExpr::AvgPartial { .. } => 2,
                                _ => 1,
                            })
                            .sum();
                        if expected_cols == agg_exec.schema().fields().len() {
                            let collapsed = ScandalAggExec::new(
                                Arc::clone(scandal_agg.source()),
                                AggregateMode::Single,
                                single_aggs,
                                agg_exec.schema(),
                                1,
                            );
                            return Ok(Transformed::yes(Arc::new(collapsed)));
                        }
                    }
                    // Case B: `AggregateExec(Partial)` over `ScandalExec`.
                    if let Some(partial_agg) = downcast_plan::<AggregateExec>(&inner)
                        && *partial_agg.mode() == AggregateMode::Partial
                        && partial_agg.group_expr().is_empty()
                        && partial_agg.filter_expr().iter().all(Option::is_none)
                        && partial_agg.fetch().is_none()
                        && physical_exprs_equal_aggs(agg_exec.aggr_expr(), partial_agg.aggr_expr())
                        && let Some((scandal_exec, proj_exprs)) =
                            extract_scandal_with_proj_exprs(partial_agg.input())
                        && scandal_exec.output_partitions() <= 1
                        && let Some(lowered) = try_lower_aggs_full(
                            partial_agg.aggr_expr(),
                            false,
                            &scandal_exec,
                            proj_exprs.as_deref(),
                        )?
                    {
                        let collapsed = ScandalAggExec::new(
                            scandal_exec,
                            AggregateMode::Single,
                            lowered,
                            agg_exec.schema(),
                            1,
                        );
                        return Ok(Transformed::yes(Arc::new(collapsed)));
                    }
                    Ok(Transformed::no(node))
                }
                AggregateMode::Single
                | AggregateMode::SinglePartitioned
                | AggregateMode::Partial => {
                    let is_partial = *agg_exec.mode() == AggregateMode::Partial;
                    let Some((scandal_exec, proj_exprs)) =
                        extract_scandal_with_proj_exprs(agg_exec.input())
                    else {
                        return Ok(Transformed::no(node));
                    };
                    let Some(lowered) = try_lower_aggs_full(
                        agg_exec.aggr_expr(),
                        is_partial,
                        &scandal_exec,
                        proj_exprs.as_deref(),
                    )?
                    else {
                        return Ok(Transformed::no(node));
                    };
                    let out_parts = if is_partial {
                        agg_exec.properties().partitioning.partition_count().max(1)
                    } else {
                        1
                    };
                    let rewritten = ScandalAggExec::new(
                        scandal_exec,
                        *agg_exec.mode(),
                        lowered,
                        agg_exec.schema(),
                        out_parts,
                    );
                    Ok(Transformed::yes(Arc::new(rewritten)))
                }
                _ => Ok(Transformed::no(node)),
            }
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_aggregate_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn extract_scandal_with_proj_exprs(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, Option<Vec<PhysicalExprRef>>)> {
    let mut cur = Arc::clone(plan);
    let mut composed_proj: Option<Vec<PhysicalExprRef>> = None;
    loop {
        cur = peel_coop(&cur);
        if (cur.as_ref() as &dyn Any).is::<ScandalExec>() {
            let cloned: Arc<dyn Any + Send + Sync> = cur as Arc<dyn Any + Send + Sync>;
            let scandal = Arc::downcast::<ScandalExec>(cloned).ok()?;
            if scandal.has_deletes()
                || scandal.has_inexact_pushed_filter()
                || !scandal.dynamic_filters().is_empty()
                || scandal.limit().is_some()
            {
                return None;
            }
            return Some((scandal, composed_proj));
        }
        if let Some(proj) = downcast_plan::<ProjectionExec>(&cur) {
            let mut step_exprs = Vec::with_capacity(proj.expr().len());
            for pe in proj.expr() {
                if is_volatile(&pe.expr) {
                    return None;
                }
                step_exprs.push(Arc::clone(&pe.expr));
            }
            composed_proj = Some(match composed_proj {
                None => step_exprs,
                Some(outer) => {
                    let mut next = Vec::with_capacity(outer.len());
                    for expr in outer {
                        next.push(substitute_proj_expr(&expr, &step_exprs)?);
                    }
                    next
                }
            });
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

fn inline_expr_to_table_schema(
    expr: &PhysicalExprRef,
    proj_exprs: Option<&[PhysicalExprRef]>,
    scandal_exec: &ScandalExec,
) -> Option<PhysicalExprRef> {
    if is_volatile(expr) {
        return None;
    }
    let after_proj = match proj_exprs {
        Some(pe) => substitute_proj_expr(expr, pe)?,
        None => Arc::clone(expr),
    };
    let table_schema = scandal_exec.table_schema();
    let mut ok = true;
    let inlined = after_proj
        .transform(|n| {
            if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                let Some(&tbl_idx) = scandal_exec.projection().get(col.index()) else {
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

fn collect_table_cols(expr: &PhysicalExprRef, table_schema: &Schema) -> Arc<[FieldId]> {
    let mut cols: Vec<FieldId> = collect_columns(expr)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldId(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();
    Arc::from(cols)
}

fn direct_table_col(expr: &PhysicalExprRef, table_schema: &Schema) -> Option<FieldId> {
    let col = (expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
    (col.index() < table_schema.fields().len()).then_some(FieldId(col.index()))
}

fn physical_exprs_equal_aggs(
    final_aggs: &[Arc<AggregateFunctionExpr>],
    partial_aggs: &[Arc<AggregateFunctionExpr>],
) -> bool {
    if final_aggs.len() != partial_aggs.len() {
        return false;
    }
    final_aggs.iter().zip(partial_aggs).all(|(a, b)| {
        a.fun().name() == b.fun().name() && a.field().data_type() == b.field().data_type()
    })
}

fn try_rewrite_grouped_aggregate(agg: &AggregateExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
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
    if num_keys == 0
        || num_keys > 4
        || !gby.null_expr().is_empty()
        || gby.groups().len() > 1
        || gby
            .groups()
            .first()
            .is_some_and(|flags| flags.iter().any(|&is_null| is_null))
    {
        return Ok(None);
    }

    let Some((scandal_exec, proj_exprs)) = extract_scandal_with_proj_exprs(agg.input()) else {
        return Ok(None);
    };
    let table_schema = scandal_exec.table_schema().as_ref();

    let converter = DefaultExpressionConverter::new(scandal_exec.vortex_session().clone());
    let mut key_vx_exprs = Vec::with_capacity(num_keys);
    let mut key_cols = Vec::with_capacity(num_keys);
    let mut key_ref_cols_vec: Vec<FieldId> = Vec::new();
    let mut key_fields = Vec::with_capacity(num_keys);
    let mut key_names = Vec::with_capacity(num_keys);

    for (k_idx, (key_input_expr, key_name)) in gby.expr().iter().enumerate() {
        let Some(key_table_expr) =
            inline_expr_to_table_schema(key_input_expr, proj_exprs.as_deref(), &scandal_exec)
        else {
            return Ok(None);
        };
        let Some(key_field) = agg.schema().fields().get(k_idx).cloned() else {
            return Ok(None);
        };
        if num_keys == 1 {
            // Special fast path: `GROUP BY date_trunc('minute'|'second'|'hour'|'day', ts_col)` + `COUNT(*)`!
            if let Some(dt_plan) = try_rewrite_date_trunc_count(
                agg,
                wrap_in_final,
                &key_table_expr,
                key_name,
                &key_field,
                &scandal_exec,
                proj_exprs.as_deref(),
            )? {
                return Ok(Some(dt_plan));
            }
        }
        if !is_supported_group_key_type(key_field.data_type())
            || key_table_expr.data_type(table_schema)? != *key_field.data_type()
        {
            return Ok(None);
        }
        let Some(key_vx_expr) = converter.try_convert(&key_table_expr, table_schema)? else {
            return Ok(None);
        };
        if let Some(col) = direct_table_col(&key_table_expr, table_schema) {
            key_cols.push(col);
        }
        key_ref_cols_vec.extend_from_slice(&collect_table_cols(&key_table_expr, table_schema));
        key_vx_exprs.push(key_vx_expr);
        key_fields.push(key_field);
        key_names.push(key_name.clone());
    }
    key_cols.sort_unstable();
    key_cols.dedup();
    key_ref_cols_vec.sort_unstable();
    key_ref_cols_vec.dedup();
    let key_ref_cols: Arc<[FieldId]> = Arc::from(key_ref_cols_vec);

    let Some(lowered_aggs) =
        try_lower_aggs_full(agg.aggr_expr(), true, &scandal_exec, proj_exprs.as_deref())?
    else {
        return Ok(None);
    };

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
        key_ref_cols,
        lowered_aggs,
        partial_schema,
        out_partitions,
    ));

    if wrap_in_final {
        let final_gby = PhysicalGroupBy::new_single(
            key_names
                .iter()
                .enumerate()
                .map(|(idx, name)| {
                    (
                        Arc::new(Column::new(name, idx)) as PhysicalExprRef,
                        name.clone(),
                    )
                })
                .collect(),
        );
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

fn try_lower_aggs_full(
    aggs: &[Arc<AggregateFunctionExpr>],
    is_partial: bool,
    scandal_exec: &ScandalExec,
    proj_exprs: Option<&[PhysicalExprRef]>,
) -> DFResult<Option<Vec<ScandalAggExpr>>> {
    let table_schema = scandal_exec.table_schema().as_ref();
    let converter = DefaultExpressionConverter::new(scandal_exec.vortex_session().clone());
    let mut out = Vec::with_capacity(aggs.len());

    for agg in aggs {
        if agg.is_distinct() || !agg.order_bys().is_empty() || agg.ignore_nulls() {
            return Ok(None);
        }
        let fn_name = agg.fun().name();
        let state_or_ret = if is_partial {
            agg.state_fields()?
        } else {
            vec![agg.field()]
        };
        let exprs = agg.expressions();

        if fn_name.eq_ignore_ascii_case("count") {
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
            let Some(table_expr) = inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                let col_dt = table_schema.field(col.0).data_type();
                if !supports_minmax_or_count_col(col_dt) {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::CountCol { col });
                continue;
            }
            let Some(vx_expr) = converter.try_convert(&table_expr, table_schema)? else {
                return Ok(None);
            };
            out.push(ScandalAggExpr::CountExpr {
                expr: vx_expr,
                cols: collect_table_cols(&table_expr, table_schema),
            });
        } else if fn_name.eq_ignore_ascii_case("min") || fn_name.eq_ignore_ascii_case("max") {
            if exprs.len() != 1 || state_or_ret.len() != 1 {
                return Ok(None);
            }
            let ret_dt = state_or_ret[0].data_type().clone();
            if !supports_minmax_or_count_col(&ret_dt) {
                return Ok(None);
            }
            let Some(table_expr) = inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            if table_expr.data_type(table_schema)? != ret_dt {
                return Ok(None);
            }
            let is_min = fn_name.eq_ignore_ascii_case("min");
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
            let Some(vx_expr) = converter.try_convert(&table_expr, table_schema)? else {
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
        } else if fn_name.eq_ignore_ascii_case("sum") {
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
            let Some(vx_expr) = converter.try_convert(&table_expr, table_schema)? else {
                return Ok(None);
            };
            out.push(ScandalAggExpr::SumExpr {
                expr: vx_expr,
                cols: collect_table_cols(&table_expr, table_schema),
                data_type: ret_dt,
            });
        } else if fn_name.eq_ignore_ascii_case("avg") {
            if exprs.len() != 1 {
                return Ok(None);
            }
            let Some(raw_table_expr) =
                inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let table_expr = unwrap_avg_widening_cast(raw_table_expr, table_schema)?;
            let in_dt = table_expr.data_type(table_schema)?;
            if !is_supported_avg_input(&in_dt) {
                return Ok(None);
            }
            let non_null = !table_expr.nullable(table_schema)?;
            let Some(vx_expr) = converter.try_convert(&table_expr, table_schema)? else {
                return Ok(None);
            };
            let col = direct_table_col(&table_expr, table_schema);
            let cols = collect_table_cols(&table_expr, table_schema);
            if is_partial {
                if state_or_ret.len() != 2
                    || state_or_ret[0].data_type() != &DataType::UInt64
                    || state_or_ret[1].data_type() != &DataType::Float64
                {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::AvgPartial {
                    expr: vx_expr,
                    col,
                    cols,
                    non_null,
                });
            } else {
                if state_or_ret.len() != 1 || state_or_ret[0].data_type() != &DataType::Float64 {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::AvgSingle {
                    expr: vx_expr,
                    col,
                    cols,
                    non_null,
                });
            }
        } else {
            return Ok(None);
        }
    }
    Ok(Some(out))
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

const fn is_supported_sum_types(in_type: &DataType, out_type: &DataType) -> bool {
    matches!(
        (in_type, out_type),
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            DataType::Int64,
        ) | (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            DataType::UInt64,
        ) | (DataType::Float32 | DataType::Float64, DataType::Float64)
    )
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
    )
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

fn unwrap_avg_widening_cast(expr: PhysicalExprRef, schema: &Schema) -> DFResult<PhysicalExprRef> {
    if let Some(cast) = (expr.as_ref() as &dyn Any).downcast_ref::<CastExpr>()
        && cast.cast_type() == &DataType::Float64
    {
        let inner = cast.expr();
        let inner_dt = inner.data_type(schema)?;
        if matches!(
            inner_dt,
            DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16
        ) {
            return Ok(Arc::clone(inner));
        }
    }
    Ok(expr)
}


fn try_rewrite_date_trunc_count(
    agg: &AggregateExec,
    wrap_in_final: bool,
    key_table_expr: &PhysicalExprRef,
    key_name: &String,
    key_field: &FieldRef,
    scandal_exec: &Arc<ScandalExec>,
    proj_exprs: Option<&[PhysicalExprRef]>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(sf) = (key_table_expr.as_ref() as &dyn Any).downcast_ref::<ScalarFunctionExpr>() else {
        return Ok(None);
    };
    if !sf.name().eq_ignore_ascii_case("date_trunc") || sf.args().len() != 2 {
        return Ok(None);
    }
    let Some(gran_lit) = (sf.args()[0].as_ref() as &dyn Any).downcast_ref::<Literal>() else {
        return Ok(None);
    };
    let Some(Some(gran_str)) = gran_lit.value().try_as_str() else {
        return Ok(None);
    };
    let Some(granularity) = DateTruncGranularity::parse(gran_str) else {
        return Ok(None);
    };
    let table_schema = scandal_exec.table_schema().as_ref();
    let Some(ts_col) = direct_table_col(&sf.args()[1], table_schema) else {
        return Ok(None);
    };
    let DataType::Timestamp(ts_unit, ts_tz) = key_field.data_type() else {
        return Ok(None);
    };
    if table_schema.field(ts_col.0).data_type() != key_field.data_type() {
        return Ok(None);
    }
    let Some(lowered_aggs) =
        try_lower_aggs_full(agg.aggr_expr(), true, scandal_exec, proj_exprs)?
    else {
        return Ok(None);
    };
    if lowered_aggs.len() != 1 || !matches!(lowered_aggs[0], ScandalAggExpr::CountStar) {
        return Ok(None);
    }

    let partial_schema = if wrap_in_final {
        let mut fields: Vec<FieldRef> = Vec::with_capacity(2);
        fields.push(Arc::clone(key_field));
        fields.extend(agg.aggr_expr()[0].state_fields()?);
        Arc::new(Schema::new_with_metadata(
            fields,
            agg.schema().metadata().clone(),
        ))
    } else {
        agg.schema()
    };
    if partial_schema.fields().len() != 2 {
        return Ok(None);
    }
    let out_partitions = if wrap_in_final {
        1
    } else {
        agg.properties().partitioning.partition_count().max(1)
    };
    let exec: Arc<dyn ExecutionPlan> = Arc::new(ScandalDateTruncAggExec::new(
        Arc::clone(scandal_exec),
        ts_col,
        granularity,
        *ts_unit,
        ts_tz.clone(),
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
            exec,
            agg.input_schema(),
        )?;
        Ok(Some(Arc::new(final_agg)))
    } else {
        Ok(Some(exec))
    }
}
