// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Zero-I/O zone/file-statistic aggregate pushdown (`VortexAggregateExec`) and compressed
//! streaming partial `GROUP BY` / `DISTINCT` pushdown (`VortexGroupByExec`) for Scan v3.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use crate::provider::object_identity_from_meta;
use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::UInt64Array;
use arrow_schema::DataType;
use arrow_schema::FieldRef;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::Transformed;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_execution::SendableRecordBatchStream;
use datafusion_execution::TaskContext;
use datafusion_physical_expr::DynamicFilterTracking;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::CastExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::expressions::Literal;
use datafusion_physical_expr::split_conjunction;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::DisplayAs;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::Partitioning;
use datafusion_physical_plan::PlanProperties;
use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::aggregates::AggregateMode;
use datafusion_physical_plan::aggregates::PhysicalGroupBy;
use datafusion_physical_plan::execution_plan::Boundedness;
use datafusion_physical_plan::execution_plan::EmissionType;
use datafusion_physical_plan::metrics::Count as DFCount;
use datafusion_physical_plan::metrics::MetricBuilder;
use datafusion_physical_plan::metrics::MetricCategory;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream;
use object_store::path::Path as ObjectPath;
use scandal::compile::Blueprint;
use scandal::plan::AggRequest;
use scandal::plan::Emit;
use scandal::plan::Plan;
use scandal::scan::DriveStep;
use scandal::scan::OrderMode;
use scandal::scan::Scan;
use scandal::scan::ScanAggState;
use scandal::scan::Worker;
use scandal::scan::WorkerExecutor;
use scandal_vortex::SelectionDeletes;
use scandal_vortex::SharedIoPoller;
use scandal_vortex::VortexFileZoneSource;
use scandal_vortex::VortexQueryPlan;
use vortex::aggregate_fn::AggregateFnVTableExt;
use vortex::aggregate_fn::NumericalAggregateOpts;
use vortex::aggregate_fn::fns::count::Count;
use vortex::aggregate_fn::fns::max::Max;
use vortex::aggregate_fn::fns::min::Min;
use vortex::aggregate_fn::fns::sum_v2::SumV2;
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::builtins::ArrayBuiltins;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;
use vortex_arrow::ExecuteArrowExt;
use vortex_utils::aliases::hash_map::HashMap;

use super::extract_v3_vortex_source;
use super::open_vortex_file_for_opt;
use super::resolve_store_and_caches;
use datafusion_datasource::file::FileSource as _;
use vortex_datafusion::_scan_engine::CacheScope;
use vortex_datafusion::_scan_engine::FilePruner;
use vortex_datafusion::_scan_engine::StoreCaches;
use vortex_datafusion::_scan_engine::VortexReaderFactory;
use vortex_datafusion::_scan_engine::shared_segment_source;
use vortex_datafusion::_scan_engine::split_aligned_row_range;
use vortex_datafusion::VortexAccessPlan;

use super::scan_v3::SharedV3FileIo;
use super::source::ScandalVortexSource;
use super::source::V3StoreCaches;
use super::source::natural_splits_for_v3_file;
use super::source::shared_scan_v3_file_io;
use super::source::shared_scan_v3_state;

/// Physical optimizer rule rewriting ungrouped `AggregateExec -> [ProjectionExec] -> DataSourceExec`
/// over a Scan v3 [`ScandalVortexSource`] into [`VortexAggregateExec`] backed by `Emit::Aggregate`.
#[derive(Debug, Default)]
pub struct VortexAggregatePushdownRule;

impl PhysicalOptimizerRule for VortexAggregatePushdownRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| match try_rewrite_aggregate(&node)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(node)),
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "VortexAggregatePushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug)]
enum PushedAggSpec {
    CountStar,
    CountExpr(Expression),
    Min {
        expr: Expression,
        out_type: DataType,
    },
    Max {
        expr: Expression,
        out_type: DataType,
    },
    Sum {
        expr: Expression,
        out_type: DataType,
    },
    /// `AggregateMode::Partial` state for `AVG`: emits 2 columns (`count: UInt64`, `sum: Float64`).
    AvgPartial {
        expr: Expression,
        non_null: bool,
    },
    /// `AggregateMode::Single` / `SinglePartitioned` result for `AVG`: emits 1 column (`Float64`).
    AvgFinal {
        expr: Expression,
        non_null: bool,
    },
}

fn try_rewrite_aggregate(
    node: &Arc<dyn ExecutionPlan>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(agg) = node.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    if !agg.group_expr().is_empty() {
        return try_rewrite_grouped_aggregate(agg);
    }
    if agg.aggr_expr().is_empty() {
        return Ok(None);
    }
    let is_partial = match agg.mode() {
        AggregateMode::Partial => true,
        AggregateMode::Single | AggregateMode::SinglePartitioned => false,
        AggregateMode::Final | AggregateMode::FinalPartitioned | AggregateMode::PartialReduce => {
            return Ok(None);
        }
    };
    if agg.filter_expr().iter().any(Option::is_some) || agg.fetch().is_some() {
        return Ok(None);
    }

    let Some(scan_ctx) = extract_scan_input_and_filters(agg)? else {
        return Ok(None);
    };
    let ScanInputContext {
        proj_opt,
        fsc,
        vx,
        filter_vx_exprs,
    } = scan_ctx;
    let file_schema = vx.inner().table_schema().file_schema();
    let Some(specs) = parse_pushed_agg_specs(agg, is_partial, file_schema, proj_opt, &vx)? else {
        return Ok(None);
    };

    // For unfiltered queries where `FileGroupPartitioner` statically byte-range split a single file
    // across partitions, collapse full-file splits back into unsplit whole files so `VortexFileZoneSource`
    // can answer from 0-I/O file statistics!
    let file_groups = if filter_vx_exprs.is_empty() {
        collapse_full_file_splits(&fsc.file_groups)
    } else {
        fsc.file_groups.clone()
    };

    let output_schema = agg.schema();
    let num_partitions = if is_partial {
        file_groups.len().max(1)
    } else {
        1
    };
    let final_groups = if !is_partial && file_groups.len() > 1 {
        let all_files: Vec<PartitionedFile> = file_groups
            .into_iter()
            .flat_map(|g| g.into_inner())
            .collect();
        vec![FileGroup::new(all_files)]
    } else if file_groups.is_empty() {
        vec![FileGroup::new(Vec::new())]
    } else {
        file_groups
    };

    let properties = Arc::new(PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(&output_schema)),
        Partitioning::UnknownPartitioning(num_partitions),
        EmissionType::Final,
        Boundedness::Bounded,
    ));

    Ok(Some(Arc::new(VortexAggregateExec {
        schema: output_schema,
        properties,
        source: vx,
        object_store_url: fsc.object_store_url.clone(),
        file_groups: final_groups,
        specs,
        filter_exprs: filter_vx_exprs,
    })))
}

fn try_rewrite_grouped_aggregate(agg: &AggregateExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let wrap_in_final = match agg.mode() {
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
    if agg.filter_expr().iter().any(Option::is_some) || agg.fetch().is_some() {
        return Ok(None);
    }

    let gby = agg.group_expr();
    if gby.expr().len() != 1
        || !gby.null_expr().is_empty()
        || gby.groups().len() > 1
        || gby
            .groups()
            .first()
            .is_some_and(|flags| flags.iter().any(|&is_null| is_null))
    {
        return Ok(None);
    }

    let Some(scan_ctx) = extract_scan_input_and_filters(agg)? else {
        return Ok(None);
    };
    let ScanInputContext {
        proj_opt,
        fsc,
        vx,
        filter_vx_exprs,
    } = scan_ctx;
    let file_schema = vx.inner().table_schema().file_schema();

    let (key_input_expr, key_name) = &gby.expr()[0];
    let Some(key_file_expr) = inline_expr_to_file_schema(key_input_expr, proj_opt, &vx)? else {
        return Ok(None);
    };
    let Some(key_field) = agg.schema().fields().first().cloned() else {
        return Ok(None);
    };
    if !is_supported_group_key_type(key_field.data_type())
        || key_file_expr.data_type(file_schema)? != *key_field.data_type()
    {
        return Ok(None);
    }
    let Some(key_vx_expr) = vx
        .inner()
        .expression_converter()
        .try_convert(&key_file_expr, file_schema)?
    else {
        return Ok(None);
    };

    let Some(specs) = parse_pushed_agg_specs(agg, true, file_schema, proj_opt, &vx)? else {
        return Ok(None);
    };

    let partial_schema = if wrap_in_final {
        let mut fields: Vec<FieldRef> = Vec::with_capacity(1 + specs.len() * 2);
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

    let expected_cols = 1 + specs
        .iter()
        .map(|s| match s {
            PushedAggSpec::AvgPartial { .. } => 2usize,
            _ => 1usize,
        })
        .sum::<usize>();
    if partial_schema.fields().len() != expected_cols {
        return Ok(None);
    }

    // For unfiltered `DISTINCT` (`specs.is_empty()`), collapse full-file byte-range splits so
    // whole-file `DictLayout` chunks hit the 0-codes `all_values_referenced` fast path once.
    let file_groups = if filter_vx_exprs.is_empty() && specs.is_empty() {
        collapse_full_file_splits(&fsc.file_groups)
    } else {
        fsc.file_groups.clone()
    };
    let final_groups = if wrap_in_final && file_groups.len() > 1 {
        let all_files: Vec<PartitionedFile> = file_groups
            .into_iter()
            .flat_map(|g| g.into_inner())
            .collect();
        vec![FileGroup::new(all_files)]
    } else if file_groups.is_empty() {
        vec![FileGroup::new(Vec::new())]
    } else {
        file_groups
    };
    let num_partitions = final_groups.len().max(1);

    let properties = Arc::new(PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(&partial_schema)),
        Partitioning::UnknownPartitioning(num_partitions),
        EmissionType::Incremental,
        Boundedness::Bounded,
    ));

    let group_by_exec: Arc<dyn ExecutionPlan> = Arc::new(VortexGroupByExec {
        schema: Arc::clone(&partial_schema),
        properties,
        source: vx,
        object_store_url: fsc.object_store_url.clone(),
        file_groups: final_groups,
        key_expr: key_vx_expr,
        specs,
        filter_exprs: filter_vx_exprs,
    });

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

struct ScanInputContext<'a> {
    proj_opt: Option<&'a ProjectionExec>,
    fsc: &'a FileScanConfig,
    vx: ScandalVortexSource,
    filter_vx_exprs: Vec<Expression>,
}

fn peel_round_robin_repartition(mut plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    while let Some(rep) = plan.downcast_ref::<RepartitionExec>()
        && matches!(rep.partitioning(), Partitioning::RoundRobinBatch(_))
    {
        plan = rep.input();
    }
    plan
}

fn extract_scan_input_and_filters(agg: &AggregateExec) -> DFResult<Option<ScanInputContext<'_>>> {
    let input = peel_round_robin_repartition(agg.input());
    let (proj_opt, ds_node) = if let Some(proj) = input.downcast_ref::<ProjectionExec>() {
        (Some(proj), peel_round_robin_repartition(proj.input()))
    } else {
        (None, input)
    };
    let Some((fsc, vx)) = extract_v3_vortex_source(ds_node) else {
        return Ok(None);
    };
    let vx = vx.into_owned();
    if !vx.inner().table_schema().table_partition_cols().is_empty() || fsc.limit.is_some() {
        return Ok(None);
    }
    if fsc
        .file_groups
        .iter()
        .flat_map(|g| g.iter())
        .any(|f| f.extensions.get::<VortexAccessPlan>().is_some())
    {
        return Ok(None);
    }

    let file_schema = vx.inner().table_schema().file_schema();
    let filter_vx_exprs = match (vx.inner().full_predicate(), vx.inner().vortex_predicate()) {
        (None, None) => Vec::new(),
        (Some(full), Some(vortex_pred)) => {
            let full_conj = split_conjunction(full);
            let vx_conj = split_conjunction(vortex_pred);
            if full_conj.len() != vx_conj.len() {
                return Ok(None);
            }
            let mut converted = Vec::with_capacity(vx_conj.len());
            for c in vx_conj {
                if DynamicFilterTracking::classify(c).contains_dynamic_filter() {
                    return Ok(None);
                }
                let Some(expr) = vx
                    .inner()
                    .expression_converter()
                    .try_convert(c, file_schema)?
                else {
                    return Ok(None);
                };
                converted.push(expr);
            }
            converted
        }
        _ => return Ok(None),
    };
    Ok(Some(ScanInputContext {
        proj_opt,
        fsc,
        vx,
        filter_vx_exprs,
    }))
}

fn inline_expr_to_file_schema(
    expr: &PhysicalExprRef,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<PhysicalExprRef>> {
    let after_proj = if let Some(proj) = proj_opt {
        let proj_exprs = proj.expr();
        let mut ok = true;
        let rewritten = Arc::clone(expr)
            .transform(|n| {
                if let Some(col) = n.downcast_ref::<Column>() {
                    if let Some(p) = proj_exprs.get(col.index()) {
                        return Ok(Transformed::yes(Arc::clone(&p.expr)));
                    }
                    ok = false;
                }
                Ok(Transformed::no(n))
            })?
            .data;
        if !ok {
            return Ok(None);
        }
        rewritten
    } else {
        Arc::clone(expr)
    };

    let src_proj = vx.inner().projection_exprs();
    let mut ok = true;
    let inlined = after_proj
        .transform(|n| {
            if let Some(col) = n.downcast_ref::<Column>() {
                if let Some(p) = src_proj.as_ref().get(col.index()) {
                    return Ok(Transformed::yes(Arc::clone(&p.expr)));
                }
                ok = false;
            }
            Ok(Transformed::no(n))
        })?
        .data;
    Ok(ok.then_some(inlined))
}

fn parse_pushed_agg_specs(
    agg: &AggregateExec,
    is_partial: bool,
    file_schema: &Schema,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<Vec<PushedAggSpec>>> {
    let mut specs = Vec::with_capacity(agg.aggr_expr().len());
    for aggr_expr in agg.aggr_expr() {
        if aggr_expr.is_distinct() || !aggr_expr.order_bys().is_empty() || aggr_expr.ignore_nulls()
        {
            return Ok(None);
        }
        let args = aggr_expr.expressions();
        if args.len() != 1 {
            return Ok(None);
        }
        let state_or_ret_fields = if is_partial {
            aggr_expr.state_fields()?
        } else {
            vec![aggr_expr.field()]
        };
        let fn_name = aggr_expr.fun().name();
        let Some(spec) = parse_one_agg_spec(
            fn_name,
            &args[0],
            &state_or_ret_fields,
            is_partial,
            file_schema,
            proj_opt,
            vx,
        )?
        else {
            return Ok(None);
        };
        specs.push(spec);
    }
    Ok(Some(specs))
}

fn parse_one_agg_spec(
    fn_name: &str,
    arg: &PhysicalExprRef,
    fields: &[FieldRef],
    is_partial: bool,
    file_schema: &Schema,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<PushedAggSpec>> {
    match fn_name {
        "count" => parse_count_spec(arg, fields, file_schema, proj_opt, vx),
        "min" | "max" => {
            parse_minmax_spec(fn_name == "min", arg, fields, file_schema, proj_opt, vx)
        }
        "sum" => parse_sum_spec(arg, fields, file_schema, proj_opt, vx),
        "avg" => parse_avg_spec(arg, fields, is_partial, file_schema, proj_opt, vx),
        _ => Ok(None),
    }
}

fn parse_count_spec(
    arg: &PhysicalExprRef,
    fields: &[FieldRef],
    file_schema: &Schema,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<PushedAggSpec>> {
    if fields.len() != 1 || fields[0].data_type() != &DataType::Int64 {
        return Ok(None);
    }
    if let Some(lit) = arg.downcast_ref::<Literal>()
        && !lit.value().is_null()
    {
        return Ok(Some(PushedAggSpec::CountStar));
    }
    let Some(file_expr) = inline_expr_to_file_schema(arg, proj_opt, vx)? else {
        return Ok(None);
    };
    if !file_expr.nullable(file_schema)? {
        return Ok(Some(PushedAggSpec::CountStar));
    }
    let Some(vx_expr) = vx
        .inner()
        .expression_converter()
        .try_convert(&file_expr, file_schema)?
    else {
        return Ok(None);
    };
    Ok(Some(PushedAggSpec::CountExpr(vx_expr)))
}

fn parse_minmax_spec(
    is_min: bool,
    arg: &PhysicalExprRef,
    fields: &[FieldRef],
    file_schema: &Schema,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<PushedAggSpec>> {
    if fields.len() != 1 {
        return Ok(None);
    }
    let out_type = fields[0].data_type().clone();
    if !is_supported_minmax_type(&out_type) {
        return Ok(None);
    }
    let Some(file_expr) = inline_expr_to_file_schema(arg, proj_opt, vx)? else {
        return Ok(None);
    };
    if file_expr.data_type(file_schema)? != out_type {
        return Ok(None);
    }
    let Some(vx_expr) = vx
        .inner()
        .expression_converter()
        .try_convert(&file_expr, file_schema)?
    else {
        return Ok(None);
    };
    Ok(Some(if is_min {
        PushedAggSpec::Min {
            expr: vx_expr,
            out_type,
        }
    } else {
        PushedAggSpec::Max {
            expr: vx_expr,
            out_type,
        }
    }))
}

fn parse_sum_spec(
    arg: &PhysicalExprRef,
    fields: &[FieldRef],
    file_schema: &Schema,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<PushedAggSpec>> {
    if fields.len() != 1 {
        return Ok(None);
    }
    let out_type = fields[0].data_type().clone();
    let Some(raw_file_expr) = inline_expr_to_file_schema(arg, proj_opt, vx)? else {
        return Ok(None);
    };
    let file_expr = unwrap_sum_widening_cast(raw_file_expr, &out_type, file_schema)?;
    let in_type = file_expr.data_type(file_schema)?;
    if !is_supported_sum_types(&in_type, &out_type) {
        return Ok(None);
    }
    let Some(vx_expr) = vx
        .inner()
        .expression_converter()
        .try_convert(&file_expr, file_schema)?
    else {
        return Ok(None);
    };
    Ok(Some(PushedAggSpec::Sum {
        expr: vx_expr,
        out_type,
    }))
}

fn parse_avg_spec(
    arg: &PhysicalExprRef,
    fields: &[FieldRef],
    is_partial: bool,
    file_schema: &Schema,
    proj_opt: Option<&ProjectionExec>,
    vx: &ScandalVortexSource,
) -> DFResult<Option<PushedAggSpec>> {
    let Some(raw_file_expr) = inline_expr_to_file_schema(arg, proj_opt, vx)? else {
        return Ok(None);
    };
    let file_expr = unwrap_avg_widening_cast(raw_file_expr, file_schema)?;
    let in_type = file_expr.data_type(file_schema)?;
    if !is_supported_avg_input(&in_type) {
        return Ok(None);
    }
    let non_null = !file_expr.nullable(file_schema)?;
    let Some(vx_expr) = vx
        .inner()
        .expression_converter()
        .try_convert(&file_expr, file_schema)?
    else {
        return Ok(None);
    };
    if is_partial {
        if fields.len() != 2
            || fields[0].data_type() != &DataType::UInt64
            || fields[1].data_type() != &DataType::Float64
        {
            return Ok(None);
        }
        Ok(Some(PushedAggSpec::AvgPartial {
            expr: vx_expr,
            non_null,
        }))
    } else {
        if fields.len() != 1 || fields[0].data_type() != &DataType::Float64 {
            return Ok(None);
        }
        Ok(Some(PushedAggSpec::AvgFinal {
            expr: vx_expr,
            non_null,
        }))
    }
}

fn is_supported_group_key_type(dt: &DataType) -> bool {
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

fn is_supported_minmax_type(dt: &DataType) -> bool {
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
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::Utf8View
    )
}

fn is_supported_sum_types(in_type: &DataType, out_type: &DataType) -> bool {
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

fn unwrap_sum_widening_cast(
    expr: PhysicalExprRef,
    out_type: &DataType,
    schema: &Schema,
) -> DFResult<PhysicalExprRef> {
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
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
    if let Some(cast) = expr.downcast_ref::<CastExpr>()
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

fn is_supported_avg_input(dt: &DataType) -> bool {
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

/// Collapses full-file byte-range splits back into unsplit whole `PartitionedFile` entries so
/// unfiltered metadata-only aggregates can answer directly from file-level `FileStatistics`.
fn collapse_full_file_splits(groups: &[FileGroup]) -> Vec<FileGroup> {
    let mut has_any_range = false;
    for g in groups {
        for f in g.iter() {
            if f.range.is_some() {
                has_any_range = true;
                break;
            }
        }
    }
    if !has_any_range {
        return groups.to_vec();
    }

    // Track byte ranges per unique file location.
    let mut per_file: HashMap<ObjectPath, (PartitionedFile, Vec<(i64, i64)>)> = HashMap::new();

    for g in groups {
        for f in g.iter() {
            let entry = per_file
                .entry(f.object_meta.location.clone())
                .or_insert_with(|| (f.clone(), Vec::new()));
            if let Some(r) = &f.range {
                entry.1.push((r.start, r.end));
            }
        }
    }

    let mut collapsed_files = Vec::with_capacity(per_file.len());
    for (_, (mut file, mut ranges)) in per_file {
        if ranges.is_empty() {
            collapsed_files.push(file);
            continue;
        }
        ranges.sort_unstable_by_key(|&(s, e)| (s, e));
        let mut cursor = 0i64;
        let mut tiles = true;
        for (s, e) in ranges {
            if s != cursor {
                tiles = false;
                break;
            }
            cursor = e;
        }
        if tiles && u64::try_from(cursor).ok() == Some(file.object_meta.size) {
            file.range = None;
            collapsed_files.push(file);
        } else {
            // Partial file slice — keep original groups intact.
            return groups.to_vec();
        }
    }

    let n = groups.len().min(collapsed_files.len()).max(1);
    let mut out: Vec<Vec<PartitionedFile>> = (0..n).map(|_| Vec::new()).collect();
    for (idx, file) in collapsed_files.into_iter().enumerate() {
        out[idx % n].push(file);
    }
    out.into_iter().map(FileGroup::new).collect()
}

struct VortexAggregateExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    source: ScandalVortexSource,
    object_store_url: datafusion_execution::object_store::ObjectStoreUrl,
    file_groups: Vec<FileGroup>,
    specs: Vec<PushedAggSpec>,
    filter_exprs: Vec<Expression>,
}

impl fmt::Debug for VortexAggregateExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexAggregateExec")
            .field("specs", &self.specs)
            .field("partitions", &self.file_groups.len())
            .finish()
    }
}

impl DisplayAs for VortexAggregateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "VortexAggregateExec: aggregates=[{}], partitions={}",
            self.specs.len(),
            self.file_groups.len()
        )
    }
}

impl ExecutionPlan for VortexAggregateExec {
    fn name(&self) -> &str {
        "VortexAggregateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(exec_datafusion_err!(
                "VortexAggregateExec expects 0 children"
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let files = self
            .file_groups
            .get(partition)
            .map(|g| g.files().to_vec())
            .unwrap_or_default();
        let source = self.source.clone();
        let object_store_url = self.object_store_url.clone();
        let specs = self.specs.clone();
        let filter_exprs = self.filter_exprs.clone();
        let schema = Arc::clone(&self.schema);

        let fut = async move {
            let batch = execute_partition_aggregates(
                &source,
                &object_store_url,
                &files,
                &specs,
                &filter_exprs,
                &schema,
                partition,
                &context,
            )
            .await?;
            Ok(batch)
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream::once(fut),
        )))
    }
}

#[expect(clippy::too_many_arguments)]
async fn execute_partition_aggregates(
    source: &ScandalVortexSource,
    object_store_url: &datafusion_execution::object_store::ObjectStoreUrl,
    files: &[PartitionedFile],
    specs: &[PushedAggSpec],
    filter_exprs: &[Expression],
    output_schema: &SchemaRef,
    partition: usize,
    context: &Arc<TaskContext>,
) -> DFResult<RecordBatch> {
    let (reader_factory, cache_scope, caches, v3_caches) =
        resolve_store_and_caches(source, object_store_url, context)?;
    let unified_file_schema = Arc::clone(source.inner().table_schema().file_schema());
    let predicate_creation_errors = MetricBuilder::new(source.inner().df_metrics())
        .with_category(MetricCategory::Rows)
        .global_counter("num_predicate_creation_errors");

    let mut combined_state: Option<ScanAggState> = None;

    for file in files {
        if let Some(predicate) = source.inner().full_predicate()
            && let Some(mut pruner) = FilePruner::try_new(
                Arc::clone(predicate),
                &unified_file_schema,
                file,
                predicate_creation_errors.clone(),
                None,
            )
            && pruner.should_prune_initial().await?
        {
            continue;
        }

        let (vxf, reader) =
            open_vortex_file_for_opt(source, &reader_factory, &cache_scope, file, partition)
                .await?;
        let file_dtype = vxf.dtype();

        let agg_requests = build_agg_requests(specs, file_dtype)?;
        let native_filter = and_collect(filter_exprs.iter().cloned())
            .map(|f| f.bind(file_dtype)?.optimize_recursive())
            .transpose()
            .map_err(|e| exec_datafusion_err!("Failed to bind aggregate filter: {e}"))?;

        let blueprint = Arc::new(Blueprint::compile_emit_with_session(
            native_filter,
            Emit::Aggregate(agg_requests.clone()),
            vxf.session(),
        ));
        let query_plan = VortexQueryPlan::from_blueprint(Arc::clone(&blueprint), file_dtype);

        let shared_state = shared_scan_v3_state(&v3_caches.scan_v3_states, &file.object_meta);
        let row_range = if let Some(range) = &file.range
            && (range.start != 0 || u64::try_from(range.end).ok() != Some(file.object_meta.size))
        {
            let bytes = Range {
                start: u64::try_from(range.start)
                    .map_err(|_| exec_datafusion_err!("Negative file range start"))?,
                end: u64::try_from(range.end)
                    .map_err(|_| exec_datafusion_err!("Negative file range end"))?,
            };
            let splits = natural_splits_for_v3_file(
                caches.natural_splits().as_ref(),
                &file.object_meta,
                vxf.footer().layout(),
                query_plan.split_cols(),
                &shared_state,
            )?;
            let Some(rows) = split_aligned_row_range(bytes, splits.as_ref()) else {
                continue;
            };
            Some(rows)
        } else {
            None
        };

        let file_io = shared_scan_v3_file_io(
            &v3_caches.scan_v3_ios,
            vxf.session(),
            &file.object_meta,
            reader,
            v3_caches.latency_profile,
        );
        let segment_source = shared_segment_source(
            caches.segment_sources(),
            &file.object_meta,
            vxf.scan_file().segments,
        );
        let canonical_slots = Arc::clone(shared_state.canonical_slots());

        let is_full_file = row_range.is_none();
        let mut plan = query_plan
            .lower_file_with_selection_and_identity(
                &vxf,
                vxf.session(),
                segment_source,
                file_io.object_id,
                Some(object_identity_from_meta(&file.object_meta)),
                row_range,
                SelectionDeletes::KeepAll,
                shared_state,
            )
            .map_err(|e| exec_datafusion_err!("Failed to lower Vortex file for aggregate: {e}"))?;

        if is_full_file && vxf.footer().statistics().is_some() {
            plan = Arc::new(Plan::Indexed {
                data: plan,
                evidence: Arc::new(VortexFileZoneSource::new(
                    vxf.row_count(),
                    vxf.footer().statistics().cloned().map(Arc::new),
                    file_dtype.clone(),
                )),
            });
        }

        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                blueprint,
                Arc::clone(&file_io.scheduler),
                OrderMode::Unordered,
            )
            .with_session(vxf.session().clone())
            .with_canonical_slots(canonical_slots),
        );

        let mut worker = scan.worker();
        let mut exec_ctx = ExecutionCtx::new(vxf.session().clone());
        let mut executor = PollerExecutor(&file_io.io_poller);
        loop {
            match worker
                .drive(&mut exec_ctx, &mut executor)
                .map_err(|e| exec_datafusion_err!("Scan v3 aggregate worker error: {e}"))?
            {
                DriveStep::Batch(_) => {}
                DriveStep::Blocked(waiter) => {
                    let poller = Arc::clone(&file_io.io_poller);
                    futures::future::poll_fn(|cx| {
                        let (progressed, io_waiter) = poller.poll_io();
                        if progressed || waiter.register(cx.waker().clone()) {
                            return std::task::Poll::Ready(());
                        }
                        if let Some(iw) = io_waiter
                            && iw.register(cx.waker().clone())
                        {
                            return std::task::Poll::Ready(());
                        }
                        let (progressed2, _) = poller.poll_io();
                        if progressed2 {
                            std::task::Poll::Ready(())
                        } else {
                            std::task::Poll::Pending
                        }
                    })
                    .await;
                }
                DriveStep::Done => break,
            }
        }

        let mut file_agg = worker.take_agg_state();
        match &mut combined_state {
            Some(acc) => acc
                .merge_from(&mut file_agg)
                .map_err(|e| exec_datafusion_err!("Failed to merge aggregate state: {e}"))?,
            None => combined_state = Some(file_agg),
        }
    }

    let scalars = match combined_state {
        Some(mut state) => state
            .finish()
            .map_err(|e| exec_datafusion_err!("Failed to finalize Scan v3 aggregates: {e}"))?,
        None => Vec::new(),
    };

    build_output_batch(specs, &scalars, output_schema)
}

fn build_agg_requests(specs: &[PushedAggSpec], file_dtype: &DType) -> DFResult<Vec<AggRequest>> {
    let mut requests = Vec::with_capacity(specs.len() * 2);
    for spec in specs {
        match spec {
            PushedAggSpec::CountStar => requests.push(AggRequest::row_count()),
            PushedAggSpec::CountExpr(expr) => {
                let bound = expr
                    .bind(file_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(|e| exec_datafusion_err!("Failed to bind COUNT expr: {e}"))?;
                requests.push(AggRequest::expr(
                    bound,
                    Count.bind(NumericalAggregateOpts::default()),
                ));
            }
            PushedAggSpec::Min { expr, .. } => {
                let bound = expr
                    .bind(file_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(|e| exec_datafusion_err!("Failed to bind MIN expr: {e}"))?;
                requests.push(AggRequest::expr(
                    bound,
                    Min.bind(NumericalAggregateOpts::default()),
                ));
            }
            PushedAggSpec::Max { expr, .. } => {
                let bound = expr
                    .bind(file_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(|e| exec_datafusion_err!("Failed to bind MAX expr: {e}"))?;
                requests.push(AggRequest::expr(
                    bound,
                    Max.bind(NumericalAggregateOpts::default()),
                ));
            }
            PushedAggSpec::Sum { expr, .. } => {
                let bound = expr
                    .bind(file_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(|e| exec_datafusion_err!("Failed to bind SUM expr: {e}"))?;
                requests.push(AggRequest::expr(
                    bound,
                    SumV2.bind(NumericalAggregateOpts::default()),
                ));
            }
            PushedAggSpec::AvgPartial { expr, non_null }
            | PushedAggSpec::AvgFinal { expr, non_null } => {
                let bound = expr
                    .bind(file_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(|e| exec_datafusion_err!("Failed to bind AVG expr: {e}"))?;
                if *non_null {
                    requests.push(AggRequest::row_count());
                } else {
                    requests.push(AggRequest::expr(
                        bound.clone(),
                        Count.bind(NumericalAggregateOpts::default()),
                    ));
                }
                requests.push(AggRequest::expr(
                    bound,
                    SumV2.bind(NumericalAggregateOpts::default()),
                ));
            }
        }
    }
    Ok(requests)
}

fn build_output_batch(
    specs: &[PushedAggSpec],
    scalars: &[Scalar],
    schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(schema.fields().len());
    let mut cursor = 0usize;
    let empty_partition = scalars.is_empty();

    for spec in specs {
        match spec {
            PushedAggSpec::CountStar | PushedAggSpec::CountExpr(_) => {
                let count = if empty_partition {
                    0i64
                } else {
                    let v = scalar_to_u64(&scalars[cursor])?;
                    cursor += 1;
                    i64::try_from(v)
                        .map_err(|_| exec_datafusion_err!("COUNT overflowed i64: {v}"))?
                };
                columns.push(Arc::new(Int64Array::from(vec![count])));
            }
            PushedAggSpec::Min { out_type, .. }
            | PushedAggSpec::Max { out_type, .. }
            | PushedAggSpec::Sum { out_type, .. } => {
                let arr = if empty_partition {
                    ScalarValue::try_from(out_type)?.to_array_of_size(1)?
                } else {
                    let arr = vortex_scalar_to_arrow_array(&scalars[cursor], out_type)?;
                    cursor += 1;
                    arr
                };
                columns.push(arr);
            }
            PushedAggSpec::AvgPartial { .. } => {
                let (cnt, sum_opt) = if empty_partition {
                    (0u64, None)
                } else {
                    let cnt = scalar_to_u64(&scalars[cursor])?;
                    let sum_opt = scalar_to_f64_opt(&scalars[cursor + 1])?;
                    cursor += 2;
                    (cnt, sum_opt)
                };
                columns.push(Arc::new(UInt64Array::from(vec![cnt])));
                columns.push(ScalarValue::Float64(sum_opt).to_array_of_size(1)?);
            }
            PushedAggSpec::AvgFinal { .. } => {
                let avg = if empty_partition {
                    None
                } else {
                    let cnt = scalar_to_u64(&scalars[cursor])?;
                    let sum_opt = scalar_to_f64_opt(&scalars[cursor + 1])?;
                    cursor += 2;
                    if cnt == 0 {
                        None
                    } else {
                        sum_opt.map(|s| s / (cnt as f64))
                    }
                };
                columns.push(ScalarValue::Float64(avg).to_array_of_size(1)?);
            }
        }
    }

    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

fn scalar_to_u64(sc: &Scalar) -> DFResult<u64> {
    if sc.is_null() {
        return Ok(0);
    }
    let p = sc.as_primitive_opt().ok_or_else(|| {
        exec_datafusion_err!("Expected primitive count scalar, got {}", sc.dtype())
    })?;
    p.as_::<u64>()
        .ok_or_else(|| exec_datafusion_err!("Cannot convert count scalar {sc} to u64"))
}

fn scalar_to_f64_opt(sc: &Scalar) -> DFResult<Option<f64>> {
    if sc.is_null() {
        return Ok(None);
    }
    let p = sc
        .as_primitive_opt()
        .ok_or_else(|| exec_datafusion_err!("Expected primitive sum scalar, got {}", sc.dtype()))?;
    let val = match p.ptype() {
        PType::I8 => p.typed_value::<i8>().map(f64::from),
        PType::I16 => p.typed_value::<i16>().map(f64::from),
        PType::I32 => p.typed_value::<i32>().map(f64::from),
        PType::I64 => p.typed_value::<i64>().map(|v| v as f64),
        PType::U8 => p.typed_value::<u8>().map(f64::from),
        PType::U16 => p.typed_value::<u16>().map(f64::from),
        PType::U32 => p.typed_value::<u32>().map(f64::from),
        PType::U64 => p.typed_value::<u64>().map(|v| v as f64),
        PType::F32 => p.typed_value::<f32>().map(f64::from),
        PType::F64 => p.typed_value::<f64>(),
        other => {
            return Err(exec_datafusion_err!(
                "Unsupported primitive type {other} for AVG sum"
            ));
        }
    };
    Ok(val)
}

fn vortex_scalar_to_arrow_array(sc: &Scalar, out_type: &DataType) -> DFResult<ArrowArrayRef> {
    if sc.is_null() {
        return ScalarValue::try_from(out_type)?.to_array_of_size(1);
    }
    let sv = match out_type {
        DataType::Boolean => ScalarValue::Boolean(sc.as_bool_opt().and_then(|b| b.value())),
        DataType::Int8 => ScalarValue::Int8(sc.as_primitive_opt().and_then(|p| p.as_::<i8>())),
        DataType::Int16 => ScalarValue::Int16(sc.as_primitive_opt().and_then(|p| p.as_::<i16>())),
        DataType::Int32 => ScalarValue::Int32(sc.as_primitive_opt().and_then(|p| p.as_::<i32>())),
        DataType::Int64 => ScalarValue::Int64(sc.as_primitive_opt().and_then(|p| p.as_::<i64>())),
        DataType::UInt8 => ScalarValue::UInt8(sc.as_primitive_opt().and_then(|p| p.as_::<u8>())),
        DataType::UInt16 => ScalarValue::UInt16(sc.as_primitive_opt().and_then(|p| p.as_::<u16>())),
        DataType::UInt32 => ScalarValue::UInt32(sc.as_primitive_opt().and_then(|p| p.as_::<u32>())),
        DataType::UInt64 => ScalarValue::UInt64(sc.as_primitive_opt().and_then(|p| p.as_::<u64>())),
        DataType::Float32 => {
            ScalarValue::Float32(sc.as_primitive_opt().and_then(|p| p.as_::<f32>()))
        }
        DataType::Float64 => {
            ScalarValue::Float64(sc.as_primitive_opt().and_then(|p| p.as_::<f64>()))
        }
        DataType::Date32 => {
            let ext = sc
                .as_extension_opt()
                .map(|e| e.to_storage_scalar())
                .unwrap_or_else(|| sc.clone());
            ScalarValue::Date32(ext.as_primitive_opt().and_then(|p| p.as_::<i32>()))
        }
        DataType::Date64 => {
            let ext = sc
                .as_extension_opt()
                .map(|e| e.to_storage_scalar())
                .unwrap_or_else(|| sc.clone());
            ScalarValue::Date64(ext.as_primitive_opt().and_then(|p| p.as_::<i64>()))
        }
        DataType::Timestamp(unit, tz) => {
            let ext = sc
                .as_extension_opt()
                .map(|e| e.to_storage_scalar())
                .unwrap_or_else(|| sc.clone());
            let v = ext.as_primitive_opt().and_then(|p| p.as_::<i64>());
            match unit {
                arrow_schema::TimeUnit::Second => ScalarValue::TimestampSecond(v, tz.clone()),
                arrow_schema::TimeUnit::Millisecond => {
                    ScalarValue::TimestampMillisecond(v, tz.clone())
                }
                arrow_schema::TimeUnit::Microsecond => {
                    ScalarValue::TimestampMicrosecond(v, tz.clone())
                }
                arrow_schema::TimeUnit::Nanosecond => {
                    ScalarValue::TimestampNanosecond(v, tz.clone())
                }
            }
        }
        DataType::Utf8 => {
            let s = sc
                .as_utf8_opt()
                .and_then(|u| u.value())
                .map(|b| b.as_str().to_owned());
            ScalarValue::Utf8(s)
        }
        DataType::Utf8View => {
            let s = sc
                .as_utf8_opt()
                .and_then(|u| u.value())
                .map(|b| b.as_str().to_owned());
            ScalarValue::Utf8View(s)
        }
        other => {
            return Err(exec_datafusion_err!(
                "Unsupported Vortex aggregate output type {other}"
            ));
        }
    };
    sv.to_array_of_size(1)
}

struct VortexGroupByExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    source: ScandalVortexSource,
    object_store_url: datafusion_execution::object_store::ObjectStoreUrl,
    file_groups: Vec<FileGroup>,
    key_expr: Expression,
    specs: Vec<PushedAggSpec>,
    filter_exprs: Vec<Expression>,
}

impl fmt::Debug for VortexGroupByExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexGroupByExec")
            .field("key", &self.key_expr)
            .field("specs", &self.specs)
            .field("partitions", &self.file_groups.len())
            .finish()
    }
}

impl DisplayAs for VortexGroupByExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "VortexGroupByExec: key=[{}], aggregates=[{}], partitions={}",
            self.key_expr,
            self.specs.len(),
            self.file_groups.len()
        )
    }
}

impl ExecutionPlan for VortexGroupByExec {
    fn name(&self) -> &str {
        "VortexGroupByExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(exec_datafusion_err!("VortexGroupByExec expects 0 children"));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let files = self
            .file_groups
            .get(partition)
            .map(|g| g.files().to_vec())
            .unwrap_or_default();
        let state = GroupByStreamState {
            source: self.source.clone(),
            object_store_url: self.object_store_url.clone(),
            files: files.into_iter(),
            key_expr: self.key_expr.clone(),
            specs: self.specs.clone(),
            filter_exprs: self.filter_exprs.clone(),
            schema: Arc::clone(&self.schema),
            partition,
            context,
            resolved: None,
            active_file: None,
        };

        let s = stream::try_unfold(state, next_group_by_batch);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            s,
        )))
    }
}

struct PollerExecutor<'a>(&'a SharedIoPoller);

impl WorkerExecutor for PollerExecutor<'_> {
    #[inline]
    fn kick_io(&mut self) {
        self.0.try_poll_io();
    }
}

struct ActiveGroupByFile {
    scan: Arc<Scan>,
    worker: Worker,
    file_io: Arc<SharedV3FileIo>,
    exec_ctx: ExecutionCtx,
}

impl Drop for ActiveGroupByFile {
    fn drop(&mut self) {
        self.scan.cancel();
    }
}

struct ResolvedStoreState {
    reader_factory: Arc<dyn VortexReaderFactory>,
    cache_scope: CacheScope,
    caches: StoreCaches,
    v3_caches: V3StoreCaches,
    unified_file_schema: Arc<Schema>,
    pred_errors: DFCount,
}

struct GroupByStreamState {
    source: ScandalVortexSource,
    object_store_url: datafusion_execution::object_store::ObjectStoreUrl,
    files: std::vec::IntoIter<PartitionedFile>,
    key_expr: Expression,
    specs: Vec<PushedAggSpec>,
    filter_exprs: Vec<Expression>,
    schema: SchemaRef,
    partition: usize,
    context: Arc<TaskContext>,
    resolved: Option<ResolvedStoreState>,
    active_file: Option<ActiveGroupByFile>,
}

async fn next_group_by_batch(
    mut state: GroupByStreamState,
) -> DFResult<Option<(RecordBatch, GroupByStreamState)>> {
    if state.resolved.is_none() {
        let (reader_factory, cache_scope, caches, v3_caches) =
            resolve_store_and_caches(&state.source, &state.object_store_url, &state.context)?;
        let unified_file_schema = Arc::clone(state.source.inner().table_schema().file_schema());
        let pred_errors = MetricBuilder::new(state.source.inner().df_metrics())
            .with_category(MetricCategory::Rows)
            .global_counter("num_predicate_creation_errors");
        state.resolved = Some(ResolvedStoreState {
            reader_factory,
            cache_scope,
            caches,
            v3_caches,
            unified_file_schema,
            pred_errors,
        });
    }

    loop {
        if let Some(active) = &mut state.active_file {
            let mut executor = PollerExecutor(&active.file_io.io_poller);
            loop {
                match active
                    .worker
                    .drive(&mut active.exec_ctx, &mut executor)
                    .map_err(|e| exec_datafusion_err!("Scan v3 group-by worker error: {e}"))?
                {
                    DriveStep::Batch(arr) => {
                        let rb = convert_group_by_batch(
                            arr,
                            &state.specs,
                            &state.schema,
                            &mut active.exec_ctx,
                        )?;
                        if rb.num_rows() > 0 {
                            return Ok(Some((rb, state)));
                        }
                    }
                    DriveStep::Blocked(waiter) => {
                        let poller = Arc::clone(&active.file_io.io_poller);
                        futures::future::poll_fn(|cx| {
                            let (progressed, io_waiter) = poller.poll_io();
                            if progressed || waiter.register(cx.waker().clone()) {
                                return std::task::Poll::Ready(());
                            }
                            if let Some(iw) = io_waiter
                                && iw.register(cx.waker().clone())
                            {
                                return std::task::Poll::Ready(());
                            }
                            let (progressed2, _) = poller.poll_io();
                            if progressed2 {
                                std::task::Poll::Ready(())
                            } else {
                                std::task::Poll::Pending
                            }
                        })
                        .await;
                    }
                    DriveStep::Done => {
                        state.active_file = None;
                        break;
                    }
                }
            }
            continue;
        }

        let Some(file) = state.files.next() else {
            return Ok(None);
        };

        let Some(ResolvedStoreState {
            reader_factory,
            cache_scope,
            caches,
            v3_caches,
            unified_file_schema,
            pred_errors,
        }) = state.resolved.as_ref()
        else {
            return Err(exec_datafusion_err!("missing resolved store state"));
        };

        if let Some(predicate) = state.source.inner().full_predicate()
            && let Some(mut pruner) = FilePruner::try_new(
                Arc::clone(predicate),
                unified_file_schema,
                &file,
                pred_errors.clone(),
                None,
            )
            && pruner.should_prune_initial().await?
        {
            continue;
        }

        let (vxf, reader) = open_vortex_file_for_opt(
            &state.source,
            reader_factory,
            cache_scope,
            &file,
            state.partition,
        )
        .await?;
        let file_dtype = vxf.dtype();

        let bound_key = state
            .key_expr
            .bind(file_dtype)
            .and_then(|b| b.optimize_recursive())
            .map_err(|e| exec_datafusion_err!("Failed to bind GROUP BY key: {e}"))?;
        let agg_requests = build_agg_requests(&state.specs, file_dtype)?;
        let native_filter = and_collect(state.filter_exprs.iter().cloned())
            .map(|f| f.bind(file_dtype)?.optimize_recursive())
            .transpose()
            .map_err(|e| exec_datafusion_err!("Failed to bind GROUP BY filter: {e}"))?;

        let blueprint = Arc::new(Blueprint::compile_emit_with_session(
            native_filter,
            Emit::GroupBy {
                keys: vec![bound_key],
                aggs: agg_requests,
            },
            vxf.session(),
        ));
        let query_plan = VortexQueryPlan::from_blueprint(Arc::clone(&blueprint), file_dtype);

        let shared_state = shared_scan_v3_state(&v3_caches.scan_v3_states, &file.object_meta);
        let row_range = if let Some(range) = &file.range
            && (range.start != 0 || u64::try_from(range.end).ok() != Some(file.object_meta.size))
        {
            let bytes = Range {
                start: u64::try_from(range.start)
                    .map_err(|_| exec_datafusion_err!("Negative file range start"))?,
                end: u64::try_from(range.end)
                    .map_err(|_| exec_datafusion_err!("Negative file range end"))?,
            };
            let splits = natural_splits_for_v3_file(
                caches.natural_splits().as_ref(),
                &file.object_meta,
                vxf.footer().layout(),
                query_plan.split_cols(),
                &shared_state,
            )?;
            let Some(rows) = split_aligned_row_range(bytes, splits.as_ref()) else {
                continue;
            };
            Some(rows)
        } else {
            None
        };

        let file_io = shared_scan_v3_file_io(
            &v3_caches.scan_v3_ios,
            vxf.session(),
            &file.object_meta,
            reader,
            v3_caches.latency_profile,
        );
        let segment_source = shared_segment_source(
            caches.segment_sources(),
            &file.object_meta,
            vxf.scan_file().segments,
        );
        let canonical_slots = Arc::clone(shared_state.canonical_slots());

        let is_full_file = row_range.is_none();
        let mut plan = query_plan
            .lower_file_with_selection_and_identity(
                &vxf,
                vxf.session(),
                segment_source,
                file_io.object_id,
                Some(object_identity_from_meta(&file.object_meta)),
                row_range,
                SelectionDeletes::KeepAll,
                shared_state,
            )
            .map_err(|e| exec_datafusion_err!("Failed to lower Vortex file for GROUP BY: {e}"))?;

        if is_full_file && vxf.footer().statistics().is_some() {
            plan = Arc::new(Plan::Indexed {
                data: plan,
                evidence: Arc::new(VortexFileZoneSource::new(
                    vxf.row_count(),
                    vxf.footer().statistics().cloned().map(Arc::new),
                    file_dtype.clone(),
                )),
            });
        }

        let session: VortexSession = vxf.session().clone();
        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                blueprint,
                Arc::clone(&file_io.scheduler),
                OrderMode::Unordered,
            )
            .with_session(session.clone())
            .with_canonical_slots(canonical_slots),
        );
        let worker = scan.worker();
        state.active_file = Some(ActiveGroupByFile {
            scan,
            worker,
            file_io,
            exec_ctx: ExecutionCtx::new(session),
        });
    }
}

fn convert_group_by_batch(
    chunk: ArrayRef,
    specs: &[PushedAggSpec],
    schema: &SchemaRef,
    exec_ctx: &mut ExecutionCtx,
) -> DFResult<RecordBatch> {
    let st = chunk
        .execute::<StructArray>(exec_ctx)
        .map_err(|e| exec_datafusion_err!("Failed to execute GroupBy StructArray: {e}"))?;
    let num_rows = st.len();
    if num_rows == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }

    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(schema.fields().len());
    let key_arrow = st
        .unmasked_field(0)
        .clone()
        .execute_arrow(Some(schema.field(0)), exec_ctx)
        .map_err(|e| exec_datafusion_err!("Failed to export GroupBy key column to Arrow: {e}"))?;
    columns.push(key_arrow);

    let mut vx_idx = 1usize;
    let mut out_idx = 1usize;
    for spec in specs {
        match spec {
            PushedAggSpec::CountStar | PushedAggSpec::CountExpr(_) => {
                let cnt_prim = st
                    .unmasked_field(vx_idx)
                    .clone()
                    .execute::<PrimitiveArray>(exec_ctx)
                    .map_err(|e| exec_datafusion_err!("Failed to execute GroupBy count: {e}"))?;
                let vals = cnt_prim
                    .as_slice::<u64>()
                    .iter()
                    .map(|&v| {
                        i64::try_from(v)
                            .map_err(|_| exec_datafusion_err!("COUNT overflowed i64: {v}"))
                    })
                    .collect::<DFResult<Vec<i64>>>()?;
                columns.push(Arc::new(Int64Array::from(vals)));
                vx_idx += 1;
                out_idx += 1;
            }
            PushedAggSpec::Min { .. } | PushedAggSpec::Max { .. } | PushedAggSpec::Sum { .. } => {
                let target_field = schema.field(out_idx);
                let arr = st
                    .unmasked_field(vx_idx)
                    .clone()
                    .execute_arrow(Some(target_field), exec_ctx)
                    .map_err(|e| {
                        exec_datafusion_err!("Failed to export GroupBy aggregate to Arrow: {e}")
                    })?;
                columns.push(arr);
                vx_idx += 1;
                out_idx += 1;
            }
            PushedAggSpec::AvgPartial { .. } => {
                let cnt_prim = st
                    .unmasked_field(vx_idx)
                    .clone()
                    .execute::<PrimitiveArray>(exec_ctx)
                    .map_err(|e| {
                        exec_datafusion_err!("Failed to execute GroupBy AVG count: {e}")
                    })?;
                let cnt_slice = cnt_prim.as_slice::<u64>();
                let cnt_arr: ArrowArrayRef = if schema.field(out_idx).is_nullable() {
                    Arc::new(
                        cnt_slice
                            .iter()
                            .map(|&c| (c > 0).then_some(c))
                            .collect::<UInt64Array>(),
                    )
                } else {
                    Arc::new(UInt64Array::from(cnt_slice.to_vec()))
                };
                columns.push(cnt_arr);

                let mut sum_vx = st.unmasked_field(vx_idx + 1).clone();
                let want_f64 = DType::Primitive(PType::F64, Nullability::Nullable);
                if sum_vx.dtype() != &want_f64 {
                    sum_vx = sum_vx.cast(want_f64).map_err(|e| {
                        exec_datafusion_err!("Failed to cast GroupBy AVG sum to f64: {e}")
                    })?;
                }
                let sum_arrow = sum_vx
                    .execute_arrow(Some(schema.field(out_idx + 1)), exec_ctx)
                    .map_err(|e| {
                        exec_datafusion_err!("Failed to export GroupBy AVG sum to Arrow: {e}")
                    })?;
                columns.push(sum_arrow);
                vx_idx += 2;
                out_idx += 2;
            }
            PushedAggSpec::AvgFinal { .. } => {
                return Err(exec_datafusion_err!(
                    "Unexpected AvgFinal in streaming partial VortexGroupByExec"
                ));
            }
        }
    }

    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}
