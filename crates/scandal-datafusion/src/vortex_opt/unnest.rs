// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Unnest pushdown (`VortexUnnestOptimizeRule` & `VortexUnnestExec`) for Scan v3 (`v3+opt` only).
//!
//! Rewrites DataFusion unnest pipelines over Scan v3 [`ScandalVortexSource`] scans:
//! `[ProjectionExec] -> [FilterExec] -> [RepartitionExec(RoundRobinBatch)] -> [ProjectionExec] -> UnnestExec -> [FilterExec] -> [ProjectionExec] -> DataSourceExec`
//! into [`VortexUnnestExec`] backed by `Emit::Unnest`, unlocking:
//! 1. Deep `List<Struct>` (and nested `Struct -> ... -> List`) subfield pruning across `UnnestExec`,
//! 2. Element-level zone-map falsification and two-phase element late materialization before parent expansion,
//! 3. Zero-duplication `RunEnd`-encoded parent columns preserved through native `post_filter` / `projection` and Arrow export,
//! 4. Join `DynamicFilter` propagation from upstream `HashJoinExec` onto parent columns.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Weak;

use arrow_array::Array as _;
use arrow_array::BooleanArray;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::cast::AsArray;
use arrow_array::new_null_array;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::FieldRef;
use arrow_schema::Fields;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use datafusion_common::DataFusionError;
use datafusion_common::NullHandling;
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
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_expr::ScalarUDF;
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::DynamicFilterTracking;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::conjunction;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::expressions::Literal;
use datafusion_physical_expr::projection::ProjectionExpr;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::projection::Projector;
use datafusion_physical_expr::split_conjunction;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::utils::reassign_expr_columns;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::DisplayAs;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::ExecutionPlanProperties;
use datafusion_physical_plan::Partitioning;
use datafusion_physical_plan::PlanProperties;
use datafusion_physical_plan::execution_plan::Boundedness;
use datafusion_physical_plan::execution_plan::EmissionType;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::filter::batch_filter;
use datafusion_physical_plan::filter_pushdown::ChildPushdownResult;
use datafusion_physical_plan::filter_pushdown::FilterPushdownPhase;
use datafusion_physical_plan::filter_pushdown::FilterPushdownPropagation;
use datafusion_physical_plan::filter_pushdown::PushedDown;
use datafusion_physical_plan::metrics::Count as DFCount;
use datafusion_physical_plan::metrics::MetricBuilder;
use datafusion_physical_plan::metrics::MetricCategory;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::unnest::UnnestExec;
use futures::stream;
use object_store::path::Path as ObjectPath;
use parking_lot::Mutex;
use tokio::sync::OnceCell as AsyncOnceCell;
use vortex::array::ArrayRef;
use vortex::array::ExecutionCtx;
use vortex::dtype::DType;
use vortex::dtype::Field as VxField;
use vortex::dtype::FieldName;
use vortex::dtype::FieldPath;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::get_item;
use vortex::expr::root;
use vortex::expr::transform::replace;
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;
use vortex_arrow::ExecuteArrowExt;
use scandal::ScanV3SessionExt;
use scandal::budget::SegmentBudget;
use scandal::compile::Blueprint;
use scandal::host::VortexReadAtDriver;
use scandal::io::IoScheduler;
use scandal::plan::Emit;
use scandal::plan::Plan;
use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use scandal::scan::DriveStep;
use scandal::scan::OrderMode;
use scandal::scan::Scan;
use scandal::scan::Worker;
use scandal::scan::WorkerExecutor;
use scandal_vortex::SelectionDeletes;
use scandal_vortex::SharedIoPoller;
use scandal_vortex::VortexFileZoneSource;
use scandal_vortex::VortexQueryPlan;
use vortex_utils::aliases::hash_map::HashMap;
use vortex_utils::aliases::hash_set::HashSet;
use vortex_utils::parallelism::get_available_parallelism;

use super::extract_v3_vortex_source;
use super::open_vortex_file_for_opt;
use super::resolve_store_and_caches;
use datafusion_datasource::file::FileSource as _;
use vortex_datafusion::VortexAccessPlan;
use vortex_datafusion::_scan_engine::CacheScope;
use vortex_datafusion::_scan_engine::CachedVortexMetadata;
use vortex_datafusion::_scan_engine::FilePruner;
use vortex_datafusion::_scan_engine::ObjectGeneration;
use vortex_datafusion::_scan_engine::RowIndex;
use vortex_datafusion::_scan_engine::StoreCaches;
use vortex_datafusion::_scan_engine::VortexReaderFactory;
use vortex_datafusion::_scan_engine::calculate_physical_schema;
use vortex_datafusion::_scan_engine::convert_dynamic_filter;
use vortex_datafusion::_scan_engine::is_cached_metadata_valid;
use vortex_datafusion::_scan_engine::is_infallible;
use vortex_datafusion::_scan_engine::raw_projection;
use vortex_datafusion::_scan_engine::shared_segment_source;
use vortex_datafusion::_scan_engine::split_aligned_row_range;
use vortex_datafusion::convert::ProcessedProjection;

use super::file_id::FileIdExpr;
use super::scan_v3::SharedV3FileIo;
use super::source::ScandalVortexSource;
use super::source::V3StoreCaches;
use super::source::natural_splits_for_v3_file;
use super::source::shared_scan_v3_file_io;
use super::source::shared_scan_v3_state;

/// Physical optimizer rule pushing DataFusion [`UnnestExec`] (+ surrounding subfield projections
/// and element/mixed filters) into Scan v3 (`Emit::Unnest`).
///
/// Installed exclusively when `v3+opt` (`ScanEngineMode::V3Opt`) is enabled.
#[derive(Debug, Default)]
pub struct VortexUnnestOptimizeRule;

impl PhysicalOptimizerRule for VortexUnnestOptimizeRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| match try_rewrite_unnest_chain(&node)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(node)),
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "VortexUnnestOptimize"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

struct MatchedUnnestChain<'a> {
    top_node: &'a Arc<dyn ExecutionPlan>,
    outer_proj: Option<&'a ProjectionExec>,
    outer_filter: Option<&'a FilterExec>,
    mid_proj: Option<&'a ProjectionExec>,
    unnest: &'a UnnestExec,
    inner_filter: Option<&'a FilterExec>,
    inner_proj: Option<&'a ProjectionExec>,
    fsc: &'a FileScanConfig,
    vx: ScandalVortexSource,
}

fn peel_round_robin(mut plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    while let Some(rep) = plan.downcast_ref::<RepartitionExec>()
        && matches!(rep.partitioning(), Partitioning::RoundRobinBatch(_))
    {
        plan = rep.input();
    }
    plan
}

fn match_unnest_chain<'a>(node: &'a Arc<dyn ExecutionPlan>) -> Option<MatchedUnnestChain<'a>> {
    if node.downcast_ref::<ProjectionExec>().is_none()
        && node.downcast_ref::<FilterExec>().is_none()
        && node.downcast_ref::<UnnestExec>().is_none()
    {
        return None;
    }

    let mut cur = node;
    let mut outer_proj: Option<&ProjectionExec> = None;
    let mut outer_filter: Option<&FilterExec> = None;
    let mut mid_proj: Option<&ProjectionExec> = None;

    if let Some(proj) = cur.downcast_ref::<ProjectionExec>() {
        let next = peel_round_robin(proj.input());
        if next.downcast_ref::<FilterExec>().is_some() {
            outer_proj = Some(proj);
            cur = next;
        } else if next.downcast_ref::<UnnestExec>().is_some() {
            mid_proj = Some(proj);
            cur = next;
        } else if let Some(next_proj) = next.downcast_ref::<ProjectionExec>()
            && peel_round_robin(next_proj.input())
                .downcast_ref::<UnnestExec>()
                .is_some()
        {
            outer_proj = Some(proj);
            mid_proj = Some(next_proj);
            cur = peel_round_robin(next_proj.input());
        } else {
            return None;
        }
    }

    if let Some(flt) = cur.downcast_ref::<FilterExec>() {
        outer_filter = Some(flt);
        cur = peel_round_robin(flt.input());
        if mid_proj.is_none()
            && let Some(proj) = cur.downcast_ref::<ProjectionExec>()
        {
            mid_proj = Some(proj);
            cur = peel_round_robin(proj.input());
        }
    }

    let unnest = cur.downcast_ref::<UnnestExec>()?;
    let mut below = peel_round_robin(unnest.input());
    let inner_filter = if let Some(flt) = below.downcast_ref::<FilterExec>() {
        below = peel_round_robin(flt.input());
        Some(flt)
    } else {
        None
    };
    let inner_proj = if let Some(proj) = below.downcast_ref::<ProjectionExec>() {
        below = peel_round_robin(proj.input());
        Some(proj)
    } else {
        None
    };

    let (fsc, vx) = extract_v3_vortex_source(below)?;
    let vx = vx.into_owned();
    Some(MatchedUnnestChain {
        top_node: node,
        outer_proj,
        outer_filter,
        mid_proj,
        unnest,
        inner_filter,
        inner_proj,
        fsc,
        vx,
    })
}

fn contains_special_scan_leaf(expr: &PhysicalExprRef) -> bool {
    let mut found = false;
    drop(expr.apply(|n| {
        if n.is::<RowIndex>() || n.is::<FileIdExpr>() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    }));
    found
}

fn substitute_columns(
    expr: &PhysicalExprRef,
    mapping: &[PhysicalExprRef],
) -> DFResult<Option<PhysicalExprRef>> {
    let mut ok = true;
    let rewritten = Arc::clone(expr)
        .transform(|n| {
            if let Some(col) = n.downcast_ref::<Column>() {
                if let Some(repl) = mapping.get(col.index()) {
                    return Ok(Transformed::yes(Arc::clone(repl)));
                }
                ok = false;
            }
            Ok(Transformed::no(n))
        })?
        .data;
    Ok(ok.then_some(rewritten))
}

fn is_supported_arrow_list_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
    )
}

/// Extracts `(root_col_idx, field_names_from_root, leaf_arrow_field)` for a top-level `Column`
/// or nested `get_field(...get_field(Column, "a")..., "b")` chain in `file_schema` coordinates.
fn extract_struct_field_chain(
    expr: &PhysicalExprRef,
    file_schema: &Schema,
) -> Option<(usize, Vec<String>, FieldRef)> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        let field = file_schema.fields().get(col.index())?;
        return Some((col.index(), vec![field.name().clone()], Arc::clone(field)));
    }
    let sfe = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if !sfe.fun().inner().is::<GetFieldFunc>() {
        return None;
    }
    let [source, paths @ ..] = sfe.args() else {
        return None;
    };
    if paths.is_empty() {
        return None;
    }
    let (root_idx, mut names, mut cur_field) = extract_struct_field_chain(source, file_schema)?;
    for p in paths {
        let step = p
            .downcast_ref::<Literal>()
            .and_then(|lit| lit.value().try_as_str().flatten())?;
        let DataType::Struct(fields) = cur_field.data_type() else {
            return None;
        };
        let (_, child_field) = fields.find(step)?;
        names.push(step.to_owned());
        cur_field = Arc::clone(child_field);
    }
    Some((root_idx, names, cur_field))
}

/// Extracts `(root_col_idx, subpath_names)` without schema lookup, for AST matching.
fn match_field_chain_ast(expr: &PhysicalExprRef) -> Option<(usize, Vec<String>)> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        return Some((col.index(), Vec::new()));
    }
    let sfe = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if !sfe.fun().inner().is::<GetFieldFunc>() {
        return None;
    }
    let [source, paths @ ..] = sfe.args() else {
        return None;
    };
    if paths.is_empty() {
        return None;
    }
    let (root_idx, mut subpath) = match_field_chain_ast(source)?;
    for p in paths {
        let step = p
            .downcast_ref::<Literal>()
            .and_then(|lit| lit.value().try_as_str().flatten())?;
        subpath.push(step.to_owned());
    }
    Some((root_idx, subpath))
}

/// Checks that a sibling parent expression in `file_schema` coordinates does not overlap the
/// unnested `list_path` `(list_root_idx, list_subpath)`.
fn expr_disjoint_from_list_path(
    expr: &PhysicalExprRef,
    list_root_idx: usize,
    list_subpath: &[String],
) -> bool {
    if let Some((root_idx, subpath)) = match_field_chain_ast(expr) {
        if root_idx != list_root_idx {
            return true;
        }
        return !subpath.starts_with(list_subpath) && !list_subpath.starts_with(&subpath);
    }
    if expr.downcast_ref::<Column>().is_some() {
        return false;
    }
    expr.children()
        .iter()
        .all(|child| expr_disjoint_from_list_path(child, list_root_idx, list_subpath))
}

/// Classifies whether an expression in `virtual_file_schema` coordinates references the unnested
/// element at `(list_root_idx, list_subpath)` and/or any parent column/field.
fn classify_virtual_expr_refs(
    expr: &PhysicalExprRef,
    list_root_idx: usize,
    list_subpath: &[String],
) -> (bool, bool) {
    if let Some((root_idx, subpath)) = match_field_chain_ast(expr) {
        if root_idx == list_root_idx && subpath.starts_with(list_subpath) {
            return (true, false);
        }
        return (false, true);
    }
    if let Some(col) = expr.downcast_ref::<Column>() {
        return if col.index() == list_root_idx && list_subpath.is_empty() {
            (true, false)
        } else {
            (false, true)
        };
    }
    let mut uses_elem = false;
    let mut uses_parent = false;
    for child in expr.children() {
        let (ce, cp) = classify_virtual_expr_refs(child, list_root_idx, list_subpath);
        uses_elem |= ce;
        uses_parent |= cp;
    }
    (uses_elem, uses_parent)
}

fn replace_struct_field_recursive(
    field: &FieldRef,
    subpath: &[String],
    leaf_replacement: &FieldRef,
) -> Option<FieldRef> {
    let Some((first, rest)) = subpath.split_first() else {
        return Some(Arc::clone(leaf_replacement));
    };
    let DataType::Struct(fields) = field.data_type() else {
        return None;
    };
    let mut new_children: Vec<FieldRef> = Vec::with_capacity(fields.len());
    let mut found = false;
    for child in fields.iter() {
        if child.name() == first {
            new_children.push(replace_struct_field_recursive(
                child,
                rest,
                leaf_replacement,
            )?);
            found = true;
        } else {
            new_children.push(Arc::clone(child));
        }
    }
    if !found {
        return None;
    }
    Some(Arc::new(
        Field::new(
            field.name().clone(),
            DataType::Struct(Fields::from(new_children)),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
    ))
}

fn build_virtual_list_ref_expr(
    list_root_idx: usize,
    path_names: &[String],
    virtual_file_schema: &Schema,
) -> DFResult<PhysicalExprRef> {
    let root_col: PhysicalExprRef = Arc::new(Column::new(&path_names[0], list_root_idx));
    if path_names.len() == 1 {
        return Ok(root_col);
    }
    let mut args: Vec<PhysicalExprRef> = Vec::with_capacity(path_names.len());
    args.push(root_col);
    for step in &path_names[1..] {
        args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(
            step.clone(),
        )))));
    }
    Ok(Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(GetFieldFunc::new())),
        args,
        virtual_file_schema,
        Arc::new(ConfigOptions::new()),
    )?))
}

/// Evaluates `pure_elem_expr` (referencing ONLY `(list_root_idx, list_subpath)`) on a 1-row batch
/// where the unnested element is `NULL`.
///
/// Returns `true` iff the predicate deterministically evaluates without error to `false` or `NULL`
/// (proving `FilterExec` rejects all null-preserved rows).
fn proves_null_element_rejected(
    pure_elem_expr: &PhysicalExprRef,
    list_root_idx: usize,
    list_subpath: &[String],
    unnest_elem_field: &Field,
) -> bool {
    if is_volatile(pure_elem_expr)
        || DynamicFilterTracking::classify(pure_elem_expr).contains_dynamic_filter()
    {
        return false;
    }

    let placeholder_name = "__vortex_unnest_elem";
    let nullable_elem_field = Arc::new(
        Field::new(
            placeholder_name,
            unnest_elem_field.data_type().clone(),
            true,
        )
        .with_metadata(unnest_elem_field.metadata().clone()),
    );
    let one_col_schema = Arc::new(Schema::new(vec![nullable_elem_field]));

    let mut ok = true;
    let Ok(remapped) = Arc::clone(pure_elem_expr).transform_down(|n| {
        if let Some((root_idx, subpath)) = match_field_chain_ast(&n) {
            if root_idx == list_root_idx && subpath.starts_with(list_subpath) {
                let extra = &subpath[list_subpath.len()..];
                let base: PhysicalExprRef = Arc::new(Column::new(placeholder_name, 0));
                if extra.is_empty() {
                    return Ok(Transformed::complete(base));
                }
                let mut args = Vec::with_capacity(1 + extra.len());
                args.push(base);
                for step in extra {
                    args.push(Arc::new(Literal::new(ScalarValue::Utf8(Some(
                        step.clone(),
                    )))));
                }
                let Ok(sfe) = ScalarFunctionExpr::try_new(
                    Arc::new(ScalarUDF::from(GetFieldFunc::new())),
                    args,
                    &one_col_schema,
                    Arc::new(ConfigOptions::new()),
                ) else {
                    ok = false;
                    return Ok(Transformed::no(n));
                };
                return Ok(Transformed::complete(Arc::new(sfe) as PhysicalExprRef));
            }
            ok = false;
            return Ok(Transformed::no(n));
        }
        if n.downcast_ref::<Column>().is_some() {
            ok = false;
        }
        Ok(Transformed::no(n))
    }) else {
        return false;
    };
    if !ok {
        return false;
    }

    let null_arr = new_null_array(unnest_elem_field.data_type(), 1);
    let Ok(batch) = RecordBatch::try_new(one_col_schema, vec![null_arr]) else {
        return false;
    };
    let Ok(val) = remapped.data.evaluate(&batch) else {
        return false;
    };
    let Ok(arr) = val.into_array(1) else {
        return false;
    };
    let Some(bools) = arr.as_any().downcast_ref::<BooleanArray>() else {
        return false;
    };
    bools.is_null(0) || !bools.value(0)
}

fn is_identity_projection(
    leftover: &ProjectionExprs,
    scan_schema: &Schema,
    output_schema: &Schema,
) -> bool {
    if scan_schema.fields().len() != output_schema.fields().len()
        || leftover.as_ref().len() != output_schema.fields().len()
    {
        return false;
    }
    for (idx, p) in leftover.as_ref().iter().enumerate() {
        let Some(col) = p.expr.downcast_ref::<Column>() else {
            return false;
        };
        if col.index() != idx
            || p.alias != *output_schema.field(idx).name()
            || scan_schema.field(idx).name() != output_schema.field(idx).name()
            || scan_schema.field(idx).data_type() != output_schema.field(idx).data_type()
        {
            return false;
        }
    }
    true
}

struct PreUnnestContext {
    cur_to_file: Vec<PhysicalExprRef>,
    parent_filter_exprs: Vec<Expression>,
    dynamic_parent_filters: Vec<PhysicalExprRef>,
    parent_pruning_parts: Vec<PhysicalExprRef>,
}

fn check_chain_guards(chain: &MatchedUnnestChain<'_>) -> bool {
    let MatchedUnnestChain {
        top_node,
        outer_filter,
        unnest,
        inner_filter,
        fsc,
        vx,
        ..
    } = chain;

    if !vx.inner().options().predicate_pushdown
        || !vx.inner().table_schema().table_partition_cols().is_empty()
        || fsc.limit.is_some()
        || vx.inner().is_ordered()
        || !fsc.output_ordering.is_empty()
        || vx.file_id_map.is_some()
    {
        return false;
    }
    if !matches!(
        top_node.output_partitioning(),
        Partitioning::UnknownPartitioning(_) | Partitioning::RoundRobinBatch(_)
    ) {
        return false;
    }
    if fsc
        .file_groups
        .iter()
        .flat_map(|g| g.iter())
        .any(|f| f.extensions.get::<VortexAccessPlan>().is_some())
    {
        return false;
    }
    if !unnest.struct_column_indices().is_empty() || unnest.list_column_indices().len() != 1 {
        return false;
    }
    let list_unnest = unnest.list_column_indices()[0];
    if list_unnest.depth != 1
        || unnest.options().recursions.len() > 1
        || unnest.options().recursions.iter().any(|r| r.depth != 1)
        || unnest.schema().fields().len() != unnest.input().schema().fields().len()
    {
        return false;
    }
    !inner_filter.is_some_and(|f| f.fetch().is_some())
        && !outer_filter.is_some_and(|f| f.fetch().is_some())
        && !has_divergent_cached_file_schema(fsc, vx)
}

fn datatype_matches_modulo_nullability(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::Struct(fa), DataType::Struct(fb)) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb.iter()).all(|(la, lb)| {
                    la.name() == lb.name()
                        && datatype_matches_modulo_nullability(la.data_type(), lb.data_type())
                })
        }
        (DataType::List(ea), DataType::List(eb))
        | (DataType::LargeList(ea), DataType::LargeList(eb))
        | (DataType::ListView(ea), DataType::ListView(eb))
        | (DataType::LargeListView(ea), DataType::LargeListView(eb)) => {
            ea.name() == eb.name()
                && datatype_matches_modulo_nullability(ea.data_type(), eb.data_type())
        }
        (DataType::FixedSizeList(ea, sa), DataType::FixedSizeList(eb, sb)) => {
            sa == sb
                && ea.name() == eb.name()
                && datatype_matches_modulo_nullability(ea.data_type(), eb.data_type())
        }
        _ => a == b,
    }
}

fn schema_requires_adaptation(
    logical: &Schema,
    physical: &Schema,
    referenced_cols: &HashSet<String>,
) -> bool {
    for col_name in referenced_cols {
        let Ok(logical_field) = logical.field_with_name(col_name) else {
            continue;
        };
        let Ok(phys_field) = physical.field_with_name(col_name) else {
            return true;
        };
        if !datatype_matches_modulo_nullability(logical_field.data_type(), phys_field.data_type()) {
            return true;
        }
    }
    false
}

fn has_divergent_cached_file_schema(fsc: &FileScanConfig, vx: &ScandalVortexSource) -> bool {
    let unified_schema = vx.inner().table_schema().file_schema();
    let mut referenced_cols: HashSet<String> = HashSet::new();
    for pe in vx.inner().projection_exprs().as_ref() {
        for col in collect_columns(&pe.expr) {
            referenced_cols.insert(col.name().to_string());
        }
    }
    for pred in [vx.inner().full_predicate(), vx.inner().vortex_predicate()]
        .into_iter()
        .flatten()
    {
        for col in collect_columns(pred) {
            referenced_cols.insert(col.name().to_string());
        }
    }
    if referenced_cols.is_empty() {
        return false;
    }

    let store_caches = vx.inner().store_caches().get(&fsc.object_store_url);
    for file in fsc.file_groups.iter().flat_map(|g| g.iter()) {
        if let Some(caches) = &store_caches
            && let Some(entry) = caches.file_schemas().get(&file.object_meta.location)
            && entry.value().0.matches_meta(&file.object_meta)
            && schema_requires_adaptation(unified_schema, &entry.value().1, &referenced_cols)
        {
            return true;
        }
        if let Some(meta_cache) = vx.inner().file_metadata_cache()
            && let Some(entry) = meta_cache.get(file.path())
            && is_cached_metadata_valid(&entry, &file.object_meta)
            && let Some(vx_meta) = entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedVortexMetadata>()
        {
            let Ok(phys_schema) = calculate_physical_schema(
                vx_meta.footer().dtype(),
                unified_schema,
                &vx.inner().session().arrow(),
            ) else {
                return true;
            };
            if schema_requires_adaptation(unified_schema, &phys_schema, &referenced_cols) {
                return true;
            }
        }
    }
    false
}

fn extract_pre_unnest_context(
    vx: &ScandalVortexSource,
    inner_proj: Option<&ProjectionExec>,
    inner_filter: Option<&FilterExec>,
) -> DFResult<Option<PreUnnestContext>> {
    let file_schema = vx.inner().table_schema().file_schema();
    let mut cur_to_file: Vec<PhysicalExprRef> = vx
        .inner()
        .projection_exprs()
        .as_ref()
        .iter()
        .map(|p| Arc::clone(&p.expr))
        .collect();
    if cur_to_file.iter().any(contains_special_scan_leaf) {
        return Ok(None);
    }

    if let Some(ip) = inner_proj {
        let mut next = Vec::with_capacity(ip.expr().len());
        for pe in ip.expr() {
            let Some(sub) = substitute_columns(&pe.expr, &cur_to_file)? else {
                return Ok(None);
            };
            if contains_special_scan_leaf(&sub) || is_volatile(&sub) {
                return Ok(None);
            }
            next.push(sub);
        }
        cur_to_file = next;
    }

    let mut parent_filter_exprs: Vec<Expression> = Vec::new();
    let mut dynamic_parent_filters: Vec<PhysicalExprRef> = Vec::new();
    let mut parent_pruning_parts: Vec<PhysicalExprRef> = Vec::new();

    if let Some(full) = vx.inner().full_predicate() {
        if contains_special_scan_leaf(full) {
            return Ok(None);
        }
        parent_pruning_parts.push(Arc::clone(full));
    }

    match (vx.inner().full_predicate(), vx.inner().vortex_predicate()) {
        (None, None) => {}
        (Some(full), Some(vx_pred)) => {
            let full_conj = split_conjunction(full);
            let vx_conj = split_conjunction(vx_pred);
            if full_conj.len() != vx_conj.len() {
                return Ok(None);
            }
            for c in vx_conj {
                if DynamicFilterTracking::classify(c).contains_dynamic_filter() {
                    dynamic_parent_filters.push(Arc::clone(c));
                } else {
                    let Some(conv) = vx.inner().expression_converter().try_convert(c, file_schema)? else {
                        return Ok(None);
                    };
                    parent_filter_exprs.push(conv);
                }
            }
        }
        _ => return Ok(None),
    }

    if let Some(iflt) = inner_filter {
        let Some(inlined_pred) = substitute_columns(iflt.predicate(), &cur_to_file)? else {
            return Ok(None);
        };
        if contains_special_scan_leaf(&inlined_pred) || is_volatile(&inlined_pred) {
            return Ok(None);
        }
        parent_pruning_parts.push(Arc::clone(&inlined_pred));
        for c in split_conjunction(&inlined_pred) {
            if DynamicFilterTracking::classify(c).contains_dynamic_filter() {
                return Ok(None);
            }
            let Some(conv) = vx.inner().expression_converter().try_convert(c, file_schema)? else {
                return Ok(None);
            };
            parent_filter_exprs.push(conv);
        }
        if let Some(proj_indices) = iflt.projection() {
            let mut projected = Vec::with_capacity(proj_indices.len());
            for &idx in proj_indices.iter() {
                let Some(e) = cur_to_file.get(idx) else {
                    return Ok(None);
                };
                projected.push(Arc::clone(e));
            }
            cur_to_file = projected;
        }
    }

    Ok(Some(PreUnnestContext {
        cur_to_file,
        parent_filter_exprs,
        dynamic_parent_filters,
        parent_pruning_parts,
    }))
}

#[expect(clippy::too_many_arguments)]
fn partition_outer_filter_conjuncts(
    pred: &PhysicalExprRef,
    vx: &ScandalVortexSource,
    file_schema: &Schema,
    virtual_file_schema: &Schema,
    list_root_idx: usize,
    list_path_names: &[String],
    effective_null_handling: UnnestNullHandling,
    parent_filter_exprs: &mut Vec<Expression>,
    parent_pruning_parts: &mut Vec<PhysicalExprRef>,
    element_filter_exprs: &mut Vec<Expression>,
    post_filter_exprs: &mut Vec<Expression>,
    residual_filter_conjuncts: &mut Vec<PhysicalExprRef>,
) -> DFResult<()> {
    let list_subpath = &list_path_names[1..];
    let elem_root_ref = list_path_names
        .iter()
        .fold(root(), |acc, step| get_item(step.as_str(), acc));

    for c in split_conjunction(pred) {
        if is_volatile(c) || DynamicFilterTracking::classify(c).contains_dynamic_filter() {
            residual_filter_conjuncts.push(Arc::clone(c));
            continue;
        }
        let (uses_elem, uses_parent) = classify_virtual_expr_refs(c, list_root_idx, list_subpath);

        if !uses_elem {
            if let Some(vx_parent) = vx.inner().expression_converter().try_convert(c, file_schema)? {
                if is_infallible(&vx_parent) {
                    parent_filter_exprs.push(vx_parent);
                    parent_pruning_parts.push(Arc::clone(c));
                } else {
                    post_filter_exprs.push(vx_parent);
                }
            } else {
                residual_filter_conjuncts.push(Arc::clone(c));
            }
        } else if !uses_parent {
            if let Some(vx_virt) = vx
                .inner()
                .expression_converter()
                .try_convert(c, virtual_file_schema)?
            {
                let vx_elem = replace(vx_virt.clone(), &elem_root_ref, root());
                if effective_null_handling == UnnestNullHandling::Drop && is_infallible(&vx_elem) {
                    element_filter_exprs.push(vx_elem);
                } else {
                    post_filter_exprs.push(vx_virt);
                }
            } else {
                residual_filter_conjuncts.push(Arc::clone(c));
            }
        } else if let Some(vx_virt) = vx
            .inner()
            .expression_converter()
            .try_convert(c, virtual_file_schema)?
        {
            post_filter_exprs.push(vx_virt);
        } else {
            residual_filter_conjuncts.push(Arc::clone(c));
        }
    }
    Ok(())
}

fn try_rewrite_unnest_chain(
    node: &Arc<dyn ExecutionPlan>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(chain) = match_unnest_chain(node) else {
        return Ok(None);
    };
    if !check_chain_guards(&chain) {
        return Ok(None);
    }

    let MatchedUnnestChain {
        top_node,
        outer_proj,
        outer_filter,
        mid_proj,
        unnest,
        inner_filter,
        inner_proj,
        fsc,
        vx,
    } = chain;

    let Some(PreUnnestContext {
        cur_to_file,
        mut parent_filter_exprs,
        dynamic_parent_filters,
        mut parent_pruning_parts,
    }) = extract_pre_unnest_context(&vx, inner_proj, inner_filter)?
    else {
        return Ok(None);
    };

    let file_schema = vx.inner().table_schema().file_schema();
    let list_unnest = unnest.list_column_indices()[0];
    let unnest_idx = list_unnest.index_in_input_schema;
    let Some(list_in_expr) = cur_to_file.get(unnest_idx) else {
        return Ok(None);
    };
    let Some((list_root_idx, list_path_names, list_leaf_field)) =
        extract_struct_field_chain(list_in_expr, file_schema)
    else {
        return Ok(None);
    };
    if !is_supported_arrow_list_type(list_leaf_field.data_type()) {
        return Ok(None);
    }
    let list_subpath = &list_path_names[1..];
    for (i, expr) in cur_to_file.iter().enumerate() {
        if i != unnest_idx && !expr_disjoint_from_list_path(expr, list_root_idx, list_subpath) {
            return Ok(None);
        }
    }

    let list_path = FieldPath::from_iter(
        list_path_names
            .iter()
            .map(|s| VxField::Name(FieldName::from(s.as_str()))),
    );
    let leaf_name = list_leaf_field.name().clone();
    let unnest_elem_arrow_field = unnest.schema().field(unnest_idx).clone();

    let initial_null_handling = match unnest.options().null_handling {
        NullHandling::Drop => UnnestNullHandling::Drop,
        NullHandling::Preserve => UnnestNullHandling::PreserveNulls,
        NullHandling::PreserveAndExpandEmpty => UnnestNullHandling::PreserveNullsAndEmpty,
    };

    let prelim_elem_field = Arc::new(
        Field::new(
            leaf_name.clone(),
            unnest_elem_arrow_field.data_type().clone(),
            true,
        )
        .with_metadata(unnest_elem_arrow_field.metadata().clone()),
    );
    let Some(prelim_root_field) = replace_struct_field_recursive(
        &file_schema.fields()[list_root_idx],
        list_subpath,
        &prelim_elem_field,
    ) else {
        return Ok(None);
    };
    let mut prelim_fields: Vec<FieldRef> = file_schema.fields().iter().map(Arc::clone).collect();
    prelim_fields[list_root_idx] = prelim_root_field;
    let prelim_virtual_schema =
        Schema::new_with_metadata(prelim_fields, file_schema.metadata().clone());

    let mut post_unnest_to_virtual = cur_to_file;
    post_unnest_to_virtual[unnest_idx] =
        build_virtual_list_ref_expr(list_root_idx, &list_path_names, &prelim_virtual_schema)?;

    if let Some(mp) = mid_proj {
        let Some(mapped) = inline_proj_list(mp.expr(), &post_unnest_to_virtual)? else {
            return Ok(None);
        };
        post_unnest_to_virtual = mapped;
    }

    let inlined_outer_filter: Option<PhysicalExprRef> = if let Some(oflt) = outer_filter {
        let Some(sub) = substitute_columns(oflt.predicate(), &post_unnest_to_virtual)? else {
            return Ok(None);
        };
        if contains_special_scan_leaf(&sub) {
            return Ok(None);
        }
        if let Some(proj_indices) = oflt.projection() {
            let mut projected = Vec::with_capacity(proj_indices.len());
            for &idx in proj_indices.iter() {
                let Some(e) = post_unnest_to_virtual.get(idx) else {
                    return Ok(None);
                };
                projected.push(Arc::clone(e));
            }
            post_unnest_to_virtual = projected;
        }
        Some(sub)
    } else {
        None
    };

    let effective_null_handling = resolve_effective_null_handling(
        initial_null_handling,
        inlined_outer_filter.as_ref(),
        list_root_idx,
        list_subpath,
        &unnest_elem_arrow_field,
    );

    let elem_nullable = match effective_null_handling {
        UnnestNullHandling::Drop => match list_leaf_field.data_type() {
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::FixedSizeList(f, _) => f.is_nullable(),
            _ => unnest_elem_arrow_field.is_nullable(),
        },
        UnnestNullHandling::PreserveNulls | UnnestNullHandling::PreserveNullsAndEmpty => true,
    };
    let virtual_elem_field = Arc::new(
        Field::new(
            leaf_name,
            unnest_elem_arrow_field.data_type().clone(),
            elem_nullable,
        )
        .with_metadata(unnest_elem_arrow_field.metadata().clone()),
    );
    let Some(virtual_root_field) = replace_struct_field_recursive(
        &file_schema.fields()[list_root_idx],
        list_subpath,
        &virtual_elem_field,
    ) else {
        return Ok(None);
    };
    let mut virtual_fields: Vec<FieldRef> = file_schema.fields().iter().map(Arc::clone).collect();
    virtual_fields[list_root_idx] = virtual_root_field;
    let virtual_file_schema =
        Schema::new_with_metadata(virtual_fields, file_schema.metadata().clone());

    if list_path_names.len() > 1 && !elem_nullable {
        let exact_ref =
            build_virtual_list_ref_expr(list_root_idx, &list_path_names, &virtual_file_schema)?;
        for expr in &mut post_unnest_to_virtual {
            *expr = refresh_nested_list_ref(expr, list_root_idx, list_subpath, &exact_ref)?;
        }
    }

    let mut element_filter_exprs: Vec<Expression> = Vec::new();
    let mut post_filter_exprs: Vec<Expression> = Vec::new();
    let mut residual_filter_conjuncts: Vec<PhysicalExprRef> = Vec::new();

    if let Some(pred) = &inlined_outer_filter {
        partition_outer_filter_conjuncts(
            pred,
            &vx,
            file_schema,
            &virtual_file_schema,
            list_root_idx,
            &list_path_names,
            effective_null_handling,
            &mut parent_filter_exprs,
            &mut parent_pruning_parts,
            &mut element_filter_exprs,
            &mut post_filter_exprs,
            &mut residual_filter_conjuncts,
        )?;
    }

    let target_output_schema = top_node.schema();
    let Some(final_proj_exprs) =
        build_final_proj_exprs(outer_proj, &post_unnest_to_virtual, &target_output_schema)?
    else {
        return Ok(None);
    };

    let residual_pred =
        (!residual_filter_conjuncts.is_empty()).then(|| conjunction(residual_filter_conjuncts));
    let proj_set = ProjectionExprs::new(final_proj_exprs.clone());
    let ProcessedProjection {
        scan_projection,
        scan_reference_schema,
        leftover_projection,
    } = if let Some(res) = &residual_pred {
        raw_projection(&virtual_file_schema, proj_set, Some(res))?
    } else if vx.inner().options().projection_pushdown {
        vx.inner().expression_converter().split_projection(
            proj_set,
            &virtual_file_schema,
            &target_output_schema,
        )?
    } else {
        vx.inner()
            .expression_converter()
            .no_pushdown_projection(proj_set, &virtual_file_schema)?
    };
    let leftover_projection = leftover_projection
        .try_map_exprs(|expr| reassign_expr_columns(expr, &scan_reference_schema))?;
    let remapped_residual = residual_pred
        .map(|expr| reassign_expr_columns(expr, &scan_reference_schema))
        .transpose()?;

    let identity_leftover = remapped_residual.is_none()
        && is_identity_projection(
            &leftover_projection,
            &scan_reference_schema,
            &target_output_schema,
        );
    let post_transform = if identity_leftover {
        None
    } else {
        let raw_schema = Arc::new(scan_reference_schema);
        let raw_struct_field = Field::new_struct("", raw_schema.fields().clone(), false);
        let projector = Arc::new(leftover_projection.make_projector(&raw_schema)?);
        Some(PostScanTransform {
            raw_schema,
            raw_struct_field,
            residual_filter: remapped_residual,
            projector,
        })
    };

    let mut exec_eq_props = top_node.equivalence_properties().clone();
    exec_eq_props.clear_orderings();
    exec_eq_props.clear_per_partition_constants();

    let output_col_to_parent_file_expr: Vec<Option<PhysicalExprRef>> = final_proj_exprs
        .iter()
        .map(|pe| {
            let (uses_elem, _) = classify_virtual_expr_refs(&pe.expr, list_root_idx, list_subpath);
            (!uses_elem
                && !is_volatile(&pe.expr)
                && expr_disjoint_from_list_path(&pe.expr, list_root_idx, list_subpath))
            .then(|| Arc::clone(&pe.expr))
        })
        .collect();

    let out_partitions = top_node.output_partitioning().partition_count().max(1);
    let parent_pruning_predicate =
        (!parent_pruning_parts.is_empty()).then(|| conjunction(parent_pruning_parts));

    let unnest_exec: Arc<dyn ExecutionPlan> = Arc::new(VortexUnnestExec::new(
        Arc::clone(&target_output_schema),
        exec_eq_props,
        out_partitions,
        vx,
        fsc.object_store_url.clone(),
        fsc.file_groups.clone(),
        list_path,
        effective_null_handling,
        parent_filter_exprs,
        dynamic_parent_filters,
        parent_pruning_predicate,
        element_filter_exprs,
        post_filter_exprs,
        scan_projection,
        post_transform,
        output_col_to_parent_file_expr,
    ));

    Ok(Some(unnest_exec))
}

fn inline_proj_list(
    proj_exprs: &[ProjectionExpr],
    mapping: &[PhysicalExprRef],
) -> DFResult<Option<Vec<PhysicalExprRef>>> {
    let mut out = Vec::with_capacity(proj_exprs.len());
    for pe in proj_exprs {
        let Some(sub) = substitute_columns(&pe.expr, mapping)? else {
            return Ok(None);
        };
        if contains_special_scan_leaf(&sub) {
            return Ok(None);
        }
        out.push(sub);
    }
    Ok(Some(out))
}

fn resolve_effective_null_handling(
    initial: UnnestNullHandling,
    inlined_outer_filter: Option<&PhysicalExprRef>,
    list_root_idx: usize,
    list_subpath: &[String],
    unnest_elem_arrow_field: &Field,
) -> UnnestNullHandling {
    if initial == UnnestNullHandling::Drop {
        return initial;
    }
    let Some(pred) = inlined_outer_filter else {
        return initial;
    };
    for c in split_conjunction(pred) {
        let (uses_elem, uses_parent) = classify_virtual_expr_refs(c, list_root_idx, list_subpath);
        if uses_elem
            && !uses_parent
            && proves_null_element_rejected(c, list_root_idx, list_subpath, unnest_elem_arrow_field)
        {
            return UnnestNullHandling::Drop;
        }
    }
    initial
}

fn build_final_proj_exprs(
    outer_proj: Option<&ProjectionExec>,
    post_unnest_to_virtual: &[PhysicalExprRef],
    target_output_schema: &SchemaRef,
) -> DFResult<Option<Vec<ProjectionExpr>>> {
    if let Some(op) = outer_proj {
        let mut out = Vec::with_capacity(op.expr().len());
        for pe in op.expr() {
            let Some(sub) = substitute_columns(&pe.expr, post_unnest_to_virtual)? else {
                return Ok(None);
            };
            if contains_special_scan_leaf(&sub) {
                return Ok(None);
            }
            out.push(ProjectionExpr::new(sub, pe.alias.clone()));
        }
        return Ok(Some(out));
    }
    if post_unnest_to_virtual.len() != target_output_schema.fields().len() {
        return Ok(None);
    }
    Ok(Some(
        post_unnest_to_virtual
            .iter()
            .enumerate()
            .map(|(idx, expr)| {
                ProjectionExpr::new(Arc::clone(expr), target_output_schema.field(idx).name())
            })
            .collect(),
    ))
}

fn refresh_nested_list_ref(
    expr: &PhysicalExprRef,
    list_root_idx: usize,
    list_subpath: &[String],
    exact_ref: &PhysicalExprRef,
) -> DFResult<PhysicalExprRef> {
    Ok(Arc::clone(expr)
        .transform_down(|n| {
            if let Some((root_idx, subpath)) = match_field_chain_ast(&n)
                && root_idx == list_root_idx
                && subpath == list_subpath
            {
                return Ok(Transformed::complete(Arc::clone(exact_ref)));
            }
            Ok(Transformed::no(n))
        })?
        .data)
}

#[derive(Clone)]
struct PostScanTransform {
    raw_schema: SchemaRef,
    raw_struct_field: Field,
    residual_filter: Option<PhysicalExprRef>,
    projector: Arc<Projector>,
}

struct FileCoverageCheck {
    generation: ObjectGeneration,
    size: u64,
    unsplit_count: usize,
    ranges: Vec<(u64, u64)>,
}

impl FileCoverageCheck {
    fn covers_full_file(mut self) -> bool {
        if self.unsplit_count == 1 && self.ranges.is_empty() {
            return true;
        }
        if self.unsplit_count != 0 || self.ranges.is_empty() {
            return false;
        }
        self.ranges.sort_unstable_by_key(|&(s, e)| (s, e));
        let mut cursor = 0u64;
        for (s, e) in self.ranges {
            if s != cursor {
                return false;
            }
            cursor = e;
        }
        cursor == self.size
    }
}

fn record_file_coverage(
    file: &PartitionedFile,
    file_set: &mut HashSet<ObjectPath>,
    distinct_files: &mut Vec<PartitionedFile>,
    per_file: &mut HashMap<ObjectPath, FileCoverageCheck>,
) -> bool {
    let size = file.object_meta.size;
    if size == 0 || file.extensions.get::<VortexAccessPlan>().is_some() {
        return false;
    }
    let generation = ObjectGeneration::from_meta(&file.object_meta);
    let path = &file.object_meta.location;
    if file_set.insert(path.clone()) {
        let mut unsplit = file.clone();
        unsplit.range = None;
        distinct_files.push(unsplit);
    }
    let entry = per_file
        .entry(path.clone())
        .or_insert_with(|| FileCoverageCheck {
            generation: generation.clone(),
            size,
            unsplit_count: 0,
            ranges: Vec::new(),
        });
    if entry.size != size || entry.generation != generation {
        return false;
    }
    match &file.range {
        None => {
            if !entry.ranges.is_empty() || entry.unsplit_count > 0 {
                return false;
            }
            entry.unsplit_count = 1;
        }
        Some(range) => {
            if entry.unsplit_count > 0 || range.start < 0 || range.end < range.start {
                return false;
            }
            let Ok(start) = u64::try_from(range.start) else {
                return false;
            };
            let Ok(end) = u64::try_from(range.end) else {
                return false;
            };
            if end > size {
                return false;
            }
            entry.ranges.push((start, end));
        }
    }
    true
}

/// Collapses full-file byte-range splits back into whole `PartitionedFile` entries so all workers
/// can share one work-stealing `Scan` and file-level `VortexFileZoneSource`.
///
/// Mirrors `collect_distinct_full_files` in `scan_v3.rs`: rejects zero-sized files, mismatched
/// object generations, duplicate unsplit entries, mixed `None` + `Some(range)` entries, and
/// non-tiling partial ranges so those fall back to per-`FileGroup` execution.
pub(super) fn collapse_full_file_splits(groups: &[FileGroup]) -> Option<Vec<PartitionedFile>> {
    let mut distinct_files: Vec<PartitionedFile> = Vec::new();
    let mut file_set: HashSet<ObjectPath> = HashSet::new();
    let mut per_file: HashMap<ObjectPath, FileCoverageCheck> = HashMap::new();

    let mut group_iters: Vec<_> = groups.iter().map(|g| g.iter()).collect();
    loop {
        let mut any_in_round = false;
        for iter in &mut group_iters {
            let Some(file) = iter.next() else {
                continue;
            };
            any_in_round = true;
            if !record_file_coverage(file, &mut file_set, &mut distinct_files, &mut per_file) {
                return None;
            }
        }
        if !any_in_round {
            break;
        }
    }

    if distinct_files.is_empty()
        || !per_file
            .into_values()
            .all(FileCoverageCheck::covers_full_file)
    {
        return None;
    }
    Some(distinct_files)
}

/// Scan v3 physical execution node evaluating `Emit::Unnest` directly inside Vortex.
struct VortexUnnestExec {
    schema: SchemaRef,
    target_struct_field: Field,
    properties: Arc<PlanProperties>,
    out_partitions: usize,
    source: ScandalVortexSource,
    object_store_url: ObjectStoreUrl,
    file_groups: Vec<FileGroup>,
    whole_files: Option<Vec<PartitionedFile>>,
    list_path: FieldPath,
    null_handling: UnnestNullHandling,
    parent_filter_exprs: Vec<Expression>,
    dynamic_parent_filters: Vec<PhysicalExprRef>,
    parent_pruning_predicate: Option<PhysicalExprRef>,
    element_filter_exprs: Vec<Expression>,
    post_filter_exprs: Vec<Expression>,
    scan_projection: Expression,
    post_transform: Option<PostScanTransform>,
    output_col_to_parent_file_expr: Vec<Option<PhysicalExprRef>>,
    runs: Arc<Mutex<Vec<Weak<UnnestExecutionRun>>>>,
}

impl VortexUnnestExec {
    #[expect(clippy::too_many_arguments)]
    fn new(
        schema: SchemaRef,
        eq_properties: EquivalenceProperties,
        out_partitions: usize,
        source: ScandalVortexSource,
        object_store_url: ObjectStoreUrl,
        file_groups: Vec<FileGroup>,
        list_path: FieldPath,
        null_handling: UnnestNullHandling,
        parent_filter_exprs: Vec<Expression>,
        dynamic_parent_filters: Vec<PhysicalExprRef>,
        parent_pruning_predicate: Option<PhysicalExprRef>,
        element_filter_exprs: Vec<Expression>,
        post_filter_exprs: Vec<Expression>,
        scan_projection: Expression,
        post_transform: Option<PostScanTransform>,
        output_col_to_parent_file_expr: Vec<Option<PhysicalExprRef>>,
    ) -> Self {
        let target_struct_field = Field::new_struct("", schema.fields().clone(), false);
        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(out_partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let whole_files = collapse_full_file_splits(&file_groups);
        Self {
            schema,
            target_struct_field,
            properties,
            out_partitions,
            source,
            object_store_url,
            file_groups,
            whole_files,
            list_path,
            null_handling,
            parent_filter_exprs,
            dynamic_parent_filters,
            parent_pruning_predicate,
            element_filter_exprs,
            post_filter_exprs,
            scan_projection,
            post_transform,
            output_col_to_parent_file_expr,
            runs: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn compile_for_file(
        &self,
        file_dtype: &DType,
        session: &VortexSession,
    ) -> DFResult<Arc<Blueprint>> {
        let file_schema = Arc::clone(self.source.inner().table_schema().file_schema());
        let mut parent_parts = self.parent_filter_exprs.clone();
        for dyn_expr in &self.dynamic_parent_filters {
            parent_parts.push(convert_dynamic_filter(
                Arc::clone(dyn_expr),
                Arc::clone(&file_schema),
                Arc::clone(self.source.inner().expression_converter()),
            ));
        }

        let bound_parent_filter = and_collect(parent_parts)
            .map(|f| f.bind(file_dtype)?.optimize_recursive())
            .transpose()
            .map_err(|e| exec_datafusion_err!("Failed to bind unnest parent filter: {e}"))?;

        let elem_dtype = UnnestSpec::elem_dtype(file_dtype, &self.list_path)
            .map_err(|e| exec_datafusion_err!("Failed to resolve unnest list_path: {e}"))?;

        let file_null_handling =
            UnnestSpec::effective_null_handling(file_dtype, &self.list_path, self.null_handling)
                .map_err(|e| exec_datafusion_err!("Failed to resolve unnest null_handling: {e}"))?;

        let virtual_row_dtype =
            UnnestSpec::virtual_row_dtype(file_dtype, &self.list_path, file_null_handling)
                .map_err(|e| exec_datafusion_err!("Failed to build virtual unnest dtype: {e}"))?;

        let bound_elem_filter = and_collect(self.element_filter_exprs.iter().cloned())
            .map(|f| f.bind(&elem_dtype)?.optimize_recursive())
            .transpose()
            .map_err(|e| exec_datafusion_err!("Failed to bind unnest element filter: {e}"))?;

        let bound_post_filter = and_collect(self.post_filter_exprs.iter().cloned())
            .map(|f| f.bind(&virtual_row_dtype)?.optimize_recursive())
            .transpose()
            .map_err(|e| exec_datafusion_err!("Failed to bind unnest post_filter: {e}"))?;

        let bound_projection = self
            .scan_projection
            .bind(&virtual_row_dtype)
            .and_then(|b| b.optimize_recursive())
            .map_err(|e| exec_datafusion_err!("Failed to bind unnest projection: {e}"))?;

        let spec = UnnestSpec::new(self.list_path.clone(), bound_projection)
            .with_null_handling(file_null_handling)
            .with_element_filter(bound_elem_filter)
            .with_post_filter(bound_post_filter);

        Ok(Arc::new(
            Blueprint::compile_emit_with_session(bound_parent_filter, Emit::unnest(spec), session)
                .with_skip_unselective_dynamic(true),
        ))
    }

    fn attach_run(&self, cache_scope: &CacheScope, partition: usize) -> Arc<UnnestExecutionRun> {
        let mut guard = self.runs.lock();
        guard.retain(|w| w.strong_count() > 0);
        for weak in guard.iter() {
            if let Some(existing) = weak.upgrade()
                && existing.cache_scope.matches(cache_scope)
            {
                let mut seen = existing.seen_partitions.lock();
                if seen.insert(partition) {
                    drop(seen);
                    return existing;
                }
            }
        }

        let mut seen = HashSet::with_capacity(self.out_partitions);
        seen.insert(partition);
        let run = Arc::new(UnnestExecutionRun {
            cache_scope: cache_scope.clone(),
            seen_partitions: Mutex::new(seen),
            init: AsyncOnceCell::new(),
        });
        guard.push(Arc::downgrade(&run));
        run
    }

    fn clone_for_stream(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            target_struct_field: self.target_struct_field.clone(),
            properties: Arc::clone(&self.properties),
            out_partitions: self.out_partitions,
            source: self.source.clone(),
            object_store_url: self.object_store_url.clone(),
            file_groups: self.file_groups.clone(),
            whole_files: self.whole_files.clone(),
            list_path: self.list_path.clone(),
            null_handling: self.null_handling,
            parent_filter_exprs: self.parent_filter_exprs.clone(),
            dynamic_parent_filters: self.dynamic_parent_filters.clone(),
            parent_pruning_predicate: self.parent_pruning_predicate.clone(),
            element_filter_exprs: self.element_filter_exprs.clone(),
            post_filter_exprs: self.post_filter_exprs.clone(),
            scan_projection: self.scan_projection.clone(),
            post_transform: self.post_transform.clone(),
            output_col_to_parent_file_expr: self.output_col_to_parent_file_expr.clone(),
            runs: Arc::clone(&self.runs),
        }
    }
}

impl fmt::Debug for VortexUnnestExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexUnnestExec")
            .field("list_path", &self.list_path)
            .field("null_handling", &self.null_handling)
            .field("partitions", &self.out_partitions)
            .finish()
    }
}

const fn null_handling_label(nh: UnnestNullHandling) -> &'static str {
    match nh {
        UnnestNullHandling::Drop => "Drop",
        UnnestNullHandling::PreserveNulls => "PreserveNulls",
        UnnestNullHandling::PreserveNullsAndEmpty => "PreserveNullsAndEmpty",
    }
}

impl DisplayAs for VortexUnnestExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "VortexUnnestExec: list_path={}, null_handling={}, elem_filters={}, post_filters={}, partitions={}",
            self.list_path,
            null_handling_label(self.null_handling),
            self.element_filter_exprs.len(),
            self.post_filter_exprs.len(),
            self.out_partitions
        )
    }
}

impl ExecutionPlan for VortexUnnestExec {
    fn name(&self) -> &str {
        "VortexUnnestExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        datafusion_physical_plan::apply_expression_roots(
            self.parent_pruning_predicate
                .iter()
                .chain(self.dynamic_parent_filters.iter()),
            f,
        )
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(exec_datafusion_err!("VortexUnnestExec expects 0 children"));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mut cloned = Self::new(
            Arc::clone(&self.schema),
            self.properties.eq_properties.clone(),
            self.out_partitions,
            self.source.clone(),
            self.object_store_url.clone(),
            self.file_groups.clone(),
            self.list_path.clone(),
            self.null_handling,
            self.parent_filter_exprs.clone(),
            self.dynamic_parent_filters.clone(),
            self.parent_pruning_predicate.clone(),
            self.element_filter_exprs.clone(),
            self.post_filter_exprs.clone(),
            self.scan_projection.clone(),
            self.post_transform.clone(),
            self.output_col_to_parent_file_expr.clone(),
        );
        cloned.whole_files = self.whole_files.clone();
        Ok(Arc::new(cloned))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if child_pushdown_result.parent_filters.is_empty()
            || !self.source.inner().options().predicate_pushdown
        {
            return Ok(FilterPushdownPropagation::all_unsupported(
                child_pushdown_result,
            ));
        }

        let file_schema = self.source.inner().table_schema().file_schema();
        let mut new_parent_exprs = self.parent_filter_exprs.clone();
        let mut new_dynamic = self.dynamic_parent_filters.clone();
        let mut new_pruning_parts: Vec<PhysicalExprRef> =
            self.parent_pruning_predicate.iter().map(Arc::clone).collect();
        let mut statuses = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut updated = false;

        for pf in &child_pushdown_result.parent_filters {
            let filter = &pf.filter;
            if contains_special_scan_leaf(filter) || is_volatile(filter) {
                statuses.push(PushedDown::No);
                continue;
            }

            let mut all_parent = true;
            let remapped = Arc::clone(filter)
                .transform(|n| {
                    if let Some(col) = n.downcast_ref::<Column>() {
                        if let Some(Some(parent_expr)) =
                            self.output_col_to_parent_file_expr.get(col.index())
                        {
                            return Ok(Transformed::yes(Arc::clone(parent_expr)));
                        }
                        all_parent = false;
                    }
                    Ok(Transformed::no(n))
                })?
                .data;

            if !all_parent {
                statuses.push(PushedDown::No);
                continue;
            }

            if DynamicFilterTracking::classify(&remapped).contains_dynamic_filter() {
                new_pruning_parts.push(Arc::clone(&remapped));
                new_dynamic.push(remapped);
                statuses.push(PushedDown::No);
                updated = true;
            } else if let Some(vx_expr) = self
                .source
                .inner()
                .expression_converter()
                .try_convert(&remapped, file_schema)?
                && is_infallible(&vx_expr)
            {
                new_pruning_parts.push(remapped);
                new_parent_exprs.push(vx_expr);
                statuses.push(PushedDown::Yes);
                updated = true;
            } else {
                statuses.push(PushedDown::No);
            }
        }

        if !updated {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                statuses,
            ));
        }

        let new_pruning = (!new_pruning_parts.is_empty()).then(|| conjunction(new_pruning_parts));
        let new_exec = Arc::new(Self::new(
            Arc::clone(&self.schema),
            self.properties.eq_properties.clone(),
            self.out_partitions,
            self.source.clone(),
            self.object_store_url.clone(),
            self.file_groups.clone(),
            self.list_path.clone(),
            self.null_handling,
            new_parent_exprs,
            new_dynamic,
            new_pruning,
            self.element_filter_exprs.clone(),
            self.post_filter_exprs.clone(),
            self.scan_projection.clone(),
            self.post_transform.clone(),
            self.output_col_to_parent_file_expr.clone(),
        )) as Arc<dyn ExecutionPlan>;

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(statuses)
                .with_updated_node(new_exec),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if self.whole_files.is_some() {
            let (reader_factory, cache_scope, caches, v3_caches) =
                resolve_store_and_caches(&self.source, &self.object_store_url, &context)?;
            let run = self.attach_run(&cache_scope, partition);
            let exec_arc = Arc::new(self.clone_for_stream());
            let schema = Arc::clone(&self.schema);
            let s = stream::try_unfold(
                SharedUnnestWorkerState::Uninitialized(Box::new(PendingSharedWorker {
                    exec: exec_arc,
                    run,
                    partition,
                    reader_factory,
                    cache_scope,
                    caches,
                    v3_caches,
                })),
                next_shared_unnest_batch,
            );
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, s)));
        }

        let files = self
            .file_groups
            .get(partition)
            .map(|g| g.files().to_vec())
            .unwrap_or_default();
        let state = PerGroupUnnestState {
            exec: Arc::new(self.clone_for_stream()),
            files: files.into_iter(),
            partition,
            context,
            resolved: None,
            active_file: None,
        };
        let s = stream::try_unfold(state, next_per_group_unnest_batch);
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

struct UnnestExecutionRun {
    cache_scope: CacheScope,
    seen_partitions: Mutex<HashSet<usize>>,
    init: AsyncOnceCell<InitializedUnnestScan>,
}

struct SharedScanHandle {
    scan: Arc<Scan>,
    io_poller: Arc<SharedIoPoller>,
    session: VortexSession,
}

impl Drop for SharedScanHandle {
    fn drop(&mut self) {
        self.scan.cancel();
    }
}

enum InitializedUnnestScan {
    Empty,
    Unified(Arc<SharedScanHandle>),
    Queue {
        files: Mutex<VecDeque<PartitionedFile>>,
        reader_factory: Arc<dyn VortexReaderFactory>,
        cache_scope: CacheScope,
        caches: StoreCaches,
        v3_caches: V3StoreCaches,
    },
}

struct PendingSharedWorker {
    exec: Arc<VortexUnnestExec>,
    run: Arc<UnnestExecutionRun>,
    partition: usize,
    reader_factory: Arc<dyn VortexReaderFactory>,
    cache_scope: CacheScope,
    caches: StoreCaches,
    v3_caches: V3StoreCaches,
}

struct ActiveSharedWorker {
    exec: Arc<VortexUnnestExec>,
    _run: Arc<UnnestExecutionRun>,
    handle: Arc<SharedScanHandle>,
    worker: Worker,
    exec_ctx: ExecutionCtx,
}

enum SharedUnnestWorkerState {
    Uninitialized(Box<PendingSharedWorker>),
    Unified(ActiveSharedWorker),
    Queue {
        exec: Arc<VortexUnnestExec>,
        run: Arc<UnnestExecutionRun>,
        partition: usize,
        active_file: Option<ActivePerFileWorker>,
    },
    Done,
}

async fn init_shared_unnest_scan(
    exec: &VortexUnnestExec,
    reader_factory: Arc<dyn VortexReaderFactory>,
    cache_scope: CacheScope,
    caches: StoreCaches,
    v3_caches: V3StoreCaches,
) -> DFResult<InitializedUnnestScan> {
    let Some(whole_files) = &exec.whole_files else {
        return Ok(InitializedUnnestScan::Empty);
    };
    if whole_files.is_empty() {
        return Ok(InitializedUnnestScan::Empty);
    }

    let unified_file_schema = Arc::clone(exec.source.inner().table_schema().file_schema());
    let pred_errors = MetricBuilder::new(exec.source.inner().df_metrics())
        .with_category(MetricCategory::Rows)
        .global_counter("num_predicate_creation_errors");

    let mut surviving = Vec::with_capacity(whole_files.len());
    for file in whole_files {
        if let Some(pred) = &exec.parent_pruning_predicate
            && let Some(mut pruner) = FilePruner::try_new(
                Arc::clone(pred),
                &unified_file_schema,
                file,
                pred_errors.clone(),
                None,
            )
            && pruner.should_prune_initial().await?
        {
            continue;
        }
        surviving.push(file.clone());
    }

    if surviving.is_empty() {
        return Ok(InitializedUnnestScan::Empty);
    }

    let mut opened = Vec::with_capacity(surviving.len());
    for (idx, file) in surviving.iter().enumerate() {
        let (vxf, reader) =
            open_vortex_file_for_opt(&exec.source, &reader_factory, &cache_scope, file, idx)
                .await?;
        if vxf.row_count() > 0 {
            opened.push((file.clone(), vxf, reader));
        }
    }
    if opened.is_empty() {
        return Ok(InitializedUnnestScan::Empty);
    }

    let first_dtype = opened[0].1.dtype().clone();
    let homogeneous = opened.iter().all(|(_, vxf, _)| vxf.dtype() == &first_dtype);

    if homogeneous {
        let session = opened[0].1.session().clone();
        let blueprint = exec.compile_for_file(&first_dtype, &session)?;
        let query_plan = VortexQueryPlan::from_blueprint(Arc::clone(&blueprint), &first_dtype);

        let effective_workers = exec
            .out_partitions
            .max(get_available_parallelism().unwrap_or(1));
        let budget = session.scan_budget().unwrap_or_else(|| {
            SegmentBudget::new((64 * 1024 * 1024).max(effective_workers * 32 * 1024 * 1024))
        });
        let limits = session.scan_io_limits().unwrap_or_default();
        let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
        let io_driver = Arc::new(VortexReadAtDriver::new());

        let single_canonical_slots = (opened.len() == 1).then(|| {
            let st = shared_scan_v3_state(&v3_caches.scan_v3_states, &opened[0].0.object_meta);
            Arc::clone(st.canonical_slots())
        });

        let mut file_plans = Vec::with_capacity(opened.len());
        let mut total_rows: u64 = 0;
        for (file, vxf, reader) in opened {
            let object_id = io_driver.register_on(
                &scheduler,
                file.object_meta.location.as_ref(),
                reader,
                Some(file.object_meta.size),
            );
            let shared_state = shared_scan_v3_state(&v3_caches.scan_v3_states, &file.object_meta);
            let segment_source = shared_segment_source(
                caches.segment_sources(),
                &file.object_meta,
                vxf.scan_file().segments,
            );
            let mut plan = query_plan
                .lower_file_with_selection(
                    &vxf,
                    vxf.session(),
                    segment_source,
                    object_id,
                    None,
                    SelectionDeletes::KeepAll,
                    shared_state,
                )
                .map_err(|e| exec_datafusion_err!("Failed to lower Vortex file for unnest: {e}"))?;

            if vxf.footer().statistics().is_some() {
                plan = Arc::new(Plan::Indexed {
                    data: plan,
                    evidence: Arc::new(VortexFileZoneSource::new(
                        vxf.row_count(),
                        vxf.footer().statistics().cloned().map(Arc::new),
                        first_dtype.clone(),
                    )),
                });
            }
            total_rows = total_rows.saturating_add(plan.row_count());
            file_plans.push(plan);
        }

        let io_poller = SharedIoPoller::for_scheduler(Arc::clone(&scheduler), io_driver);
        let root_plan = if file_plans.len() == 1 {
            file_plans.swap_remove(0)
        } else {
            Arc::new(Plan::Concat {
                row_count: total_rows,
                dtype: first_dtype,
                children: file_plans,
            })
        };

        let mut scan_builder =
            Scan::open_with_scheduler(root_plan, blueprint, scheduler, OrderMode::Unordered)
                .with_session(session.clone())
                .with_expected_workers(exec.out_partitions);
        if let Some(slots) = single_canonical_slots {
            scan_builder = scan_builder.with_canonical_slots(slots);
        }

        return Ok(InitializedUnnestScan::Unified(Arc::new(SharedScanHandle {
            scan: Arc::new(scan_builder),
            io_poller,
            session,
        })));
    }

    Ok(InitializedUnnestScan::Queue {
        files: Mutex::new(VecDeque::from(surviving)),
        reader_factory,
        cache_scope,
        caches,
        v3_caches,
    })
}

fn convert_unnest_chunk(
    chunk: ArrayRef,
    exec: &VortexUnnestExec,
    exec_ctx: &mut ExecutionCtx,
) -> DFResult<RecordBatch> {
    let num_rows = chunk.len();
    if num_rows == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(&exec.schema)));
    }

    if let Some(post) = &exec.post_transform {
        let mut raw_batch = if post.raw_schema.fields().is_empty() {
            RecordBatch::try_new_with_options(
                Arc::clone(&post.raw_schema),
                Vec::new(),
                &RecordBatchOptions::new().with_row_count(Some(num_rows)),
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
        } else {
            let arrow = chunk
                .execute_arrow(Some(&post.raw_struct_field), exec_ctx)
                .map_err(|e| exec_datafusion_err!("Failed to export unnest batch to Arrow: {e}"))?;
            let cols = arrow.as_struct().columns().to_vec();
            RecordBatch::try_new_with_options(
                Arc::clone(&post.raw_schema),
                cols,
                &RecordBatchOptions::new().with_row_count(Some(num_rows)),
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
        };

        if let Some(pred) = &post.residual_filter {
            raw_batch = batch_filter(&raw_batch, pred)?;
            if raw_batch.num_rows() == 0 {
                return Ok(RecordBatch::new_empty(Arc::clone(&exec.schema)));
            }
        }

        let projected = post.projector.project_batch(&raw_batch)?;
        return RecordBatch::try_new_with_options(
            Arc::clone(&exec.schema),
            projected.columns().to_vec(),
            &RecordBatchOptions::new().with_row_count(Some(projected.num_rows())),
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None));
    }

    if exec.schema.fields().is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(&exec.schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None));
    }

    let arrow = chunk
        .execute_arrow(Some(&exec.target_struct_field), exec_ctx)
        .map_err(|e| exec_datafusion_err!("Failed to export unnest batch to Arrow: {e}"))?;
    let columns = arrow.as_struct().columns().to_vec();
    RecordBatch::try_new_with_options(
        Arc::clone(&exec.schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

async fn wait_on_poller(waiter: scandal::sync::Waiter, poller: Arc<SharedIoPoller>) {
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

async fn next_shared_unnest_batch(
    mut state: SharedUnnestWorkerState,
) -> DFResult<Option<(RecordBatch, SharedUnnestWorkerState)>> {
    if let SharedUnnestWorkerState::Uninitialized(pending) = state {
        let PendingSharedWorker {
            exec,
            run,
            partition,
            reader_factory,
            cache_scope,
            caches,
            v3_caches,
        } = *pending;
        let initialized = run
            .init
            .get_or_try_init(|| {
                init_shared_unnest_scan(&exec, reader_factory, cache_scope, caches, v3_caches)
            })
            .await?;

        state = match initialized {
            InitializedUnnestScan::Empty => SharedUnnestWorkerState::Done,
            InitializedUnnestScan::Unified(handle) => {
                let worker = handle.scan.worker();
                let exec_ctx = ExecutionCtx::new(handle.session.clone());
                SharedUnnestWorkerState::Unified(ActiveSharedWorker {
                    exec,
                    _run: Arc::clone(&run),
                    handle: Arc::clone(handle),
                    worker,
                    exec_ctx,
                })
            }
            InitializedUnnestScan::Queue { .. } => SharedUnnestWorkerState::Queue {
                exec,
                run,
                partition,
                active_file: None,
            },
        };
    }

    loop {
        match &mut state {
            SharedUnnestWorkerState::Done | SharedUnnestWorkerState::Uninitialized(_) => {
                return Ok(None);
            }
            SharedUnnestWorkerState::Unified(active) => loop {
                let step = {
                    let mut executor = PollerExecutor(&active.handle.io_poller);
                    active
                        .worker
                        .drive(&mut active.exec_ctx, &mut executor)
                        .map_err(|e| exec_datafusion_err!("Scan v3 unnest worker error: {e}"))?
                };
                match step {
                    DriveStep::Batch(chunk) => {
                        let rb = convert_unnest_chunk(chunk, &active.exec, &mut active.exec_ctx)?;
                        if rb.num_rows() > 0 {
                            return Ok(Some((rb, state)));
                        }
                    }
                    DriveStep::Blocked(waiter) => {
                        wait_on_poller(waiter, Arc::clone(&active.handle.io_poller)).await;
                    }
                    DriveStep::Done => {
                        return Ok(None);
                    }
                }
            },
            SharedUnnestWorkerState::Queue {
                exec,
                run,
                partition,
                active_file,
            } => {
                if let Some(active) = active_file {
                    loop {
                        let step = {
                            let mut executor = PollerExecutor(&active.file_io.io_poller);
                            active
                                .worker
                                .drive(&mut active.exec_ctx, &mut executor)
                                .map_err(|e| {
                                    exec_datafusion_err!("Scan v3 unnest worker error: {e}")
                                })?
                        };
                        match step {
                            DriveStep::Batch(chunk) => {
                                let rb = convert_unnest_chunk(chunk, exec, &mut active.exec_ctx)?;
                                if rb.num_rows() > 0 {
                                    return Ok(Some((rb, state)));
                                }
                            }
                            DriveStep::Blocked(waiter) => {
                                wait_on_poller(waiter, Arc::clone(&active.file_io.io_poller)).await;
                            }
                            DriveStep::Done => {
                                active.finished = true;
                                *active_file = None;
                                break;
                            }
                        }
                    }
                    continue;
                }

                let Some(InitializedUnnestScan::Queue {
                    files,
                    reader_factory,
                    cache_scope,
                    caches,
                    v3_caches,
                }) = run.init.get()
                else {
                    return Ok(None);
                };
                let next_file = files.lock().pop_front();
                let Some(file) = next_file else {
                    return Ok(None);
                };

                if let Some(opened) = open_per_file_worker(
                    exec,
                    reader_factory,
                    cache_scope,
                    caches,
                    v3_caches,
                    &file,
                    *partition,
                )
                .await?
                {
                    *active_file = Some(opened);
                }
            }
        }
    }
}

struct ActivePerFileWorker {
    scan: Arc<Scan>,
    worker: Worker,
    file_io: Arc<SharedV3FileIo>,
    exec_ctx: ExecutionCtx,
    finished: bool,
}

impl Drop for ActivePerFileWorker {
    fn drop(&mut self) {
        if !self.finished {
            self.scan.cancel();
        }
    }
}

async fn open_per_file_worker(
    exec: &VortexUnnestExec,
    reader_factory: &Arc<dyn VortexReaderFactory>,
    cache_scope: &CacheScope,
    caches: &StoreCaches,
    v3_caches: &V3StoreCaches,
    file: &PartitionedFile,
    partition: usize,
) -> DFResult<Option<ActivePerFileWorker>> {
    let (vxf, reader) =
        open_vortex_file_for_opt(&exec.source, reader_factory, cache_scope, file, partition)
            .await?;
    if vxf.row_count() == 0 {
        return Ok(None);
    }

    let file_dtype = vxf.dtype();
    let blueprint = exec.compile_for_file(file_dtype, vxf.session())?;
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
            return Ok(None);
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
    );
    let segment_source = shared_segment_source(
        caches.segment_sources(),
        &file.object_meta,
        vxf.scan_file().segments,
    );
    let canonical_slots = Arc::clone(shared_state.canonical_slots());
    let is_full_file = row_range.is_none();

    let mut plan = query_plan
        .lower_file_with_selection(
            &vxf,
            vxf.session(),
            segment_source,
            file_io.object_id,
            row_range,
            SelectionDeletes::KeepAll,
            shared_state,
        )
        .map_err(|e| exec_datafusion_err!("Failed to lower Vortex file for unnest: {e}"))?;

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

    let session = vxf.session().clone();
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
    Ok(Some(ActivePerFileWorker {
        scan,
        worker,
        file_io,
        exec_ctx: ExecutionCtx::new(session),
        finished: false,
    }))
}

struct ResolvedPerGroupStore {
    reader_factory: Arc<dyn VortexReaderFactory>,
    cache_scope: CacheScope,
    caches: StoreCaches,
    v3_caches: V3StoreCaches,
    unified_file_schema: Arc<Schema>,
    pred_errors: DFCount,
}

struct PerGroupUnnestState {
    exec: Arc<VortexUnnestExec>,
    files: std::vec::IntoIter<PartitionedFile>,
    partition: usize,
    context: Arc<TaskContext>,
    resolved: Option<ResolvedPerGroupStore>,
    active_file: Option<ActivePerFileWorker>,
}

async fn next_per_group_unnest_batch(
    mut state: PerGroupUnnestState,
) -> DFResult<Option<(RecordBatch, PerGroupUnnestState)>> {
    if state.resolved.is_none() {
        let (reader_factory, cache_scope, caches, v3_caches) = resolve_store_and_caches(
            &state.exec.source,
            &state.exec.object_store_url,
            &state.context,
        )?;
        let unified_file_schema =
            Arc::clone(state.exec.source.inner().table_schema().file_schema());
        let pred_errors = MetricBuilder::new(state.exec.source.inner().df_metrics())
            .with_category(MetricCategory::Rows)
            .global_counter("num_predicate_creation_errors");
        state.resolved = Some(ResolvedPerGroupStore {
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
            loop {
                let step = {
                    let mut executor = PollerExecutor(&active.file_io.io_poller);
                    active
                        .worker
                        .drive(&mut active.exec_ctx, &mut executor)
                        .map_err(|e| exec_datafusion_err!("Scan v3 unnest worker error: {e}"))?
                };
                match step {
                    DriveStep::Batch(chunk) => {
                        let rb = convert_unnest_chunk(chunk, &state.exec, &mut active.exec_ctx)?;
                        if rb.num_rows() > 0 {
                            return Ok(Some((rb, state)));
                        }
                    }
                    DriveStep::Blocked(waiter) => {
                        wait_on_poller(waiter, Arc::clone(&active.file_io.io_poller)).await;
                    }
                    DriveStep::Done => {
                        active.finished = true;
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
        let Some(resolved) = state.resolved.as_ref() else {
            return Err(exec_datafusion_err!("Missing resolved unnest store state"));
        };

        if let Some(pred) = &state.exec.parent_pruning_predicate
            && let Some(mut pruner) = FilePruner::try_new(
                Arc::clone(pred),
                &resolved.unified_file_schema,
                &file,
                resolved.pred_errors.clone(),
                None,
            )
            && pruner.should_prune_initial().await?
        {
            continue;
        }

        if let Some(opened) = open_per_file_worker(
            &state.exec,
            &resolved.reader_factory,
            &resolved.cache_scope,
            &resolved.caches,
            &resolved.v3_caches,
            &file,
            state.partition,
        )
        .await?
        {
            state.active_file = Some(opened);
        }
    }
}
