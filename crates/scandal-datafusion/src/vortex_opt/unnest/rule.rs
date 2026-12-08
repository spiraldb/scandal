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

use std::sync::Arc;

use arrow_array::Array as _;
use arrow_array::BooleanArray;
use arrow_array::RecordBatch;
use arrow_array::new_null_array;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::FieldRef;
use arrow_schema::Fields;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use datafusion_common::NullHandling;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::Transformed;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_expr::ScalarUDF;
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr::DynamicFilterTracking;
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
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::ExecutionPlanProperties;
use datafusion_physical_plan::Partitioning;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::unnest::UnnestExec;
use object_store::path::Path as ObjectPath;
use scandal::plan::UnnestNullHandling;
use vortex::dtype::Field as VxField;
use vortex::dtype::FieldName;
use vortex::dtype::FieldPath;
use vortex::expr::Expression;
use vortex::expr::get_item;
use vortex::expr::root;
use vortex::expr::transform::replace;
use vortex_arrow::ArrowSessionExt;
use vortex_utils::aliases::hash_map::HashMap;
use vortex_utils::aliases::hash_set::HashSet;

use super::super::extract_v3_vortex_source;
use datafusion_datasource::file::FileSource as _;
use vortex_datafusion::_scan_engine::CachedVortexMetadata;
use vortex_datafusion::_scan_engine::ObjectGeneration;
use vortex_datafusion::_scan_engine::RowIndex;
use vortex_datafusion::_scan_engine::calculate_physical_schema;
use vortex_datafusion::_scan_engine::is_cached_metadata_valid;
use vortex_datafusion::_scan_engine::is_infallible;
use vortex_datafusion::_scan_engine::raw_projection;
use vortex_datafusion::VortexAccessPlan;
use vortex_datafusion::convert::ProcessedProjection;

use super::super::file_id::FileIdExpr;
use super::super::source::ScandalVortexSource;

/// Physical optimizer rule pushing DataFusion [`UnnestExec`] (+ surrounding subfield projections
/// and element/mixed filters) into Scan v3 (`Emit::Unnest`).
///
/// Installed exclusively when `v3+opt` (`ScanEngineMode::V3Opt`) is enabled.
use super::exec::VortexUnnestExec;

#[derive(Debug)]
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

pub(super) fn contains_special_scan_leaf(expr: &PhysicalExprRef) -> bool {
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
                    let Some(conv) = vx
                        .inner()
                        .expression_converter()
                        .try_convert(c, file_schema)?
                    else {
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
            let Some(conv) = vx
                .inner()
                .expression_converter()
                .try_convert(c, file_schema)?
            else {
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
            if let Some(vx_parent) = vx
                .inner()
                .expression_converter()
                .try_convert(c, file_schema)?
            {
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
pub(super) struct PostScanTransform {
    pub(super) raw_schema: SchemaRef,
    pub(super) raw_struct_field: Field,
    pub(super) residual_filter: Option<PhysicalExprRef>,
    pub(super) projector: Arc<Projector>,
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
pub(crate) fn collapse_full_file_splits(groups: &[FileGroup]) -> Option<Vec<PartitionedFile>> {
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
