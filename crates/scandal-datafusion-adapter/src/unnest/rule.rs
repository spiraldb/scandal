//! Format-agnostic `ScandalUnnestRule` rewriting DataFusion `UnnestExec` pipelines over
//! [`ScandalExec`](crate::ScandalExec) into [`ScandalUnnestExec`] (`Emit::Unnest`).

use std::any::Any;
use std::sync::Arc;

use crate::convert::{ExpressionConverter, ProcessedProjection};
use arrow_array::{Array as _, BooleanArray, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{NullHandling, Result as DFResult, ScalarValue};
use datafusion::logical_expr::ScalarUDF;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs, Projector};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_expr::{
    DynamicFilterTracking, Partitioning, PhysicalExprRef, ScalarFunctionExpr, conjunction,
    split_conjunction,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::{Field as VxField, FieldName, FieldOrdinal, FieldPath, UnnestNullHandling};
use vortex_expr::{Expression, get_item, root, transform::replace};

use super::exec::ScandalUnnestExec;
use crate::exec::ScandalExec;
use crate::expr::{PushedPredicate, is_infallible, remap_physical_expr_to_table};

/// Physical optimizer rule pushing DataFusion [`UnnestExec`] (+ surrounding subfield projections
/// and element/mixed filters) onto [`ScandalUnnestExec`] (`Emit::Unnest`) across Vortex, Parquet,
/// Iceberg, DuckDB, and Mixed tables.
#[derive(Debug, Default, Clone)]
pub struct ScandalUnnestRule;

impl ScandalUnnestRule {
    /// Creates a new [`ScandalUnnestRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for ScandalUnnestRule {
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

    fn name(&self) -> &'static str {
        "scandal_unnest_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

struct MatchedUnnestChain {
    top_node: Arc<dyn ExecutionPlan>,
    outer_proj: Option<Arc<dyn ExecutionPlan>>,
    outer_filter: Option<Arc<dyn ExecutionPlan>>,
    mid_proj: Option<Arc<dyn ExecutionPlan>>,
    unnest: Arc<dyn ExecutionPlan>,
    inner_filter: Option<Arc<dyn ExecutionPlan>>,
    inner_proj: Option<Arc<dyn ExecutionPlan>>,
    scandal: Arc<ScandalExec>,
}

fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

fn peel_pass_through(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    loop {
        if (cur.name() == "CooperativeExec"
            || cur.name() == "BufferExec"
            || cur.name() == "CoalesceBatchesExec")
            && cur.children().len() == 1
        {
            let next = Arc::clone(cur.children()[0]);
            cur = next;
            continue;
        }
        if let Some(rep) = downcast_plan::<RepartitionExec>(&cur)
            && matches!(rep.partitioning(), Partitioning::RoundRobinBatch(_))
        {
            cur = Arc::clone(rep.input());
            continue;
        }
        break;
    }
    cur
}

fn match_unnest_chain(node: &Arc<dyn ExecutionPlan>) -> Option<MatchedUnnestChain> {
    if downcast_plan::<ProjectionExec>(node).is_none()
        && downcast_plan::<FilterExec>(node).is_none()
        && downcast_plan::<UnnestExec>(node).is_none()
    {
        return None;
    }

    let mut cur = Arc::clone(node);
    let mut outer_proj: Option<Arc<dyn ExecutionPlan>> = None;
    let mut outer_filter: Option<Arc<dyn ExecutionPlan>> = None;
    let mut mid_proj: Option<Arc<dyn ExecutionPlan>> = None;

    if let Some(proj) = downcast_plan::<ProjectionExec>(&cur) {
        let next = peel_pass_through(proj.input());
        if downcast_plan::<FilterExec>(&next).is_some() {
            outer_proj = Some(cur);
            cur = next;
        } else if downcast_plan::<UnnestExec>(&next).is_some() {
            mid_proj = Some(cur);
            cur = next;
        } else {
            let next_proj = downcast_plan::<ProjectionExec>(&next)?;
            let after_next = peel_pass_through(next_proj.input());
            if downcast_plan::<UnnestExec>(&after_next).is_some() {
                outer_proj = Some(cur);
                mid_proj = Some(next);
                cur = after_next;
            } else {
                return None;
            }
        }
    }

    if let Some(flt) = downcast_plan::<FilterExec>(&cur) {
        let next = peel_pass_through(flt.input());
        outer_filter = Some(cur);
        cur = next;
        if mid_proj.is_none()
            && let Some(proj) = downcast_plan::<ProjectionExec>(&cur)
        {
            let after_proj = peel_pass_through(proj.input());
            mid_proj = Some(cur);
            cur = after_proj;
        }
    }

    let unnest_ref = downcast_plan::<UnnestExec>(&cur)?;
    let mut below = peel_pass_through(unnest_ref.input());
    let unnest = cur;

    let inner_filter = if let Some(flt) = downcast_plan::<FilterExec>(&below) {
        let next = peel_pass_through(flt.input());
        let saved = below;
        below = next;
        Some(saved)
    } else {
        None
    };

    let inner_proj = if let Some(proj) = downcast_plan::<ProjectionExec>(&below) {
        let next = peel_pass_through(proj.input());
        let saved = below;
        below = next;
        Some(saved)
    } else {
        None
    };

    if !(below.as_ref() as &dyn Any).is::<ScandalExec>() {
        return None;
    }
    let any_arc: Arc<dyn Any + Send + Sync> = below as Arc<dyn Any + Send + Sync>;
    let scandal = Arc::downcast::<ScandalExec>(any_arc).ok()?;

    Some(MatchedUnnestChain {
        top_node: Arc::clone(node),
        outer_proj,
        outer_filter,
        mid_proj,
        unnest,
        inner_filter,
        inner_proj,
        scandal,
    })
}

fn check_chain_guards(chain: &MatchedUnnestChain) -> bool {
    if chain.scandal.has_inexact_pushed_filter()
        || chain.scandal.limit().is_some()
        || chain.scandal.zone_sort_order().is_some()
    {
        return false;
    }
    if !matches!(
        chain.top_node.output_partitioning(),
        Partitioning::UnknownPartitioning(_) | Partitioning::RoundRobinBatch(_)
    ) {
        return false;
    }
    let Some(unnest) = downcast_plan::<UnnestExec>(&chain.unnest) else {
        return false;
    };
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
    let inner_fetch = chain
        .inner_filter
        .as_ref()
        .and_then(|n| downcast_plan::<FilterExec>(n))
        .is_some_and(|f| f.fetch().is_some());
    let outer_fetch = chain
        .outer_filter
        .as_ref()
        .and_then(|n| downcast_plan::<FilterExec>(n))
        .is_some_and(|f| f.fetch().is_some());
    !inner_fetch && !outer_fetch
}

fn substitute_columns(
    expr: &PhysicalExprRef,
    mapping: &[PhysicalExprRef],
) -> DFResult<Option<PhysicalExprRef>> {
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
        })?
        .data;
    Ok(ok.then_some(rewritten))
}

/// Alias of the residual filter appended to a raw (no-pushdown) scan projection.
const RESIDUAL_ALIAS: &str = "__scandal_unnest_residual";

const fn is_supported_arrow_list_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
    )
}

fn extract_struct_field_chain(
    expr: &PhysicalExprRef,
    table_schema: &Schema,
) -> Option<(usize, Vec<String>, FieldRef)> {
    let any = expr.as_ref() as &dyn Any;
    if let Some(col) = any.downcast_ref::<Column>() {
        let field = table_schema.fields().get(col.index())?;
        return Some((col.index(), vec![field.name().clone()], Arc::clone(field)));
    }
    let sfe = any.downcast_ref::<ScalarFunctionExpr>()?;
    if !sfe.fun().inner().is::<GetFieldFunc>() {
        return None;
    }
    let [source, paths @ ..] = sfe.args() else {
        return None;
    };
    if paths.is_empty() {
        return None;
    }
    let (root_idx, mut names, mut cur_field) = extract_struct_field_chain(source, table_schema)?;
    for p in paths {
        let step = (p.as_ref() as &dyn Any)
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

fn match_field_chain_ast(expr: &PhysicalExprRef) -> Option<(usize, Vec<String>)> {
    let any = expr.as_ref() as &dyn Any;
    if let Some(col) = any.downcast_ref::<Column>() {
        return Some((col.index(), Vec::new()));
    }
    let sfe = any.downcast_ref::<ScalarFunctionExpr>()?;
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
        let step = (p.as_ref() as &dyn Any)
            .downcast_ref::<Literal>()
            .and_then(|lit| lit.value().try_as_str().flatten())?;
        subpath.push(step.to_owned());
    }
    Some((root_idx, subpath))
}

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
    if (expr.as_ref() as &dyn Any)
        .downcast_ref::<Column>()
        .is_some()
    {
        return false;
    }
    expr.children()
        .iter()
        .all(|child| expr_disjoint_from_list_path(child, list_root_idx, list_subpath))
}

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
    if let Some(col) = (expr.as_ref() as &dyn Any).downcast_ref::<Column>() {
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
    for child in fields {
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
    virtual_table_schema: &Schema,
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
        virtual_table_schema,
        Arc::new(ConfigOptions::new()),
    )?))
}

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

    let placeholder_name = "__scandal_unnest_elem";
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
        if (n.as_ref() as &dyn Any).downcast_ref::<Column>().is_some() {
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
        let Some(col) = (p.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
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
    cur_to_table: Vec<PhysicalExprRef>,
    parent_predicates: Vec<PushedPredicate>,
    dynamic_parent_filters: Vec<PhysicalExprRef>,
}

fn collect_table_field_ordinals(
    expr: &PhysicalExprRef,
    table_schema: &Schema,
) -> Vec<FieldOrdinal> {
    let mut cols: Vec<FieldOrdinal> = collect_columns(expr)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldOrdinal(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();
    cols
}

fn extract_pre_unnest_context(
    scandal: &ScandalExec,
    converter: &ExpressionConverter,
    inner_proj: Option<&ProjectionExec>,
    inner_filter: Option<&FilterExec>,
) -> DFResult<Option<PreUnnestContext>> {
    let table_schema = scandal.table_schema().as_ref();
    let mut cur_to_table: Vec<PhysicalExprRef> = Vec::with_capacity(scandal.projection().len());
    for &tbl_idx in scandal.projection() {
        let Some(field) = table_schema.fields().get(tbl_idx) else {
            return Ok(None);
        };
        cur_to_table.push(Arc::new(Column::new(field.name(), tbl_idx)));
    }

    if let Some(ip) = inner_proj {
        let mut next = Vec::with_capacity(ip.expr().len());
        for pe in ip.expr() {
            let Some(sub) = substitute_columns(&pe.expr, &cur_to_table)? else {
                return Ok(None);
            };
            if is_volatile(&sub) {
                return Ok(None);
            }
            next.push(sub);
        }
        cur_to_table = next;
    }

    let mut parent_predicates = scandal.pushed_predicates().to_vec();
    let mut dynamic_parent_filters = Vec::new();
    for dyn_expr in scandal.dynamic_filters() {
        let Some(remapped) =
            remap_physical_expr_to_table(dyn_expr, scandal.projection(), table_schema)
        else {
            return Ok(None);
        };
        dynamic_parent_filters.push(remapped);
    }

    if let Some(iflt) = inner_filter {
        let Some(inlined_pred) = substitute_columns(iflt.predicate(), &cur_to_table)? else {
            return Ok(None);
        };
        if is_volatile(&inlined_pred) {
            return Ok(None);
        }
        for c in split_conjunction(&inlined_pred) {
            if DynamicFilterTracking::classify(c).contains_dynamic_filter() {
                // Dynamic conversion may only provide a conservative bound.
                // Absorbing this FilterExec would discard the exact recheck.
                return Ok(None);
            }
            let Some(conv) = converter.try_convert(c, table_schema)? else {
                return Ok(None);
            };
            parent_predicates.push(PushedPredicate::new(
                conv,
                collect_table_field_ordinals(c, table_schema),
            ));
        }
        if let Some(proj_indices) = iflt.projection() {
            let mut projected = Vec::with_capacity(proj_indices.len());
            for &idx in proj_indices.iter() {
                let Some(e) = cur_to_table.get(idx) else {
                    return Ok(None);
                };
                projected.push(Arc::clone(e));
            }
            cur_to_table = projected;
        }
    }

    Ok(Some(PreUnnestContext {
        cur_to_table,
        parent_predicates,
        dynamic_parent_filters,
    }))
}

#[expect(clippy::too_many_arguments)]
fn partition_outer_filter_conjuncts(
    pred: &PhysicalExprRef,
    converter: &ExpressionConverter,
    table_schema: &Schema,
    virtual_table_schema: &Schema,
    list_root_idx: usize,
    list_path_names: &[String],
    effective_null_handling: UnnestNullHandling,
    parent_predicates: &mut Vec<PushedPredicate>,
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
            if let Some(vx_parent) = converter.try_convert(c, table_schema)? {
                if is_infallible(&vx_parent) {
                    parent_predicates.push(PushedPredicate::new(
                        vx_parent,
                        collect_table_field_ordinals(c, table_schema),
                    ));
                } else {
                    post_filter_exprs.push(vx_parent);
                }
            } else {
                residual_filter_conjuncts.push(Arc::clone(c));
            }
        } else if !uses_parent {
            if let Some(vx_virt) = converter.try_convert(c, virtual_table_schema)? {
                let vx_elem = replace(vx_virt.clone(), &elem_root_ref, root());
                if effective_null_handling == UnnestNullHandling::Drop && is_infallible(&vx_elem) {
                    element_filter_exprs.push(vx_elem);
                } else {
                    post_filter_exprs.push(vx_virt);
                }
            } else {
                residual_filter_conjuncts.push(Arc::clone(c));
            }
        } else if let Some(vx_virt) = converter.try_convert(c, virtual_table_schema)? {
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

    let Some(unnest) = downcast_plan::<UnnestExec>(&chain.unnest) else {
        return Ok(None);
    };
    let outer_proj = chain
        .outer_proj
        .as_ref()
        .and_then(|n| downcast_plan::<ProjectionExec>(n));
    let outer_filter = chain
        .outer_filter
        .as_ref()
        .and_then(|n| downcast_plan::<FilterExec>(n));
    let mid_proj = chain
        .mid_proj
        .as_ref()
        .and_then(|n| downcast_plan::<ProjectionExec>(n));
    let inner_filter = chain
        .inner_filter
        .as_ref()
        .and_then(|n| downcast_plan::<FilterExec>(n));
    let inner_proj = chain
        .inner_proj
        .as_ref()
        .and_then(|n| downcast_plan::<ProjectionExec>(n));

    let converter = ExpressionConverter::new(chain.scandal.vortex_session().clone());
    let Some(PreUnnestContext {
        cur_to_table,
        mut parent_predicates,
        dynamic_parent_filters,
    }) = extract_pre_unnest_context(&chain.scandal, &converter, inner_proj, inner_filter)?
    else {
        return Ok(None);
    };

    let table_schema = chain.scandal.table_schema().as_ref();
    let list_unnest = unnest.list_column_indices()[0];
    let unnest_idx = list_unnest.index_in_input_schema;
    let Some(list_in_expr) = cur_to_table.get(unnest_idx) else {
        return Ok(None);
    };
    let Some((list_root_idx, list_path_names, list_leaf_field)) =
        extract_struct_field_chain(list_in_expr, table_schema)
    else {
        return Ok(None);
    };
    if !is_supported_arrow_list_type(list_leaf_field.data_type()) {
        return Ok(None);
    }
    let list_subpath = &list_path_names[1..];
    for (i, expr) in cur_to_table.iter().enumerate() {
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
        &table_schema.fields()[list_root_idx],
        list_subpath,
        &prelim_elem_field,
    ) else {
        return Ok(None);
    };
    let mut prelim_fields: Vec<FieldRef> = table_schema.fields().iter().map(Arc::clone).collect();
    prelim_fields[list_root_idx] = prelim_root_field;
    let prelim_virtual_schema =
        Schema::new_with_metadata(prelim_fields, table_schema.metadata().clone());

    let mut post_unnest_to_virtual = cur_to_table;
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
        &table_schema.fields()[list_root_idx],
        list_subpath,
        &virtual_elem_field,
    ) else {
        return Ok(None);
    };
    let mut virtual_fields: Vec<FieldRef> = table_schema.fields().iter().map(Arc::clone).collect();
    virtual_fields[list_root_idx] = virtual_root_field;
    let virtual_table_schema =
        Schema::new_with_metadata(virtual_fields, table_schema.metadata().clone());

    if list_path_names.len() > 1 && !elem_nullable {
        let exact_ref =
            build_virtual_list_ref_expr(list_root_idx, &list_path_names, &virtual_table_schema)?;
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
            &converter,
            table_schema,
            &virtual_table_schema,
            list_root_idx,
            &list_path_names,
            effective_null_handling,
            &mut parent_predicates,
            &mut element_filter_exprs,
            &mut post_filter_exprs,
            &mut residual_filter_conjuncts,
        )?;
    }

    let target_output_schema = chain.top_node.schema();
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
        // Read raw columns for both the projection and the residual filter: append the residual
        // as a trailing projection so its columns are scanned, then drop its leftover entry.
        let mut exprs = final_proj_exprs.clone();
        exprs.push(ProjectionExpr::new(
            Arc::clone(res),
            RESIDUAL_ALIAS.to_owned(),
        ));
        let mut processed =
            converter.projection(ProjectionExprs::new(exprs), &virtual_table_schema, None)?;
        let mut leftover: Vec<ProjectionExpr> = processed.leftover_projection.as_ref().to_vec();
        leftover.pop();
        processed.leftover_projection = ProjectionExprs::new(leftover);
        processed
    } else {
        converter.projection(proj_set, &virtual_table_schema, Some(&target_output_schema))?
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
        let projector = Arc::new(leftover_projection.make_projector(&raw_schema)?);
        Some(PostUnnestTransform {
            raw_schema,
            residual_filter: remapped_residual,
            projector,
        })
    };

    let mut exec_eq_props = chain.top_node.equivalence_properties().clone();
    exec_eq_props.clear_orderings();
    exec_eq_props.clear_per_partition_constants();

    let output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>> = final_proj_exprs
        .iter()
        .map(|pe| {
            let (uses_elem, _) = classify_virtual_expr_refs(&pe.expr, list_root_idx, list_subpath);
            (!uses_elem
                && !is_volatile(&pe.expr)
                && expr_disjoint_from_list_path(&pe.expr, list_root_idx, list_subpath))
            .then(|| Arc::clone(&pe.expr))
        })
        .collect();

    let out_partitions = chain
        .top_node
        .output_partitioning()
        .partition_count()
        .max(1);

    let unnest_exec: Arc<dyn ExecutionPlan> = Arc::new(ScandalUnnestExec::new(
        Arc::clone(&target_output_schema),
        exec_eq_props,
        out_partitions,
        chain.scandal,
        list_path,
        effective_null_handling,
        parent_predicates,
        dynamic_parent_filters,
        element_filter_exprs,
        post_filter_exprs,
        scan_projection,
        post_transform,
        output_col_to_parent_table_expr,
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

#[derive(Clone, Debug)]
pub(super) struct PostUnnestTransform {
    pub(super) raw_schema: SchemaRef,
    pub(super) residual_filter: Option<PhysicalExprRef>,
    pub(super) projector: Arc<Projector>,
}
