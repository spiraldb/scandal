//! Format-agnostic `ScandalUnnestRule` rewriting DataFusion `UnnestExec` pipelines over
//! [`ScandalExec`] into `ScanEmit::Unnest`.

mod context;
mod expr;
pub(crate) use expr::match_field_chain_ast;

use std::marker::PhantomData;
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{NullHandling, Result as DFResult};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::utils::reassign_expr_columns;
use datafusion::physical_expr::{Partitioning, PhysicalExprRef, conjunction, split_conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, remove_unnecessary_projections};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::UnnestNullHandling;
use vortex_array::dtype::{Field as VxField, FieldName, FieldPath};
use vortex_expr::Expression;

use self::context::{
    PreUnnestContext, extract_pre_unnest_context, partition_outer_filter_conjuncts,
};
use self::expr::{
    build_virtual_list_ref_expr, classify_virtual_expr_refs, expr_disjoint_from_list_path,
    extract_struct_field_chain, is_supported_arrow_list_type, proves_null_element_rejected,
    replace_struct_field_recursive, substitute_columns,
};
use super::downcast_plan;
use crate::convert::{ExpressionConverter, ProcessedProjection};
use crate::exec::{ScandalExec, UnnestEmit};
use crate::expr::PushedPredicate;
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use vortex_session::VortexSession;

/// The scan before expansion, in physical table coordinates.
pub struct UnnestInput<'a> {
    pub schema: &'a Schema,
    pub session: &'a VortexSession,
    pub projection: &'a [usize],
    pub predicates: &'a [PushedPredicate],
    pub dynamic: &'a [PhysicalExprRef],
}

pub trait UnnestSource: ExecutionPlan {
    fn unnest_input(&self) -> Option<UnnestInput<'_>>;
    fn with_unnest(
        &self,
        properties: PlanProperties,
        parents: Vec<PushedPredicate>,
        dynamic: Vec<PhysicalExprRef>,
        output: UnnestEmit,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>>;
}

/// Alias of the residual filter appended to a raw (no-pushdown) scan projection.
const RESIDUAL_ALIAS: &str = "__scandal_unnest_residual";

/// Physical optimizer rule pushing DataFusion [`UnnestExec`] (+ surrounding subfield projections
/// and element/mixed filters) onto [`ScandalExec`] as `ScanEmit::Unnest`.
#[derive(Debug, Clone)]
pub struct ScandalUnnestRule<T = ScandalExec>(PhantomData<T>);

impl<T> Default for ScandalUnnestRule<T> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T: UnnestSource> PhysicalOptimizerRule for ScandalUnnestRule<T> {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mut expanded = false;
        let rewritten = plan.transform_down(|node| {
            expanded |= downcast_plan::<ScandalExec>(&node).is_some_and(ScandalExec::expands_lists);
            match try_rewrite_unnest_chain::<T>(&node)? {
                Some(rewritten) => Ok(Transformed::yes(rewritten)),
                None => Ok(Transformed::no(node)),
            }
        })?;
        if expanded || rewritten.transformed {
            ScandalExec::project_nested(rewritten.data)
        } else {
            Ok(rewritten.data)
        }
    }

    fn name(&self) -> &'static str {
        "scandal_unnest_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

pub(crate) fn is_pass_through(plan: &Arc<dyn ExecutionPlan>) -> bool {
    super::is_buffer(plan)
        || plan.name() == "CoalesceBatchesExec"
        || downcast_plan::<RepartitionExec>(plan)
            .is_some_and(|rep| matches!(rep.partitioning(), Partitioning::RoundRobinBatch(_)))
}

fn peel_pass_through(mut plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    while is_pass_through(plan)
        && let [child] = plan.children().as_slice()
    {
        plan = child;
    }
    plan
}

/// Match a projection, filter and projection above UNNEST, then a filter
/// and projection below it. Every wrapper is optional. Borrow the matched
/// operators so substitution and predicate splitting see their original schemas.
fn try_rewrite_unnest_chain<T: UnnestSource>(
    node: &Arc<dyn ExecutionPlan>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if !matches!(
        node.output_partitioning(),
        Partitioning::UnknownPartitioning(_) | Partitioning::RoundRobinBatch(_)
    ) {
        return Ok(None);
    }
    let first = downcast_plan::<ProjectionExec>(node);
    let cur = first.map_or(node, |p| peel_pass_through(p.input()));
    let outer_filter = downcast_plan::<FilterExec>(cur);
    let cur = outer_filter.map_or(cur, |f| peel_pass_through(f.input()));
    let second = downcast_plan::<ProjectionExec>(cur);
    let cur = second.map_or(cur, |p| peel_pass_through(p.input()));
    let (outer_proj, mid_proj) = if outer_filter.is_none() && second.is_none() {
        (None, first)
    } else {
        (first, second)
    };
    let Some(unnest) = downcast_plan::<UnnestExec>(cur) else {
        return Ok(None);
    };
    if !unnest.struct_column_indices().is_empty()
        || unnest.list_column_indices().is_empty()
        || unnest
            .list_column_indices()
            .iter()
            .any(|list| list.depth != 1)
        || unnest.options().recursions.iter().any(|r| r.depth != 1)
        || unnest.schema().fields().len() != unnest.input().schema().fields().len()
    {
        return Ok(None);
    }
    let below = peel_pass_through(unnest.input());
    let inner_filter = downcast_plan::<FilterExec>(below);
    if [inner_filter, outer_filter]
        .into_iter()
        .flatten()
        .any(|f| f.fetch().is_some())
    {
        return Ok(None);
    }
    let below = inner_filter.map_or(below, |f| peel_pass_through(f.input()));
    let inner_proj = downcast_plan::<ProjectionExec>(below);
    let below = inner_proj.map_or(below, |p| peel_pass_through(p.input()));
    let Some(source) = downcast_plan::<T>(below) else {
        return Ok(None);
    };
    let Some(input) = source.unnest_input() else {
        return Ok(None);
    };
    let converter = ExpressionConverter::new(input.session.clone());
    let Some(PreUnnestContext {
        cur_to_table,
        mut parent_predicates,
        dynamic_parent_filters,
    }) = extract_pre_unnest_context(&input, &converter, inner_proj, inner_filter)?
    else {
        return Ok(None);
    };

    let table_schema = input.schema;
    // All sibling lists share the parent row. Bind against the original
    // schema before replacing each list with its nullable padded element.
    let mut lists = Vec::new();
    let mut prelim_fields: Vec<FieldRef> = table_schema.fields().iter().map(Arc::clone).collect();
    for list in unnest.list_column_indices() {
        let slot = list.index_in_input_schema;
        let Some((index, names, leaf)) = cur_to_table
            .get(slot)
            .and_then(|expr| extract_struct_field_chain(expr, table_schema))
        else {
            return Ok(None);
        };
        if !is_supported_arrow_list_type(leaf.data_type())
            || cur_to_table.iter().enumerate().any(|(i, expr)| {
                i != slot && !expr_disjoint_from_list_path(expr, index, &names[1..])
            })
        {
            return Ok(None);
        }
        let elem = unnest.schema().field(slot).clone();
        let nullable = Arc::new(elem.clone().with_name(leaf.name()).with_nullable(true));
        let Some(replacement) =
            replace_struct_field_recursive(&prelim_fields[index], &names[1..], &nullable)
        else {
            return Ok(None);
        };
        prelim_fields[index] = replacement;
        lists.push((slot, index, names, leaf, elem));
    }
    let prelim_virtual_schema =
        Schema::new_with_metadata(prelim_fields, table_schema.metadata().clone());
    let mut post_unnest_to_virtual = cur_to_table;
    for (slot, index, names, _, _) in &lists {
        post_unnest_to_virtual[*slot] =
            build_virtual_list_ref_expr(*index, names, &prelim_virtual_schema)?;
    }
    let Some((_, list_root_idx, list_path_names, list_leaf_field, unnest_elem_arrow_field)) =
        lists.first()
    else {
        return Ok(None);
    };
    let list_root_idx = *list_root_idx;
    let list_subpath = &list_path_names[1..];
    let path = |names: &[String]| {
        FieldPath::from_iter(
            names
                .iter()
                .map(|s| VxField::Name(FieldName::from(s.as_str()))),
        )
    };
    let list_path = path(list_path_names);
    let zip_paths: Vec<_> = lists[1..].iter().map(|l| path(&l.2)).collect();
    let zipped = !zip_paths.is_empty();
    let initial_null_handling = match unnest.options().null_handling {
        NullHandling::Drop => UnnestNullHandling::Drop,
        NullHandling::Preserve => UnnestNullHandling::PreserveNulls,
        NullHandling::PreserveAndExpandEmpty => UnnestNullHandling::PreserveNullsAndEmpty,
    };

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

    let effective_null_handling = if zipped {
        initial_null_handling
    } else {
        resolve_effective_null_handling(
            initial_null_handling,
            inlined_outer_filter.as_ref(),
            list_root_idx,
            list_subpath,
            unnest_elem_arrow_field,
        )
    };

    let elem_nullable = zipped
        || match effective_null_handling {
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
    let virtual_table_schema = if elem_nullable {
        prelim_virtual_schema
    } else {
        let virtual_elem_field = Arc::new(
            unnest_elem_arrow_field
                .clone()
                .with_name(list_leaf_field.name())
                .with_nullable(false),
        );
        let Some(virtual_root_field) = replace_struct_field_recursive(
            &table_schema.fields()[list_root_idx],
            list_subpath,
            &virtual_elem_field,
        ) else {
            return Ok(None);
        };
        let mut virtual_fields: Vec<FieldRef> =
            table_schema.fields().iter().map(Arc::clone).collect();
        virtual_fields[list_root_idx] = virtual_root_field;
        Schema::new_with_metadata(virtual_fields, table_schema.metadata().clone())
    };

    if list_path_names.len() > 1 && !elem_nullable {
        let exact_ref =
            build_virtual_list_ref_expr(list_root_idx, list_path_names, &virtual_table_schema)?;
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
            list_path_names,
            effective_null_handling,
            zipped,
            &mut parent_predicates,
            &mut element_filter_exprs,
            &mut post_filter_exprs,
            &mut residual_filter_conjuncts,
        )?;
    }

    let target_output_schema = node.schema();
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

    // Only a direct output slot can carry a filter back to its parent.
    let mut output_col_to_parent_table_expr = vec![None; scan_reference_schema.fields().len()];
    for (pe, leftover) in final_proj_exprs.iter().zip(leftover_projection.iter()) {
        if let Some(col) = leftover.expr.downcast_ref::<Column>()
            && lists.iter().all(|(_, index, names, _, _)| {
                expr_disjoint_from_list_path(&pe.expr, *index, &names[1..])
            })
            && !is_volatile(&pe.expr)
        {
            output_col_to_parent_table_expr[col.index()] = Some(Arc::clone(&pe.expr));
        }
    }
    let properties = PlanProperties::new(
        EquivalenceProperties::new(Arc::new(scan_reference_schema)),
        Partitioning::UnknownPartitioning(node.output_partitioning().partition_count().max(1)),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
    .with_scheduling_type(SchedulingType::Cooperative);
    let Some(mut scan) = source.with_unnest(
        properties,
        parent_predicates,
        dynamic_parent_filters,
        UnnestEmit {
            list_path,
            zip_paths,
            null_handling: effective_null_handling,
            element_filter_exprs,
            post_filter_exprs,
            scan_projection,
            output_fields: Vec::new(),
            output_col_to_parent_table_expr,
        },
    )?
    else {
        return Ok(None);
    };
    if let Some(pred) = remapped_residual {
        scan = Arc::new(FilterExec::try_new(pred, scan)?);
    }
    let projected = ProjectionExec::try_new_with_schema_metadata(
        leftover_projection.iter().cloned(),
        scan,
        &target_output_schema,
    )?;
    Ok(Some(
        remove_unnecessary_projections(Arc::new(projected))?.data,
    ))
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
