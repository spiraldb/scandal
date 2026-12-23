//! Pre-unnest context extraction and outer-filter partitioning for [`super::ScandalUnnestRule`].

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{DynamicFilterTracking, PhysicalExprRef, split_conjunction};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::{FieldOrdinal, UnnestNullHandling};
use vortex_expr::{Expression, get_item, root, transform::replace};

use super::expr::{classify_virtual_expr_refs, substitute_columns};
use crate::convert::ExpressionConverter;
use crate::exec::ScandalExec;
use crate::expr::{PushedPredicate, is_infallible, remap_physical_expr_to_table};

pub(super) struct PreUnnestContext {
    pub cur_to_table: Vec<PhysicalExprRef>,
    pub parent_predicates: Vec<PushedPredicate>,
    pub dynamic_parent_filters: Vec<PhysicalExprRef>,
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

pub(super) fn extract_pre_unnest_context(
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
pub(super) fn partition_outer_filter_conjuncts(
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
