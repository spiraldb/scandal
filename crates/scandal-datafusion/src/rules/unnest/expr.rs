//! Expression and field-chain helpers for [`super::ScandalUnnestRule`].

use std::any::Any;
use std::sync::Arc;

use arrow_array::{Array as _, BooleanArray, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::logical_expr::ScalarUDF;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{DynamicFilterTracking, PhysicalExprRef, ScalarFunctionExpr};
use datafusion_functions::core::getfield::GetFieldFunc;
use datafusion_physical_expr_common::physical_expr::is_volatile;

pub(super) const fn is_supported_arrow_list_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
    )
}

pub(super) fn substitute_columns(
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

pub(super) fn extract_struct_field_chain(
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

pub(super) fn match_field_chain_ast(expr: &PhysicalExprRef) -> Option<(usize, Vec<String>)> {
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

pub(super) fn expr_disjoint_from_list_path(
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

pub(super) fn classify_virtual_expr_refs(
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

pub(super) fn replace_struct_field_recursive(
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

pub(super) fn build_virtual_list_ref_expr(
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

pub(super) fn proves_null_element_rejected(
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

pub(super) fn is_identity_projection(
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
