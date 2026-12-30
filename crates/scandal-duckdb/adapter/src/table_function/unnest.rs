// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use tracing::debug;
use vortex::dtype::Field;
use vortex::dtype::FieldPath;
use vortex::error::VortexResult;
use vortex::expr::col;
use vortex::expr::root;
use vortex::expr::transform::replace;
use vortex::scan::analysis::referenced_field_paths;

use crate::convert::try_from_bound_expression;
use crate::duckdb::ExpressionRef;
use crate::duckdb::LogicalType;

use super::BindState;
use super::UnnestPushdown;

pub fn pushdown_unnest(
    bind_data: &mut BindState,
    storage_idx: usize,
    elem_type: LogicalType,
) -> bool {
    if bind_data.has_reduction() || bind_data.unnest.is_some() {
        return false;
    }
    let Some(col_meta) = bind_data.columns.get(storage_idx) else {
        return false;
    };
    if col_meta.projection_expr.is_some() {
        return false;
    }
    let list_col = col_meta.name.to_string();
    let list_path = FieldPath::from_name(list_col.as_str());
    let Ok(elem_dtype) = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path) else {
        return false;
    };
    if UnnestSpec::virtual_row_dtype(&bind_data.dtype, &list_path, UnnestNullHandling::Drop)
        .is_err()
    {
        return false;
    }
    let col_meta = &mut bind_data.columns[storage_idx];
    col_meta.dtype = elem_dtype;
    col_meta.logical_type = elem_type;
    bind_data.unnest = Some(UnnestPushdown {
        list_col,
        storage_idx,
        element_filters: Vec::new(),
        post_filters: Vec::new(),
        projected_subfields: None,
    });
    true
}

pub fn pushdown_unnest_filter(
    bind_data: &mut BindState,
    expr: &ExpressionRef,
) -> VortexResult<bool> {
    let Some(unnest) = bind_data.unnest.as_ref() else {
        return Ok(false);
    };
    let Some(vx_expr) = try_from_bound_expression(expr, &bind_data.columns)? else {
        return Ok(false);
    };
    let list_path = FieldPath::from_name(unnest.list_col.as_str());
    let elem_dtype = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path)?;
    let virtual_dtype =
        UnnestSpec::virtual_row_dtype(&bind_data.dtype, &list_path, UnnestNullHandling::Drop)?;
    let Ok(bound_virt) = vx_expr.bind(&virtual_dtype) else {
        debug!(%vx_expr, "leaving unnest filter to DuckDB");
        return Ok(false);
    };
    let paths = referenced_field_paths(&bound_virt)?;
    let mut has_elem = false;
    let mut has_parent = false;
    let fields = bind_data.dtype.as_struct_fields();
    for fp in paths {
        match fp.parts().first() {
            Some(Field::Name(name)) => {
                // Reject columns that already carry a prior `projection_expression_pushdown`
                // transform so we never bind the filter against raw unprojected storage data.
                let Some(index) = fields.find(name) else {
                    return Ok(false);
                };
                if bind_data.columns[index].projection_expr.is_some() {
                    return Ok(false);
                }
                if index == unnest.storage_idx {
                    has_elem = true;
                } else {
                    has_parent = true;
                }
            }
            _ => return Ok(false),
        }
    }

    match (has_elem, has_parent) {
        (true, false) => {
            let elem_expr = replace(vx_expr, &col(unnest.list_col.as_str()), root());
            if elem_expr.return_dtype(&elem_dtype).is_err() {
                return Ok(false);
            }
            if let Some(unnest) = bind_data.unnest.as_mut() {
                unnest.element_filters.push(elem_expr);
            }
            Ok(true)
        }
        (false, true) => {
            if vx_expr.return_dtype(&bind_data.dtype).is_err() {
                return Ok(false);
            }
            bind_data.required_mut().push(vx_expr);
            Ok(true)
        }
        (true, true) => {
            if let Some(unnest) = bind_data.unnest.as_mut() {
                unnest.post_filters.push(vx_expr);
            }
            Ok(true)
        }
        (false, false) => Ok(false),
    }
}

pub fn set_unnest_projected_subfields(bind_data: &mut BindState, indices: &[usize]) {
    if let Some(unnest) = bind_data.unnest.as_mut() {
        let Some(fields) = bind_data.columns[unnest.storage_idx]
            .dtype
            .as_struct_fields_opt()
        else {
            return;
        };
        unnest.projected_subfields = indices
            .iter()
            .map(|&i| fields.names().get(i).map(ToString::to_string))
            .collect();
    }
}
