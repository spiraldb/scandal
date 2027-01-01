// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use tracing::debug;
use vortex::dtype::DType;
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
use super::serde::OutputField;

impl UnnestPushdown {
    pub(crate) fn zip_paths(&self, bind: &BindState) -> Vec<FieldPath> {
        self.zip_columns
            .iter()
            .map(|&idx| FieldPath::from_name(bind.columns[idx].name.as_str()))
            .collect()
    }
}

/// Bind every list before changing any column. A rejected sibling leaves
/// DuckDB's complete UNNEST and its input schema intact.
pub fn pushdown_unnest(
    bind_data: &mut BindState,
    columns: &[usize],
    elem_types: Vec<LogicalType>,
) -> bool {
    let Some((&storage_idx, siblings)) = columns.split_first() else {
        return false;
    };
    if bind_data.has_reduction() || bind_data.unnest.is_some() || columns.len() != elem_types.len()
    {
        return false;
    }
    let mut types = Vec::with_capacity(columns.len());
    for (i, &idx) in columns.iter().enumerate() {
        let Some(column) = bind_data.columns.get(idx) else {
            return false;
        };
        if column.projection_expr.is_some() || columns[..i].contains(&idx) {
            return false;
        }
        let path = FieldPath::from_name(column.name.as_str());
        let Ok(dtype) = UnnestSpec::elem_dtype(&bind_data.dtype, &path) else {
            return false;
        };
        types.push(if siblings.is_empty() {
            dtype
        } else {
            dtype.as_nullable()
        });
    }
    for ((&idx, dtype), logical_type) in columns.iter().zip(types).zip(elem_types) {
        let column = &mut bind_data.columns[idx];
        column.dtype = dtype;
        column.logical_type = logical_type;
    }
    bind_data.unnest = Some(UnnestPushdown {
        list_col: bind_data.columns[storage_idx].name.clone(),
        storage_idx,
        zip_columns: siblings.to_vec(),
        element_filters: Vec::new(),
        post_filters: Vec::new(),
        output_fields: Vec::new(),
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
    let virtual_dtype = UnnestSpec::virtual_row_dtype_zipped(
        &bind_data.dtype,
        &list_path,
        &unnest.zip_paths(bind_data),
        UnnestNullHandling::Drop,
    )?;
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
                if !unnest.zip_columns.is_empty()
                    && (index == unnest.storage_idx || unnest.zip_columns.contains(&index))
                {
                    // A predicate can select a padded position in a shorter list.
                    has_elem = true;
                    has_parent = true;
                } else if index == unnest.storage_idx {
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

/// The first ordinal identifies the expanded storage column. Each use
/// contributes a length followed by that many child ordinals.
pub fn set_unnest_projected_subfields(bind_data: &mut BindState, indices: &[usize]) {
    let (Some(unnest), Some((&column, mut rest))) =
        (bind_data.unnest.as_mut(), indices.split_first())
    else {
        return;
    };
    if column != unnest.storage_idx && !unnest.zip_columns.contains(&column) {
        return;
    }
    let column = column as u64;
    let mut fields = Vec::new();
    if rest.is_empty() {
        fields.push(OutputField {
            column,
            path: Vec::new(),
        });
    }
    while let Some((&length, tail)) = rest.split_first() {
        let Some((path, next)) = tail.split_at_checked(length) else {
            return;
        };
        if path.is_empty() {
            return;
        }
        fields.push(OutputField {
            column,
            path: path.iter().map(|&i| i as u64).collect(),
        });
        rest = next;
    }
    unnest.output_fields.extend(fields);
}

impl OutputField {
    fn resolve(&self, mut path: FieldPath, mut dtype: DType) -> Option<FieldPath> {
        for &step in &self.path {
            let index = usize::try_from(step).ok()?;
            match dtype {
                DType::Struct(fields, _) => {
                    path = path.push(Field::Name(fields.field_name(index)?.clone()));
                    dtype = fields.field_by_index(index)?;
                }
                DType::List(item, _) | DType::FixedSizeList(item, _, _) if index == 0 => {
                    path = path.push(Field::ElementType);
                    dtype = item.as_ref().clone();
                }
                _ => return None,
            }
        }
        Some(path)
    }
}

impl UnnestPushdown {
    /// Include all other output fields. Filters have separate inputs and
    /// the projection itself retains the original struct order and validity.
    pub(super) fn output_paths(&self, bind: &BindState, projection: &DType) -> Vec<FieldPath> {
        if self.output_fields.is_empty() {
            return Vec::new();
        }
        let mut paths = Vec::new();
        let fields = projection.as_struct_fields();
        for (name, dtype) in fields.names().iter().zip(fields.fields()) {
            let base = FieldPath::from_name(name.clone());
            let start = paths.len();
            for field in &self.output_fields {
                if usize::try_from(field.column)
                    .ok()
                    .and_then(|index| bind.columns.get(index))
                    .is_some_and(|c| c.name == name.as_ref())
                {
                    let Some(path) = field.resolve(base.clone(), dtype.clone()) else {
                        // A rewritten projection or changed schema needs the full value.
                        return Vec::new();
                    };
                    paths.push(path);
                }
            }
            if paths.len() == start {
                paths.push(base);
            }
        }
        paths
    }
}
