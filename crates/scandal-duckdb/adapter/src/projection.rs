// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
use std::ops::Range;

use num_traits::AsPrimitive as _;
use vortex::dtype::DType;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::col;
use vortex::expr::pack;
use vortex::expr::root;
use vortex::scan::selection::Selection;

use crate::convert::ConvertCtx;
use crate::convert::FilterConjuncts;
use crate::convert::try_from_table_filter;
use crate::convert::try_from_virtual_column_filter;
use crate::duckdb::LogicalType;
use crate::duckdb::TableFilterSetRef;
use crate::table_function::UnnestPushdown;

// See MultiFileReader for constants

// SAFETY: The C++ bridge statically initializes both symbols. DuckDB's idx_t is u64,
// and the reference points to DuckDB's immutable virtual column threshold.
unsafe extern "C" {
    /// "file_row_number" virtual column
    #[link_name = "DUCKDB_VX_FILE_ROW_NUMBER_COLUMN_ID"]
    pub(crate) safe static FILE_ROW_NUMBER_COLUMN_IDX: u64;

    #[link_name = "DUCKDB_VX_VIRTUAL_COLUMN_START_REF"]
    safe static VIRTUAL_COLUMN_START: &'static u64;
}

/// See duckdb/src/common/constants.cpp
pub(crate) fn is_virtual_column(id: u64) -> bool {
    id >= *VIRTUAL_COLUMN_START
}

#[derive(Debug, Clone)]
pub struct DuckdbField {
    pub name: String,
    pub logical_type: LogicalType,
    pub dtype: DType,
    /// Expression to use instead of get_item(col, root()), e.g. len(col).
    pub projection_expr: Option<Expression>,
}

impl DuckdbField {
    /// The value DuckDB sees in this slot, after projection pushdown.
    pub(crate) fn expression(&self) -> Expression {
        self.projection_expr
            .clone()
            .unwrap_or_else(|| col(self.name.as_str()))
    }
}

pub struct Projection {
    pub projection: Expression,
    pub file_row_number_column_pos: Option<usize>,
}

impl Projection {
    /// DuckDB supplies the output slots in order. ScanDAL delivers positions
    /// separately from the projected values.
    pub fn new(column_ids: &[u64], fields: &[DuckdbField]) -> Self {
        let mut exprs = Vec::with_capacity(column_ids.len());
        let mut file_row_number_column_pos = None;
        let mut is_star = true;
        for &id in column_ids {
            if id == FILE_ROW_NUMBER_COLUMN_IDX {
                file_row_number_column_pos = Some(exprs.len());
            } else if !is_virtual_column(id) {
                let index: usize = id.as_();
                let field = &fields[index];
                is_star &= index == exprs.len() && field.projection_expr.is_none();
                exprs.push((field.name.as_str(), field.expression()));
            }
        }
        let projection =
            if is_star && exprs.len() == fields.len() && file_row_number_column_pos.is_none() {
                root()
            } else {
                pack(exprs, false.into())
            };
        Self {
            projection,
            file_row_number_column_pos,
        }
    }
}

pub struct Filter {
    pub filter: Option<BoundExpression>,
    pub row_selection: Selection,
    pub row_range: Option<Range<u64>>,
}

fn push_filter_expr(filter_exprs: &mut Vec<Expression>, expr: &Expression) {
    if !filter_exprs.iter().any(|existing| existing == expr) {
        filter_exprs.push(expr.clone());
    }
}

impl FilterConjuncts {
    pub(crate) fn collect_multi<'a>(
        &mut self,
        filters: &TableFilterSetRef,
        field: impl Fn(u64) -> Option<&'a DuckdbField>,
    ) -> VortexResult<()> {
        // References are local to the filter. Map through the GET's projection
        // to the stored columns before applying output expressions.
        for (expr, slots) in filters.multi() {
            let columns = slots
                .into_iter()
                .map(|slot| Some(col(field(slot)?.name.as_str())))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| vortex_err!("invalid multi-column filter projection"))?;
            self.collect_bound_filter(expr, ConvertCtx::References(&columns))?;
        }
        Ok(())
    }

    fn bind(
        mut self,
        dtype: &DType,
    ) -> VortexResult<(Option<BoundExpression>, Option<BoundExpression>)> {
        // A required occurrence takes precedence over any optional duplicate.
        self.advisory.retain(|expr| !self.required.contains(expr));
        let bind = |expressions: Vec<Expression>| {
            and_collect(expressions)
                .map(|expr| expr.bind(dtype)?.optimize_recursive())
                .transpose()
        };
        Ok((bind(self.required)?, bind(self.advisory)?))
    }
}

impl Filter {
    /// Variant of [`Self::new_with_unnest`] for unnest scans: any dynamic/table filter targeting the unnested
    /// column runs on one element, or on the padded virtual row for zipped lists.
    pub fn new_with_unnest(
        table_filter_set: Option<&TableFilterSetRef>,
        column_ids: &[u64],
        column_fields: &[DuckdbField],
        additional_filters: &FilterConjuncts,
        dtype: &DType,
        unnest_col: Option<(&UnnestPushdown, &DType)>,
    ) -> VortexResult<(Self, Vec<Expression>, Option<BoundExpression>)> {
        let mut filters = FilterConjuncts::default();
        let mut unnest_elem_filter_exprs = Vec::new();
        if let Some(filter) = table_filter_set {
            filters.collect_multi(filter, |slot| {
                let field = column_ids.get(usize::try_from(slot).ok()?)?;
                column_fields.get(usize::try_from(*field).ok()?)
            })?;
            for (idx, ex) in filter.into_iter().filter(|(idx, _)| {
                let idx_u: usize = idx.as_();
                !is_virtual_column(column_ids[idx_u])
            }) {
                let idx_u: usize = idx.as_();
                let col_idx: usize = column_ids[idx_u].as_();
                if let Some((unnest, elem_dtype)) = unnest_col
                    && (col_idx == unnest.storage_idx || unnest.zip_columns.contains(&col_idx))
                {
                    let field = &column_fields[col_idx];
                    let (expr, dtype) = if unnest.zip_columns.is_empty() {
                        (root(), elem_dtype)
                    } else {
                        (col(field.name.as_str()), &field.dtype)
                    };
                    if let Some(expr) = try_from_table_filter(ex, &expr, dtype)? {
                        push_filter_expr(&mut unnest_elem_filter_exprs, &expr);
                    }
                    continue;
                }
                let field = column_fields.get(col_idx).vortex_expect("exists");
                filters.collect_table_filter(ex, &field.name, dtype)?;
            }
        }

        for expr in &additional_filters.required {
            push_filter_expr(&mut filters.required, expr);
        }
        for expr in &additional_filters.advisory {
            push_filter_expr(&mut filters.advisory, expr);
        }

        let mut row_selection = Selection::All;
        let mut row_range = None;
        if let Some(filter) = table_filter_set {
            for (idx, expression) in filter.into_iter() {
                let idx: usize = idx.as_();
                if column_ids[idx] == FILE_ROW_NUMBER_COLUMN_IDX {
                    (row_selection, row_range) = try_from_virtual_column_filter(expression)?;
                }
            }
        };

        let (filter, advisory) = filters.bind(dtype)?;

        let out = Self {
            filter,
            row_selection,
            row_range,
        };
        Ok((out, unnest_elem_filter_exprs, advisory))
    }
}

pub fn extract_schema_from_dtype(dtype: &DType) -> VortexResult<Vec<DuckdbField>> {
    let struct_dtype = dtype
        .as_struct_fields_opt()
        .ok_or_else(|| vortex_err!("Vortex file must contain a struct array at the top level"))?;

    let len = struct_dtype.names().len();
    let mut fields = Vec::with_capacity(len);

    for (field_name, field_dtype) in struct_dtype.names().iter().zip(struct_dtype.fields()) {
        let logical_type = LogicalType::try_from(&field_dtype)?;
        fields.push(DuckdbField {
            name: field_name.to_string(),
            logical_type,
            dtype: field_dtype,
            projection_expr: None,
        });
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use vortex::dtype::DType;
    use vortex::dtype::{Nullability, PType};
    use vortex::expr::gt;
    use vortex::expr::lit;
    use vortex::expr::pack;
    use vortex::expr::root;
    use vortex::layout::layouts::row_idx::row_idx;

    use super::*;

    fn field(name: &str) -> DuckdbField {
        DuckdbField {
            name: name.to_owned(),
            logical_type: LogicalType::null(),
            dtype: DType::Null,
            projection_expr: None,
        }
    }

    #[test]
    fn projection_respects_slot_order_positions_and_expressions() {
        let mut fields = [field("a"), field("b"), field("c")];
        assert_eq!(Projection::new(&[0, 1, 2], &fields).projection, root());
        let output = Projection::new(&[2, FILE_ROW_NUMBER_COLUMN_IDX, 0], &fields);
        assert_eq!(output.file_row_number_column_pos, Some(1));
        assert_eq!(
            output.projection,
            pack([("c", col("c")), ("a", col("a"))], false.into())
        );
        assert_ne!(Projection::new(&[0, 1, 1], &fields).projection, root());
        fields[1].projection_expr = Some(lit(2i32));
        assert_eq!(
            Projection::new(&[0, 1, 2], &fields).projection,
            pack(
                [("a", col("a")), ("b", lit(2i32)), ("c", col("c"))],
                false.into()
            )
        );
    }

    #[test]
    fn optional_conjuncts_cannot_weaken_required_filters() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let required = gt(root(), lit(10i32));
        let advisory = gt(root(), lit(20i32));
        let mut filters = FilterConjuncts::default();
        filters.push(required.clone(), true);
        filters.push(advisory.clone(), true);
        filters.push(required.clone(), false);

        let (exact, hint) = filters.bind(&dtype)?;
        assert_eq!(exact, Some(required.bind(&dtype)?.optimize_recursive()?));
        assert_eq!(hint, Some(advisory.bind(&dtype)?.optimize_recursive()?));

        let mut virtual_filter = FilterConjuncts::default();
        let range = gt(row_idx(), lit(3u64));
        virtual_filter.push(range.clone(), true);
        assert_eq!(virtual_filter.required, vec![range]);
        assert!(virtual_filter.advisory.is_empty());
        Ok(())
    }

    #[test]
    fn test_push_filter_expr_preserves_order() {
        let first = col("first");
        let second = col("second");

        let mut filter_exprs = Vec::new();
        push_filter_expr(&mut filter_exprs, &first);
        push_filter_expr(&mut filter_exprs, &second);
        push_filter_expr(&mut filter_exprs, &first);

        assert_eq!(filter_exprs, vec![first, second]);
    }
}
