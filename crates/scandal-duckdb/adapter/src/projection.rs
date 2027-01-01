// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
use std::ops::Range;

use num_traits::AsPrimitive as _;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::col;
#[cfg(test)]
use vortex::expr::get_item;
use vortex::expr::lit;
use vortex::expr::pack;
use vortex::expr::root;
use vortex::expr::select;
use vortex::layout::layouts::row_idx::row_idx;
use vortex::scalar::Scalar;
use vortex::scan::selection::Selection;
use vortex_utils::aliases::hash_set::HashSet;

use crate::convert::ConvertCtx;
use crate::convert::FilterConjuncts;
use crate::convert::try_from_table_filter;
use crate::convert::try_from_virtual_column_filter;
use crate::duckdb::LogicalType;
use crate::duckdb::TableFilterSetRef;
use crate::table_function::{ColumnAggregate, UnnestPushdown};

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

#[cfg_attr(test, derive(Clone))]
pub struct ProjectionInput<'a> {
    /// Columns Duckdb wants us to read. These are usually columns that are
    /// part of projection (i.e. SELECT) but also, due to a bug in
    /// MultiFileReader, columns in WHERE which are present in LOGICAL_GET's
    /// table_filters. MultiFileReader wants output to have all columns from
    /// column_ids.
    pub column_ids: &'a [u64],
    /// Empty (then you need to use column_ids) or otherwise columns which
    /// are part of SELECT. If projection_ids are non-empty, we avoid reading
    /// and decoding columns which are in column_ids but not in projection_ids.
    pub projection_ids: &'a [u64],
    pub column_fields: &'a [DuckdbField],
}

impl Projection {
    pub fn new(input: ProjectionInput<'_>, positions_from_batch: bool) -> Self {
        let projection_ids: HashSet<u64> = input.projection_ids.iter().copied().collect();
        // If projection ids are empty, use column_ids.
        // See duckdb/src/planner/operator/logical_get.cpp#L168
        let is_projected =
            |pos: usize| projection_ids.is_empty() || projection_ids.contains(&(pos as u64));

        let mut exprs = Vec::with_capacity(input.column_ids.len() + 1);
        let mut file_row_number_column_pos = None;
        let mut is_star = true;
        let mut real_column_count = 0;

        // DuckDB uses u64 as column indices but Rust uses usize
        for (column_pos, &column_id) in input.column_ids.iter().enumerate() {
            if column_id == FILE_ROW_NUMBER_COLUMN_IDX {
                is_star = false;
                if is_projected(column_pos) {
                    file_row_number_column_pos = Some(exprs.len());
                } else {
                    // filter-only column needs to be emitted only for output
                    // vector position match, it will never be read
                    let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
                    exprs.push(("file_row_number", lit(Scalar::null(dtype))));
                }
                continue;
            }

            if is_virtual_column(column_id) {
                continue;
            }

            let field_idx: usize = column_id.as_();
            let column_field = &input.column_fields[field_idx];
            let name = column_field.name.as_str();

            if !is_projected(column_pos) {
                is_star = false;
                // filter-only column needs to be emitted only for output
                // vector position match, it will never be read
                exprs.push((name, lit(Scalar::null(column_field.dtype.as_nullable()))));
                continue;
            }

            // In SELECT * DuckDB requests all columns from 0 to column_fields in
            // increasing order. After removing virtual columns, compare column_id
            // with (0..column_fields.len()) range.
            is_star &= column_id == real_column_count;

            is_star &= column_field.projection_expr.is_none();
            exprs.push((name, column_field.expression()));
            real_column_count += 1;
        }
        // Duckdb can request less columns than there are in table i.e. [0, 1] with
        // 5 columns total.
        is_star &= real_column_count == input.column_fields.len() as u64;

        if is_star {
            return Projection {
                projection: root(),
                file_row_number_column_pos: None,
            };
        }
        if file_row_number_column_pos.is_some() && !positions_from_batch {
            // row_idx will be moved to correct position in scan(), prepend here
            exprs.insert(0, ("file_row_number", row_idx()));
        }
        Self {
            projection: pack(exprs, false.into()),
            file_row_number_column_pos,
        }
    }

    // Create a projection for aggregate scan
    pub fn new_aggregate(aggregates: &[ColumnAggregate], fields: &[DuckdbField]) -> Self {
        let mut exprs = Vec::with_capacity(aggregates.len());
        let mut seen: HashSet<u64> = HashSet::with_capacity(aggregates.len());
        let mut has_columns_with_expr = false;
        for aggregate in aggregates {
            let ColumnAggregate::Real { projection_id, .. } = aggregate else {
                continue;
            };
            if !seen.insert(*projection_id) {
                continue;
            }
            let projection_id: usize = projection_id.as_();
            let field = &fields[projection_id];
            has_columns_with_expr |= field.projection_expr.is_some();
            exprs.push((field.name.as_str(), field.expression()));
        }
        let projection = if has_columns_with_expr {
            pack(exprs, false.into())
        } else {
            let names = exprs.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
            select(names, root())
        };
        Projection {
            projection,
            file_row_number_column_pos: None,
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
        allow_advisory: bool,
    ) -> VortexResult<(Option<BoundExpression>, Option<BoundExpression>)> {
        // A required occurrence takes precedence over any optional duplicate.
        self.advisory.retain(|expr| !self.required.contains(expr));
        if !allow_advisory {
            self.required.append(&mut self.advisory);
        }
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
        allow_advisory: bool,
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

        let (filter, advisory) = filters.bind(dtype, allow_advisory)?;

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
    use vortex::expr::and;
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
    fn test_select_star() {
        let ids = [0, 1, 2];
        let fields = [field("a"), field("b"), field("c")];

        let mut input = ProjectionInput {
            column_ids: &ids,
            projection_ids: &[],
            column_fields: &fields,
        };
        assert_eq!(Projection::new(input.clone(), false).projection, root());

        // file_row_number turns star into an explicit pack with row_idx first
        let ids = [FILE_ROW_NUMBER_COLUMN_IDX, 0, 1, 2];
        input.column_ids = &ids;
        let result = Projection::new(input.clone(), false);
        let expected = pack(
            [
                ("file_row_number", row_idx()),
                ("a", get_item("a", root())),
                ("b", get_item("b", root())),
                ("c", get_item("c", root())),
            ],
            false.into(),
        );
        assert_eq!(result.projection, expected);
        assert_eq!(result.file_row_number_column_pos, Some(0));

        input.column_ids = &[0, 1];
        assert_eq!(
            Projection::new(input.clone(), false).projection,
            pack(
                [("a", get_item("a", root())), ("b", get_item("b", root()))],
                false.into()
            )
        );

        input.column_ids = &[0, 2, 2];
        assert_eq!(
            Projection::new(input.clone(), false).projection,
            pack(
                [
                    ("a", get_item("a", root())),
                    ("c", get_item("c", root())),
                    ("c", get_item("c", root()))
                ],
                false.into()
            )
        );

        input.column_ids = &[2, 1, 0];
        assert_eq!(
            Projection::new(input.clone(), false).projection,
            pack(
                [
                    ("c", get_item("c", root())),
                    ("b", get_item("b", root())),
                    ("a", get_item("a", root()))
                ],
                false.into()
            )
        );

        // If any column has a projection expression, we can't use SELECT *
        let mut fields = [field("a"), field("b"), field("c")];
        fields[0].projection_expr = Some(lit(true));
        let input = ProjectionInput {
            column_ids: &[0, 1, 2],
            projection_ids: &[],
            column_fields: &fields,
        };
        assert_eq!(
            Projection::new(input, false).projection,
            pack(
                [
                    ("a", lit(true)),
                    ("b", get_item("b", root())),
                    ("c", get_item("c", root())),
                ],
                false.into()
            )
        );
    }

    #[test]
    fn test_projections() {
        let fields = [field("a"), field("b"), field("c")];

        let input = ProjectionInput {
            column_ids: &[0, 1, 2],
            projection_ids: &[0, 2],
            column_fields: &fields,
        };
        let projection = Projection::new(input, false).projection;
        let expected = pack(
            [
                ("a", get_item("a", root())),
                ("b", lit(Scalar::null(DType::Null))),
                ("c", get_item("c", root())),
            ],
            false.into(),
        );
        assert_eq!(projection, expected);

        let input = ProjectionInput {
            column_ids: &[FILE_ROW_NUMBER_COLUMN_IDX, 0],
            projection_ids: &[1],
            column_fields: &fields,
        };
        let result = Projection::new(input, false);
        let frn_dtype = DType::Primitive(PType::U64, Nullability::Nullable);
        let expected = pack(
            [
                ("file_row_number", lit(Scalar::null(frn_dtype))),
                ("a", get_item("a", root())),
            ],
            false.into(),
        );
        assert_eq!(result.projection, expected);
        assert_eq!(result.file_row_number_column_pos, None);

        let input = ProjectionInput {
            column_ids: &[0, FILE_ROW_NUMBER_COLUMN_IDX, 1],
            projection_ids: &[0, 1],
            column_fields: &fields,
        };
        let result = Projection::new(input, false);
        let expected = pack(
            [
                ("file_row_number", row_idx()),
                ("a", get_item("a", root())),
                ("b", lit(Scalar::null(DType::Null))),
            ],
            false.into(),
        );
        assert_eq!(result.projection, expected);
        assert_eq!(result.file_row_number_column_pos, Some(1));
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

        let (exact, hint) = filters.clone().bind(&dtype, true)?;
        assert_eq!(exact, Some(required.bind(&dtype)?.optimize_recursive()?));
        assert_eq!(hint, Some(advisory.bind(&dtype)?.optimize_recursive()?));

        let (exact, hint) = filters.bind(&dtype, false)?;
        let combined = and(required, advisory);
        assert_eq!(exact, Some(combined.bind(&dtype)?.optimize_recursive()?));
        assert!(hint.is_none());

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
