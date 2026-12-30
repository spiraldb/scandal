// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::ops::Range;

use itertools::Itertools;
use scandal::condition::membership::in_list_of;
use tracing::debug;
use vortex::buffer::Buffer;
use vortex::dtype::DType;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_err;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::col;
use vortex::expr::dynamic_with_mode;
use vortex::expr::get_item;
use vortex::expr::is_not_null;
use vortex::expr::is_null;
use vortex::expr::lit;
use vortex::expr::or_collect;
use vortex::layout::layouts::row_idx::row_idx;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::operators::CompareOperator;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::compare::compare;
use super::compare::compare_mode;
use super::expr::ConvertCtx;
use super::expr::try_from_bound_expression_with_col_sub;
use crate::cpp::DUCKDB_VX_EXPR_TYPE;
use crate::duckdb::DynamicFilter;
use crate::duckdb::ExpressionClass;
use crate::duckdb::ExpressionRef;
use crate::duckdb::ExtractedValue;
use crate::duckdb::TableFilterClass;
use crate::duckdb::TableFilterRef;
use crate::duckdb::ValueRef;

/// DuckDB retains responsibility for predicates explicitly wrapped as optional.
/// Only independent conjuncts may be skipped during execution.
#[derive(Clone, Default)]
pub struct FilterConjuncts {
    pub required: Vec<Expression>,
    pub advisory: Vec<Expression>,
}

impl FilterConjuncts {
    pub fn is_empty(&self) -> bool {
        self.required.is_empty() && self.advisory.is_empty()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Expression> {
        self.required.iter().chain(&self.advisory)
    }

    pub(crate) fn push(&mut self, expr: Expression, optional: bool) {
        fn references_row_number(expr: &Expression) -> bool {
            *expr == row_idx() || expr.children().iter().any(references_row_number)
        }
        if optional && !references_row_number(&expr) {
            self.advisory.push(expr);
        } else {
            self.required.push(expr);
        }
    }

    // DuckDB binds static and dynamic table filters to storage before it
    // pushes a projection. Never substitute a projected value here.
    pub(crate) fn collect_table_filter(
        &mut self,
        value: &TableFilterRef,
        name: &str,
        dtype: &DType,
    ) -> VortexResult<()> {
        self.collect_at(value, &col(name), dtype)
    }

    fn collect_at(
        &mut self,
        value: &TableFilterRef,
        col: &Expression,
        dtype: &DType,
    ) -> VortexResult<()> {
        match value.as_class() {
            TableFilterClass::ConjunctionAnd(and) => {
                for child in and.children() {
                    self.collect_at(child, col, dtype)?;
                }
            }
            TableFilterClass::ExpressionRef(expr) => {
                self.collect_bound_filter(expr, ConvertCtx::Stored(col))?;
            }
            TableFilterClass::StructExtract(index, child) => {
                self.collect_at(child, &struct_field(col, dtype, index)?, dtype)?;
            }
            TableFilterClass::Optional(child) => {
                if let Ok(expr) = convert_term(child.as_class(), col, dtype) {
                    self.push(expr, true);
                }
            }
            class => self.required.push(convert_term(class, col, dtype)?),
        }
        Ok(())
    }
}

pub fn try_from_table_filter(
    value: &TableFilterRef,
    col: &Expression,
    scope_dtype: &DType,
) -> VortexResult<Option<Expression>> {
    let mut filters = FilterConjuncts::default();
    filters.collect_at(value, col, scope_dtype)?;
    Ok(and_collect(
        filters.required.into_iter().chain(filters.advisory),
    ))
}

fn struct_field(col: &Expression, scope: &DType, index: usize) -> VortexResult<Expression> {
    let dtype = col.return_dtype(scope)?;
    let field = dtype
        .as_struct_fields_opt()
        .and_then(|fields| fields.names().get(index))
        .ok_or_else(|| vortex_err!("missing struct field {index} in {dtype}"))?;
    Ok(get_item(field.clone(), col.clone()))
}

// Once inside a term (especially OR), partial conversion can change its
// meaning. Only the outer conjunct collector may discard a whole optional term.
fn convert_term(
    class: TableFilterClass<'_>,
    col: &Expression,
    scope_dtype: &DType,
) -> VortexResult<Expression> {
    Ok(match class {
        TableFilterClass::ConstantComparison(const_) => {
            let scalar: Scalar = const_.value.try_into()?;
            let dtype = scalar.dtype().clone();

            compare(
                const_.operator.try_into()?,
                &dtype,
                col.clone(),
                lit(scalar),
            )
        }
        TableFilterClass::ConjunctionAnd(and) => {
            let children: Vec<_> = and
                .children()
                .map(|child| convert_term(child.as_class(), col, scope_dtype))
                .try_collect()?;
            and_collect(children).unwrap_or_else(|| lit(true))
        }
        TableFilterClass::ConjunctionOr(or) => {
            let children: Vec<_> = or
                .children()
                .map(|child| convert_term(child.as_class(), col, scope_dtype))
                .try_collect()?;
            or_collect(children).unwrap_or_else(|| lit(false))
        }
        TableFilterClass::IsNull => is_null(col.clone()),
        TableFilterClass::IsNotNull => is_not_null(col.clone()),
        TableFilterClass::StructExtract(index, child) => {
            return convert_term(
                child.as_class(),
                &struct_field(col, scope_dtype, index)?,
                scope_dtype,
            );
        }
        TableFilterClass::Optional(child) => {
            return convert_term(child.as_class(), col, scope_dtype);
        }
        TableFilterClass::InFilter(values) => {
            let scalars: Vec<_> = values.iter().map(Scalar::try_from).try_collect()?;
            assert!(
                !scalars.is_empty(),
                "IN filter must have at least one value"
            );
            let dtype = scalars[0].dtype().clone();
            let mode = compare_mode(&dtype);
            in_list_of(col.clone(), dtype, scalars, mode)?
        }
        TableFilterClass::Dynamic(dynamic) => {
            dynamic_filter_expr(dynamic, col.return_dtype(scope_dtype)?, col.clone())?
        }
        TableFilterClass::ExpressionRef(expr) => try_from_bound_expression_with_col_sub(expr, col)?
            .ok_or_else(|| vortex_err!("cannot execute DuckDB filter term {expr}"))?,
        TableFilterClass::LegacyJoin => vortex_bail!("expected an optional join filter"),
    })
}

/// A filter expression that rereads shared dynamic filter value on every
/// evaluation.
pub(super) fn dynamic_filter_expr(
    dynamic: DynamicFilter,
    dtype: DType,
    child: Expression,
) -> VortexResult<Expression> {
    let op = match dynamic.operator {
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_EQUAL => CompareOperator::Eq,
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_NOTEQUAL => CompareOperator::NotEq,
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_LESSTHAN => CompareOperator::Lt,
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_GREATERTHAN => CompareOperator::Gt,
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_LESSTHANOREQUALTO => CompareOperator::Lte,
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_GREATERTHANOREQUALTO => {
            CompareOperator::Gte
        }
        _ => {
            vortex_bail!("unsupported dynamic filter operator {:?}", dynamic.operator)
        }
    };
    let data = dynamic.data;
    let mode = compare_mode(&dtype);

    Ok(dynamic_with_mode(
        op,
        mode,
        move || {
            let value = data.latest()?;
            let scalar = Scalar::try_from(&*value)
                .vortex_expect("failed to convert dynamic filter value to scalar");
            scalar.into_value()
        },
        dtype,
        true, // If there is no value, we say that all rows pass the dynamic filter.
        child,
    ))
}

fn nonnegative_number_from_value(value: &ValueRef) -> VortexResult<u64> {
    match value.extract() {
        ExtractedValue::BigInt(i) => {
            u64::try_from(i).map_err(|_| vortex_err!("negative value: {i}"))
        }
        ExtractedValue::Integer(i) => {
            u64::try_from(i).map_err(|_| vortex_err!("negative value: {i}"))
        }
        ExtractedValue::UBigInt(u) => Ok(u),
        ExtractedValue::UInteger(u) => Ok(u64::from(u)),
        _ => vortex_bail!("unexpected value type"),
    }
}

fn row_range_from_comparison(operator: DUCKDB_VX_EXPR_TYPE, n: u64) -> Option<Range<u64>> {
    match operator {
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_EQUAL => Some(n..n.saturating_add(1)),
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_GREATERTHANOREQUALTO => Some(n..u64::MAX),
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_GREATERTHAN => {
            Some(n.saturating_add(1)..u64::MAX)
        }
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_LESSTHANOREQUALTO => {
            Some(0..n.saturating_add(1))
        }
        DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_LESSTHAN => Some(0..n),
        _ => None,
    }
}

fn intersect_sorted(left: &[u64], right: &[u64]) -> Vec<u64> {
    let mut result = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < left.len() && j < right.len() {
        match left[i].cmp(&right[j]) {
            std::cmp::Ordering::Equal => {
                result.push(left[i]);
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
        }
    }
    result
}

fn intersect_virtual_filters(
    terms: impl Iterator<Item = VortexResult<(Selection, Option<Range<u64>>)>>,
) -> VortexResult<(Selection, Option<Range<u64>>)> {
    let mut has_range = false;
    let mut start = 0u64;
    let mut end = u64::MAX;
    let mut indices: Option<Vec<u64>> = None;
    for term in terms {
        let (sel, range) = term?;
        if let Selection::IncludeByIndex(buf) = sel {
            indices = Some(match indices {
                None => buf.as_slice().to_vec(),
                Some(existing) => intersect_sorted(&existing, buf.as_slice()),
            });
        }
        if let Some(r) = range {
            has_range = true;
            start = start.max(r.start);
            end = end.min(r.end);
        }
    }
    let range = has_range.then_some(if start < end { start..end } else { 0..0 });
    let sel = indices
        .map(|v| StrictSortedBuffer::try_new(Buffer::from_iter(v)).map(Selection::IncludeByIndex))
        .transpose()?
        .unwrap_or(Selection::All);
    Ok((sel, range))
}

/// Since 2.0 some filters are ExpressionRef instead of TableFilterRef
pub(crate) fn try_from_v2_virtual_column_filter(
    expr: &ExpressionRef,
) -> VortexResult<(Selection, Option<Range<u64>>)> {
    // DuckDB may combine an optional row-id IN list with an opaque
    // join prefilter. Each conjunct alone restricts candidate positions.
    if let Some(ExpressionClass::BoundConjunction(and)) = expr.as_class()
        && and.op == DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_CONJUNCTION_AND
    {
        return intersect_virtual_filters(and.children().map(try_from_v2_virtual_column_filter));
    }
    let inner = match expr.as_class() {
        Some(ExpressionClass::BoundFunction(function)) => function.optional().unwrap_or(expr),
        _ => expr,
    };
    match inner.as_class() {
        Some(ExpressionClass::BoundOperator(op))
            if op.op == DUCKDB_VX_EXPR_TYPE::DUCKDB_VX_EXPR_TYPE_COMPARE_IN =>
        {
            let mut children = op.children();
            if !matches!(
                children.next().and_then(ExpressionRef::as_class),
                Some(ExpressionClass::BoundRef | ExpressionClass::BoundColumnRef(_))
            ) {
                return Ok((Selection::All, None));
            }
            let indices = children
                .map(|child| match child.as_class() {
                    Some(ExpressionClass::BoundConstant(constant)) => {
                        nonnegative_number_from_value(constant.value).ok()
                    }
                    _ => None,
                })
                .collect::<Option<Vec<u64>>>();
            let Some(mut indices) = indices.filter(|indices| !indices.is_empty()) else {
                return Ok((Selection::All, None));
            };
            indices.sort_unstable();
            indices.dedup();
            Ok((
                Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter(indices))?),
                None,
            ))
        }
        Some(ExpressionClass::BoundComparison(cmp)) => {
            if matches!(
                cmp.left.as_class(),
                Some(ExpressionClass::BoundRef | ExpressionClass::BoundColumnRef(_))
            ) && let Some(ExpressionClass::BoundConstant(constant)) = cmp.right.as_class()
                && let Ok(n) = nonnegative_number_from_value(constant.value)
            {
                return Ok((Selection::All, row_range_from_comparison(cmp.op, n)));
            }
            Ok((Selection::All, None))
        }
        _ => Ok((Selection::All, None)),
    }
}

/// For constant comparison on IN filters over file_index or file_row_number
/// virtual column, create a selection and a range covering the same range as
/// expressions do.
pub fn try_from_virtual_column_filter(
    filter: &TableFilterRef,
) -> VortexResult<(Selection, Option<Range<u64>>)> {
    match filter.as_class() {
        TableFilterClass::ExpressionRef(expr) => try_from_v2_virtual_column_filter(expr),
        TableFilterClass::InFilter(values) => {
            let mut indices = values
                .iter()
                .map(nonnegative_number_from_value)
                .collect::<VortexResult<Vec<u64>>>()?;
            indices.sort_unstable();
            indices.dedup();
            Ok((
                Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter(indices))?),
                None,
            ))
        }
        TableFilterClass::ConstantComparison(const_) => {
            let n = nonnegative_number_from_value(const_.value)?;
            Ok((
                Selection::All,
                row_range_from_comparison(const_.operator, n),
            ))
        }
        TableFilterClass::ConjunctionAnd(conj) => {
            intersect_virtual_filters(conj.children().map(try_from_virtual_column_filter))
        }
        TableFilterClass::Optional(child) => try_from_virtual_column_filter(child).or_else(|_| {
            debug!("rejecting unknown optional filter {child:?}");
            Ok((Selection::All, None))
        }),
        _ => {
            debug!("rejecting unknown filter {filter:?}");
            Ok((Selection::All, None))
        }
    }
}
