// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::borrow::Cow;

use num_traits::AsPrimitive;
use scandal::plan::AggRequest;
use scandal::plan::Emit;
use scandal::plan::IntegerSum;
use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use tracing::debug;
use vortex::dtype::DType;
use vortex::dtype::FieldPath;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::expr::BoundExpression;
use vortex::expr::and_collect;
use vortex::expr::lit;
use vortex::expr::root;
use vortex::scalar::Scalar;

use crate::cpp::DUCKDB_TYPE;
use crate::duckdb::DataChunkRef;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableInitInput;
use crate::duckdb::Value;
use crate::projection::Filter;
use crate::projection::Projection;

use super::BindState;
use super::ColumnAggregate;
use super::extract::Extract;
use super::optimize_and_bind;

pub(crate) fn write_aggregates(
    aggregates: &[ColumnAggregate],
    scalars: Vec<Scalar>,
    chunk: &mut DataChunkRef,
) -> VortexResult<bool> {
    for (idx, (aggregate, scalar)) in aggregates.iter().zip(scalars).enumerate() {
        let value = match aggregate {
            ColumnAggregate::CountStar => {
                let count = scalar
                    .as_primitive_opt()
                    .and_then(|p| p.as_::<u64>())
                    .unwrap_or(0) as i64;
                Value::from(count)
            }
            ColumnAggregate::Real { .. } => {
                let expected = chunk.get_vector_mut(idx).logical_type();
                aggregate_output_value(scalar, &expected)?
            }
        };
        chunk.get_vector_mut(idx).reference_value(&value);
    }
    chunk.set_len(1);
    Ok(true)
}

pub(super) fn bind_aggregates(bind_data: &BindState) -> VortexResult<Emit> {
    if let Some(grouped) = bind_data.grouped_agg() {
        let keys = grouped
            .keys
            .iter()
            .cloned()
            .map(|expr| optimize_and_bind(expr, &bind_data.dtype))
            .collect::<VortexResult<Vec<_>>>()?;
        let measures = grouped
            .measures
            .iter()
            .map(|m| m.to_agg_request(&bind_data.dtype))
            .collect::<VortexResult<Vec<_>>>()?;
        return Emit::grouped_aggregate(keys, measures);
    }
    let mut agg_reqs = Vec::with_capacity(bind_data.aggregates().len());
    for spec in bind_data.aggregates() {
        match spec {
            ColumnAggregate::CountStar => agg_reqs.push(AggRequest::row_count()),
            ColumnAggregate::Real {
                projection_id,
                aggregate,
            } => {
                let column: usize = projection_id.as_();
                let field = &bind_data.columns[column];
                let bound = optimize_and_bind(field.expression(), &bind_data.dtype)?;
                agg_reqs.push(aggregate.bind(bound));
            }
        }
    }
    Ok(Emit::scalar_aggregate(agg_reqs))
}

/// Bind the filters and output slots requested by DuckDB.
pub(crate) fn bind_output(
    init_input: &TableInitInput,
    output_columns: &[u64],
) -> VortexResult<(Filter, Option<BoundExpression>, Emit, Option<usize>)> {
    let bind_data = init_input.bind_data();
    let rows = !bind_data.has_reduction();
    let mut columns = Cow::Borrowed(&bind_data.columns);
    let mut tree = init_input.extracts();
    while let Some((&[index, count], rest)) = tree.split_first() {
        tree = rest;
        let Some(field) = columns.to_mut().get_mut(usize::try_from(index)?) else {
            vortex_bail!("invalid DuckDB projection column")
        };
        field.projection_expr =
            Some(Extract::from_tree(count, &mut tree)?.project(field.expression(), &field.dtype)?);
    }
    let expansion = if let Some(unnest) = &bind_data.unnest {
        let path = FieldPath::from_name(unnest.list_col.as_str());
        let element = UnnestSpec::elem_dtype(&bind_data.dtype, &path)?;
        for &index in std::iter::once(&unnest.storage_idx).chain(&unnest.zip_columns) {
            let paths = unnest
                .output_fields
                .iter()
                .filter(|field| field.column == index as u64)
                .map(|field| field.path.as_slice())
                .collect::<Vec<_>>();
            if paths.is_empty() {
                continue;
            }
            let Some(column) = columns.to_mut().get_mut(index) else {
                vortex_bail!("missing unnest column")
            };
            column.projection_expr = Some(if matches!(paths.as_slice(), [[]]) {
                // Only the cardinality of this expansion is observed.
                lit(Scalar::default_value(&column.dtype))
            } else {
                Extract::from_paths(&paths)?.project(column.expression(), &column.dtype)?
            });
        }
        Some((unnest, path, element))
    } else {
        None
    };

    // Aggregate GETs already absorbed their filters and reindexed their slots.
    let mut predicates = Cow::Borrowed(&bind_data.filters);
    if bind_data.grouped_agg().is_some()
        && let Some(reduction) = &bind_data.reduction
        && let Some(filters) = init_input.table_filter_set()
    {
        // Only optional hints arrive after reduction pushdown. ScanDAL
        // checks their dependencies against the group keys.
        for (slot, filter) in filters {
            let Some(&id) = reduction.input_slots.get(usize::try_from(slot)?) else {
                continue;
            };
            let Some(field) = bind_data.columns.get(usize::try_from(id)?) else {
                continue;
            };
            let mut terms = crate::convert::FilterConjuncts::default();
            terms.collect_table_filter(filter, &field.name, &bind_data.dtype)?;
            predicates.to_mut().advisory.extend(terms.advisory);
        }
    }
    let (filter, dynamic_elem_filters, advisory) = Filter::new_with_unnest(
        rows.then(|| init_input.table_filter_set()).flatten(),
        init_input.column_ids(),
        &bind_data.columns,
        &predicates,
        &bind_data.dtype,
        expansion.as_ref().map(|(u, _, elem)| (*u, elem)),
    )?;
    let Projection {
        projection,
        file_row_number_column_pos,
    } = if rows {
        Projection::new(output_columns, &columns)
    } else {
        Projection {
            projection: root(),
            file_row_number_column_pos: None,
        }
    };
    debug!(
        %projection,
        filter = filter.filter
            .as_ref()
            .map_or_else(|| "true".to_string(), |f| f.to_string()),
        row_selection = ?filter.row_selection,
        row_range = ?filter.row_range,
        "table function scan input"
    );

    let emit = if let Some((unnest, list_path, elem_dtype)) = expansion {
        let zip_paths = unnest.zip_paths(bind_data);
        let virtual_dtype = UnnestSpec::virtual_row_dtype_zipped(
            &bind_data.dtype,
            &list_path,
            &zip_paths,
            UnnestNullHandling::Drop,
        )?;
        let projection = optimize_and_bind(projection, &virtual_dtype)?;
        let mut elements = unnest.element_filters.clone();
        let mut post = unnest.post_filters.clone();
        if zip_paths.is_empty() {
            elements.extend(dynamic_elem_filters);
        } else {
            post.extend(dynamic_elem_filters);
        }
        let elem_filter = and_collect(elements)
            .map(|expr| optimize_and_bind(expr, &elem_dtype))
            .transpose()?;
        let post_filter = and_collect(post)
            .map(|expr| optimize_and_bind(expr, &virtual_dtype))
            .transpose()?;
        let observed = unnest.output_paths(bind_data, projection.dtype());
        let spec = UnnestSpec::new(list_path, projection)
            .with_output_fields(observed)
            .with_zip_paths(zip_paths)
            .with_element_filter(elem_filter)
            .with_post_filter(post_filter);
        Emit::unnest(spec)
    } else if !rows {
        bind_aggregates(bind_data)?
    } else {
        Emit::Project(optimize_and_bind(projection, &bind_data.dtype)?)
    };
    Ok((filter, advisory, emit, file_row_number_column_pos))
}

fn aggregate_output_value(scalar: Scalar, expected: &LogicalTypeRef) -> VortexResult<Value> {
    let integer = |scalar: &Scalar| -> VortexResult<Option<i128>> {
        if scalar.dtype().is_decimal() {
            return IntegerSum::wide_value(scalar);
        }
        let primitive = scalar.as_primitive();
        Ok(match primitive.ptype() {
            PType::I64 => primitive.typed_value::<i64>().map(i128::from),
            PType::U64 => primitive.typed_value::<u64>().map(i128::from),
            other => {
                vortex_bail!("expected {expected:?} output type, got {other}")
            }
        })
    };
    match expected.as_type_id() {
        DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT => Ok(match integer(&scalar)? {
            Some(value) => Value::new_hugeint(value),
            None => Value::null(expected),
        }),
        DUCKDB_TYPE::DUCKDB_TYPE_BIGINT if scalar.dtype().is_unsigned_int() => {
            Ok(match integer(&scalar)? {
                Some(value) => Value::from(i64::try_from(value)?),
                None => Value::null(expected),
            })
        }
        DUCKDB_TYPE::DUCKDB_TYPE_DECIMAL => {
            let (width, scale) = expected.as_decimal();
            let ty = vortex::dtype::DecimalDType::try_new(width, scale.try_into()?)?;
            Value::try_from(scalar.cast(&DType::Decimal(ty, scalar.dtype().nullability()))?)
        }
        _ => Value::try_from(scalar),
    }
}
