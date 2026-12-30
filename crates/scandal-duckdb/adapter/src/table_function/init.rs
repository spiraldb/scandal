// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::borrow::Cow;
#[cfg(feature = "_extension")]
use std::sync::atomic::AtomicU64;
#[cfg(feature = "_extension")]
use std::sync::atomic::Ordering;

use num_traits::AsPrimitive;
#[cfg(feature = "_extension")]
use parking_lot::Mutex;
use scandal::plan::AggRequest;
use scandal::plan::Emit;
use scandal::plan::IntegerSum;
use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use tracing::debug;
#[cfg(feature = "_extension")]
use vortex::aggregate_fn::DynAccumulator;
use vortex::aggregate_fn::combined::Combined;
use vortex::aggregate_fn::fns::sum_v2::SumV2;
#[cfg(feature = "_extension")]
use vortex::array::ArrayRef;
#[cfg(feature = "_extension")]
use vortex::array::Canonical;
#[cfg(feature = "_extension")]
use vortex::array::ExecutionCtx;
#[cfg(feature = "_extension")]
use vortex::array::arrays::Struct;
#[cfg(feature = "_extension")]
use vortex::array::arrays::StructArray;
use vortex::dtype::DType;
use vortex::dtype::FieldPath;
use vortex::dtype::PType;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::expr::and_collect;
use vortex::expr::get_item;
use vortex::expr::lit;
use vortex::expr::pack;
use vortex::expr::root;
use vortex::expr::{BoundExpression, Expression};
use vortex::scalar::Scalar;
#[cfg(feature = "_extension")]
use vortex_utils::aliases::hash_map::HashMap;

use crate::convert::integer_mean::IntegerMean;
use crate::cpp::DUCKDB_TYPE;
use crate::duckdb::DataChunkRef;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableInitInput;
use crate::duckdb::Value;
#[cfg(feature = "_extension")]
use crate::projection::DuckdbField;
use crate::projection::Filter;
use crate::projection::Projection;
use crate::projection::ProjectionInput;

#[cfg(feature = "_extension")]
use super::AggregateState;
use super::BindState;
use super::ColumnAggregate;
#[cfg(feature = "_extension")]
use super::GlobalState;
use super::UnnestPushdown;
#[cfg(feature = "_extension")]
use super::aggregate::aggregate_input_dtype;
use super::optimize_and_bind;

#[cfg(feature = "_extension")]
/// Called by every thread when all work is done. May be called multiple times
/// by same thread. Caller (us) must synchronize to ensure the final chunk
/// population happens only once. Returns true if any data was appended to
/// "chunk".
pub fn finalize_scan(global: &GlobalState, chunk: &mut DataChunkRef) -> VortexResult<bool> {
    if global.aggregates.is_empty() {
        return Ok(false);
    }
    let mut state = global.aggregate_state.lock();
    if state.active_threads != 0 || state.output_row_written {
        return Ok(false);
    }
    state.output_row_written = true;

    let (base, rest) = state
        .partials
        .split_first_mut()
        .vortex_expect("no local state");
    for other in rest.iter_mut() {
        for ((_, acc), (_, part)) in base.iter_mut().zip(other.iter_mut()) {
            acc.merge_from(part.as_mut())?;
        }
    }

    let row_count = global.row_count.load(Ordering::Acquire) as i64;
    let mut accum_iter = base.iter_mut();
    for (idx, aggregate) in global.aggregates.iter().enumerate() {
        let value = match aggregate {
            ColumnAggregate::Real { .. } => {
                let (_, accum) = accum_iter.next().vortex_expect("no partial for aggregate");
                let expected = chunk.get_vector_mut(idx).logical_type();
                aggregate_output_value(accum.finish()?, &expected)?
            }
            ColumnAggregate::CountStar => Value::from(row_count),
        };
        chunk.get_vector_mut(idx).reference_value(&value);
    }
    chunk.set_len(1);
    Ok(true)
}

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

pub(crate) fn accepts_parallel(request: &AggRequest) -> bool {
    request.is_floating_sum()
        || request.func().is::<Combined<IntegerMean>>()
        || (request.func().is::<SumV2>() && request.input_dtype().is_boolean())
}

fn bind_aggregates(bind_data: &BindState) -> VortexResult<Emit> {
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
                let func = aggregate.to_vortex_fn(bound.dtype());
                agg_reqs.push(AggRequest::expr(bound, func));
            }
        }
    }
    Ok(Emit::scalar_aggregate(agg_reqs))
}

fn build_unnest_elem_projection_expr(
    unnest: &UnnestPushdown,
    elem_dtype: &DType,
) -> Option<Expression> {
    let projected = unnest.projected_subfields.as_ref()?;
    let struct_fields = elem_dtype.as_struct_fields_opt()?;
    if projected.len() >= struct_fields.nfields()
        && struct_fields.names().iter().all(|fname| {
            projected
                .iter()
                .any(|u| u.eq_ignore_ascii_case(fname.as_ref()))
        })
    {
        return None;
    }
    let list_col_expr = get_item(unnest.list_col.as_str(), root());
    let mut packed_fields = Vec::with_capacity(struct_fields.nfields());
    for (fname, fdtype) in struct_fields.names().iter().zip(struct_fields.fields()) {
        let is_used = projected
            .iter()
            .any(|u| u.eq_ignore_ascii_case(fname.as_ref()));
        let expr = if is_used {
            get_item(fname.clone(), list_col_expr.clone())
        } else {
            lit(Scalar::null(fdtype.as_nullable()))
        };
        packed_fields.push((fname.clone(), expr));
    }
    Some(pack(packed_fields, elem_dtype.nullability()))
}

// DuckDB still extracts by ordinal from a full-width vector. Materialize
// only the requested branches. GetItem propagates nulls down each path.
fn project_children(
    expr: Expression,
    dtype: &DType,
    count: u64,
    tree: &mut &[[u64; 2]],
) -> VortexResult<Expression> {
    if count == 0 {
        return Ok(expr);
    }
    let Some(fields) = dtype.as_struct_fields_opt() else {
        vortex_bail!("expected struct in DuckDB projection")
    };
    let mut children = fields
        .names()
        .iter()
        .cloned()
        .zip(
            fields
                .fields()
                .map(|ty| lit(Scalar::null(ty.as_nullable()))),
        )
        .collect::<Vec<_>>();
    for _ in 0..count {
        let Some((&[index, n], rest)) = tree.split_first() else {
            vortex_bail!("incomplete DuckDB projection")
        };
        *tree = rest;
        let index = usize::try_from(index)?;
        let Some((name, output)) = children.get_mut(index) else {
            vortex_bail!("invalid DuckDB child index")
        };
        let child = fields.field_by_index(index).vortex_expect("checked index");
        *output = project_children(get_item(name.clone(), expr.clone()), &child, n, tree)?;
    }
    Ok(pack(children, dtype.nullability()))
}

/// Bind filters and output slots for ScanDAL or DuckDB’s native Vortex reader.
pub(crate) fn bind_output(
    init_input: &TableInitInput,
    use_scandal: bool,
    output_columns: &[u64],
    projection_ids: &[u64],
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
        field.projection_expr = Some(project_children(
            field.expression(),
            &field.dtype,
            count,
            &mut tree,
        )?);
    }
    let expansion = if let Some(unnest) = &bind_data.unnest {
        let path = FieldPath::from_name(unnest.list_col.as_str());
        let element = UnnestSpec::elem_dtype(&bind_data.dtype, &path)?;
        if let Some(expr) = build_unnest_elem_projection_expr(unnest, &element) {
            let Some(column) = columns.to_mut().get_mut(unnest.storage_idx) else {
                vortex_bail!("missing unnest column")
            };
            column.projection_expr = Some(expr);
        }
        Some((unnest, path, element))
    } else {
        None
    };

    // A terminal DuckDB call consumes its arguments in the exporter so
    // the executor writes directly into the caller's output vector.
    if rows && bind_data.pinned_reader && expansion.is_none() {
        for &slot in output_columns {
            let idx = usize::try_from(slot)?;
            if let Some(field) = columns.get(idx)
                && let Some(expr) = &field.projection_expr
                && expr.is::<crate::convert::opaque::DuckScalar>()
            {
                let args = pack(
                    expr.children()
                        .iter()
                        .enumerate()
                        .map(|(i, arg)| (i.to_string(), arg.clone())),
                    false.into(),
                );
                columns.to_mut()[idx].projection_expr = Some(args);
            }
        }
    }

    // Aggregate GETs already absorbed their filters and reindexed their slots.
    let mut predicates = Cow::Borrowed(&bind_data.filters);
    if use_scandal
        && bind_data.grouped_agg().is_some()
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
        use_scandal,
        &bind_data.dtype,
        expansion.as_ref().map(|(u, _, elem)| (u.storage_idx, elem)),
    )?;
    let Projection {
        projection,
        file_row_number_column_pos,
    } = if rows {
        Projection::new(
            ProjectionInput {
                column_ids: output_columns,
                projection_ids,
                column_fields: &columns,
            },
            bind_data.pinned_reader,
        )
    } else if use_scandal || bind_data.grouped_agg().is_some() {
        Projection {
            projection: root(),
            file_row_number_column_pos: None,
        }
    } else {
        Projection::new_aggregate(bind_data.aggregates(), &bind_data.columns)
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
        let virtual_dtype =
            UnnestSpec::virtual_row_dtype(&bind_data.dtype, &list_path, UnnestNullHandling::Drop)?;
        let projection = optimize_and_bind(projection, &virtual_dtype)?;
        let elements = unnest
            .element_filters
            .iter()
            .cloned()
            .chain(dynamic_elem_filters);
        let elem_filter = and_collect(elements)
            .map(|expr| optimize_and_bind(expr, &elem_dtype))
            .transpose()?;
        let post_filter = and_collect(unnest.post_filters.clone())
            .map(|expr| optimize_and_bind(expr, &virtual_dtype))
            .transpose()?;
        let spec = UnnestSpec::new(list_path, projection)
            .with_element_filter(elem_filter)
            .with_post_filter(post_filter);
        Emit::unnest(spec)
    } else if use_scandal && !rows {
        bind_aggregates(bind_data)?
    } else {
        Emit::Project(optimize_and_bind(projection, &bind_data.dtype)?)
    };
    Ok((filter, advisory, emit, file_row_number_column_pos))
}

#[cfg(feature = "_extension")]
pub fn init_scan(init_input: &TableInitInput) -> VortexResult<GlobalState> {
    let bind_data = init_input.bind_data();
    build_partials(bind_data.aggregates(), &bind_data.columns, &bind_data.dtype)?;
    let has_count_star = bind_data
        .aggregates()
        .iter()
        .any(|a| matches!(a, ColumnAggregate::CountStar));

    let (filter, _, emit, file_row_number_column_pos) = bind_output(
        init_input,
        false,
        init_input.column_ids(),
        init_input.projection_ids(),
    )?;
    let projection = match &emit {
        Emit::Project(expr) => expr.clone(),
        Emit::Unnest(spec) => spec.projection.clone(),
        Emit::Aggregate { .. } => BoundExpression::new_root(bind_data.dtype.clone()),
    };
    let max_threads = init_input.max_threads();
    Ok(GlobalState {
        projection,
        filter,
        aggregates: bind_data.aggregates().to_vec(),
        has_count_star,
        aggregate_schema: (!bind_data.aggregates().is_empty()).then(|| bind_data.dtype.clone()),
        aggregate_state: Mutex::new(AggregateState::default()),
        row_count: AtomicU64::new(0),
        file_row_number_column_pos,
        max_threads,
    })
}

#[cfg(feature = "_extension")]
pub fn build_partials(
    aggregates: &[ColumnAggregate],
    fields: &[DuckdbField],
    scope: &DType,
) -> VortexResult<Vec<(usize, Box<dyn DynAccumulator>)>> {
    let mut seen: HashMap<u64, usize> = HashMap::with_capacity(aggregates.len());
    let mut partials = Vec::with_capacity(aggregates.len());
    for spec in aggregates {
        let ColumnAggregate::Real {
            projection_id,
            aggregate,
        } = spec
        else {
            continue;
        };
        let next = seen.len();
        let field_pos = *seen.entry(*projection_id).or_insert(next);
        let column: usize = projection_id.as_();
        let dtype = aggregate_input_dtype(&fields[column], scope)?;
        let func = aggregate.to_vortex_fn(&dtype);
        partials.push((field_pos, func.accumulator(&dtype)?));
    }
    Ok(partials)
}

#[cfg(feature = "_extension")]
pub fn convert_result(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<StructArray> {
    // By the time we got here, array is fully optimized, don't call
    // optimize_recursive or similar functions here.
    Ok(if let Some(array) = array.as_opt::<Struct>() {
        array.into_owned()
    } else {
        array.execute::<Canonical>(ctx)?.into_struct()
    })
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
