// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use num_traits::AsPrimitive;
use parking_lot::Mutex;
use scandal::ScanSessionExt;
use scandal::format::ZoneRankingHint;
use scandal::io::IoScheduler;
use scandal::operator::scan::AccumulatorSet;
use scandal::operator::scan::ScanRequest;
use scandal::plan::AggRequest;
use scandal::plan::BoundFieldExt;
use scandal::plan::Emit;
use scandal::plan::IntegerSum;
use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use tracing::debug;
use vortex::aggregate_fn::DynAccumulator;
use vortex::aggregate_fn::combined::Combined;
use vortex::aggregate_fn::fns::sum_v2::SumV2;
use vortex::array::ArrayRef;
use vortex::array::Canonical;
use vortex::array::ExecutionCtx;
use vortex::array::arrays::Struct;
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
use vortex::functions::dynamic::DynamicComparison;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::operators::CompareOperator;
use vortex_utils::aliases::hash_map::HashMap;

use crate::convert::integer_mean::IntegerMean;
use crate::cpp::DUCKDB_TYPE;
use crate::duckdb::DataChunkRef;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableInitInput;
use crate::duckdb::Value;
use crate::native_io::DuckDbFileSystem;
use crate::native_io::DuckDbIo;
use crate::projection::DuckdbField;
use crate::projection::Filter;
use crate::projection::Projection;
use crate::projection::ProjectionInput;
use crate::scan_v3::default_io_limits;
use crate::scan_v3::default_segment_budget;

use super::AggregateState;
use super::BindState;
use super::ColumnAggregate;
use super::GlobalState;
use super::UnnestPushdown;
use super::aggregate::aggregate_input_dtype;
use super::optimize_and_bind;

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

    if let Some(mut v3_agg) = state.v3_accumulators.take() {
        return write_aggregates(&global.aggregates, v3_agg.finish()?, chunk);
    }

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
        || ((request.func().is::<SumV2>() || request.func().is::<scandal::plan::NullableSum>())
            && (request.input_dtype().is_boolean() || request.input_dtype().is_decimal()))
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
        let child = fields
            .field_by_index(index)
            .vortex_expect("checked index");
        *output = project_children(get_item(name.clone(), expr.clone()), &child, n, tree)?;
    }
    Ok(pack(children, dtype.nullability()))
}

/// DuckDB's output slots and filters bind before the choice of scan engine.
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
        let field = columns.to_mut().get_mut(usize::try_from(index)?)
            .ok_or_else(|| vortex_error::vortex_err!("invalid DuckDB projection column"))?;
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

    // Aggregate GETs already absorbed their filters and reindexed their slots.
    let (filter, dynamic_elem_filters, advisory) = Filter::new_with_unnest(
        rows.then(|| init_input.table_filter_set()).flatten(),
        init_input.column_ids(),
        &bind_data.columns,
        &bind_data.filters,
        use_scandal && expansion.is_none(),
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
    Ok((
        filter,
        if rows { advisory } else { None },
        emit,
        file_row_number_column_pos,
    ))
}

pub fn init_scan(
    init_input: &TableInitInput,
    use_scandal: bool,
    reader: Option<Arc<dyn crate::ObjectReader>>,
) -> VortexResult<GlobalState> {
    // DuckDB's MultiFileReader expects a slot for each filter-only column.
    init_scan_with_projection(
        init_input,
        use_scandal,
        reader,
        init_input.column_ids(),
        init_input.projection_ids(),
    )
}

pub(crate) fn init_scan_with_projection(
    init_input: &TableInitInput,
    use_scandal: bool,
    reader: Option<Arc<dyn crate::ObjectReader>>,
    output_columns: &[u64],
    projection_ids: &[u64],
) -> VortexResult<GlobalState> {
    let bind_data = init_input.bind_data();

    if !use_scandal {
        build_partials(bind_data.aggregates(), &bind_data.columns, &bind_data.dtype)?;
    }
    #[cfg(feature = "_extension")]
    let has_count_star = bind_data
        .aggregates()
        .iter()
        .any(|a| matches!(a, ColumnAggregate::CountStar));

    let (filter, advisory, emit, file_row_number_column_pos) =
        bind_output(init_input, use_scandal, output_columns, projection_ids)?;
    #[cfg(feature = "_extension")]
    let projection = match &emit {
        Emit::Project(expr) => expr.clone(),
        Emit::Unnest(spec) => spec.projection.clone(),
        Emit::Aggregate { .. } => BoundExpression::new_root(bind_data.dtype.clone()),
    };
    let max_threads = init_input.max_threads();
    let native_io = use_scandal.then(|| {
        // SAFETY: the client context outlives the query's global state, and DuckDB runs or
        // destroys every async task of the query before it ends.
        let reader = reader.unwrap_or_else(|| {
            Arc::new(unsafe {
                DuckDbFileSystem::new(init_input.client_context(), bind_data.session.clone())
            })
        });
        let budget = bind_data
            .session
            .scan_budget()
            .unwrap_or_else(|| default_segment_budget(max_threads));
        let limits = bind_data
            .session
            .scan_io_limits()
            .unwrap_or_else(|| default_io_limits(bind_data.is_remote));
        DuckDbIo::new(Arc::new(IoScheduler::new(limits, Some(budget))), reader)
    });
    let base_request = if use_scandal {
        if matches!(emit, Emit::Unnest(_)) {
            Some(ScanRequest::new_with_session(
                filter.filter.clone(),
                emit,
                &bind_data.session,
            ))
        } else if emit.is_grouped_aggregate() {
            Some(
                ScanRequest::new_with_session(filter.filter.clone(), emit, &bind_data.session)
                    .with_reorderable_aggregates(|request| {
                        request.is_floating_sum() || request.input_dtype().is_signed_int()
                    }),
            )
        } else if bind_data.aggregates().is_empty() {
            // Prefer an explicit Top-N order hint (which carries exact NULLS FIRST/LAST);
            // otherwise infer direction from a tightening dynamic bound comparison.
            // Strictly advisory: DuckDB owns the comparison (including ties/NaNs) and final order.
            let topk_hint = bind_data.topk_zone_order.as_ref().and_then(
                |(name, descending, nulls_first, _)| {
                    let bound = vortex::expr::col(name.as_str())
                        .bind(&bind_data.dtype)
                        .ok()?;
                    Some(ZoneRankingHint {
                        column: bound.physical_field(&bind_data.dtype)?,
                        descending: *descending,
                        nulls_first: *nulls_first,
                    })
                },
            );
            let zone_order = topk_hint.or_else(|| {
                advisory.as_ref().and_then(|expr| {
                    let descending = match expr.as_opt::<DynamicComparison>()?.operator() {
                        CompareOperator::Lt | CompareOperator::Lte => false,
                        CompareOperator::Gt | CompareOperator::Gte => true,
                        _ => return None,
                    };
                    Some(ZoneRankingHint {
                        column: expr.child(0).physical_field(&bind_data.dtype)?,
                        descending,
                        nulls_first: false,
                    })
                })
            });
            let mut request = ScanRequest::new_with_advisory_filter(
                filter.filter.clone(),
                advisory,
                emit,
                &bind_data.session,
            );
            request.hints.zone_order = zone_order;
            Some(request)
        } else {
            let request =
                ScanRequest::new_with_session(filter.filter.clone(), emit, &bind_data.session)
                    .with_reorderable_aggregates(accepts_parallel);
            Some(request)
        }
    } else {
        None
    };
    let mut aggregate_state = AggregateState::default();
    if let Some(request) = &base_request
        && request.emit().is_scalar_aggregate()
    {
        aggregate_state.v3_accumulators = Some(AccumulatorSet::new(request.emit().aggregates()));
    }
    Ok(GlobalState {
        #[cfg(feature = "_extension")]
        projection,
        filter,
        aggregates: bind_data.aggregates().to_vec(),
        #[cfg(feature = "_extension")]
        has_count_star,
        #[cfg(feature = "_extension")]
        aggregate_schema: (!bind_data.aggregates().is_empty()).then(|| bind_data.dtype.clone()),
        aggregate_state: Mutex::new(aggregate_state),
        row_count: AtomicU64::new(0),
        file_row_number_column_pos,
        native_io,
        base_request,
        max_threads,
    })
}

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
