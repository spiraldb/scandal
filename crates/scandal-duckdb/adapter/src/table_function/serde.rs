// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use num_traits::AsPrimitive;
use prost::Message;
use scandal::plan::UnnestSpec;
use vortex::dtype::FieldPath;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure;
use vortex::error::vortex_err;
use vortex::expr::Expression;
use vortex::expr::proto::ExprSerializeProtoExt;
use vortex::proto::dtype as dtype_pb;
use vortex::proto::expr as expr_pb;

use crate::duckdb::LogicalType;
use crate::duckdb::LogicalTypeRef;

use super::BindState;
use super::COUNT_STAR_KIND;
use super::COUNT_STAR_PROJ_IDX;
use super::ColumnAggregate;
use super::UnnestPushdown;
use super::aggregate::can_push_projection_aggregate;
use super::grouped::GroupedAggregatePushdown;
use super::grouped::GroupedMeasure;

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct SerializedBindState {
    // Tag 1 retired. The serialized predicates identify scan-owned filters.
    #[prost(message, repeated, tag = "2")]
    pub(super) filters: Vec<expr_pb::Expr>,
    #[prost(uint64, repeated, tag = "3")]
    pub(super) aggregate_projection_ids: Vec<u64>,
    #[prost(string, repeated, tag = "4")]
    pub(super) aggregate_kinds: Vec<String>,
    #[prost(uint64, repeated, tag = "5")]
    pub(super) projection_columns: Vec<u64>,
    #[prost(message, repeated, tag = "6")]
    pub(super) projection_exprs: Vec<expr_pb::Expr>,
    #[prost(string, optional, tag = "7")]
    pub(super) unnest_list_col: Option<String>,
    #[prost(uint64, tag = "8")]
    pub(super) unnest_storage_idx: u64,
    #[prost(message, repeated, tag = "9")]
    pub(super) unnest_element_filters: Vec<expr_pb::Expr>,
    #[prost(message, repeated, tag = "10")]
    pub(super) unnest_post_filters: Vec<expr_pb::Expr>,
    #[prost(bool, tag = "11")]
    pub(super) has_unnest_projected_subfields: bool,
    #[prost(string, repeated, tag = "12")]
    pub(super) unnest_projected_subfields: Vec<String>,
    #[prost(uint32, optional, tag = "13")]
    pub(super) extension_mode: Option<u32>,
    // Aggregate inputs are physical column ordinals. DuckDB restores the saved
    // result types even when a newly bound file has a different schema.
    #[prost(message, optional, tag = "14")]
    pub(super) aggregate_schema: Option<dtype_pb::DType>,
    #[prost(message, repeated, tag = "15")]
    pub(super) advisory_filters: Vec<expr_pb::Expr>,
    #[prost(message, repeated, tag = "16")]
    pub(super) grouped_keys: Vec<expr_pb::Expr>,
    #[prost(string, repeated, tag = "17")]
    pub(super) grouped_measure_kinds: Vec<String>,
    #[prost(message, repeated, tag = "18")]
    pub(super) grouped_measure_exprs: Vec<expr_pb::Expr>,
    #[prost(uint64, optional, tag = "19")]
    pub(super) aggregate_limit: Option<u64>,
    #[prost(uint64, tag = "20")]
    pub(super) aggregate_offset: u64,
}

pub fn serialize(bind_data: &BindState) -> VortexResult<Vec<u8>> {
    let mut state = SerializedBindState {
        extension_mode: bind_data.extension_mode,
        aggregate_limit: bind_data.aggregate_rows.as_ref().map(|r| r.end),
        aggregate_offset: bind_data.aggregate_rows.as_ref().map_or(0, |r| r.start),
        ..Default::default()
    };
    for expr in &bind_data.filters.advisory {
        state.advisory_filters.push(expr.serialize_proto()?);
    }
    for expr in &bind_data.filters.required {
        state.filters.push(expr.serialize_proto()?);
    }
    if !bind_data.aggregates.is_empty() || bind_data.grouped_agg.is_some() {
        state.aggregate_schema = Some(dtype_pb::DType::try_from(&bind_data.dtype)?);
    }
    for aggregate in &bind_data.aggregates {
        let (projection_id, kind) = match aggregate {
            ColumnAggregate::Real {
                projection_id,
                aggregate,
            } => (*projection_id, aggregate.to_string()),
            ColumnAggregate::CountStar => (COUNT_STAR_PROJ_IDX, COUNT_STAR_KIND.to_string()),
        };
        state.aggregate_projection_ids.push(projection_id);
        state.aggregate_kinds.push(kind);
    }
    for (column, field) in bind_data.columns.iter().enumerate() {
        if let Some(expr) = &field.projection_expr {
            state.projection_columns.push(column.as_());
            state.projection_exprs.push(expr.serialize_proto()?);
        }
    }
    if let Some(unnest) = &bind_data.unnest {
        state.unnest_list_col = Some(unnest.list_col.clone());
        state.unnest_storage_idx = unnest.storage_idx.as_();
        for expr in &unnest.element_filters {
            state.unnest_element_filters.push(expr.serialize_proto()?);
        }
        for expr in &unnest.post_filters {
            state.unnest_post_filters.push(expr.serialize_proto()?);
        }
        if let Some(subfields) = &unnest.projected_subfields {
            state.has_unnest_projected_subfields = true;
            state.unnest_projected_subfields = subfields.clone();
        }
    }
    if let Some(grouped) = &bind_data.grouped_agg {
        for key in &grouped.keys {
            state.grouped_keys.push(key.serialize_proto()?);
        }
        for measure in &grouped.measures {
            state
                .grouped_measure_kinds
                .push(measure.kind_str().to_string());
            if let Some(expr) = measure.expr() {
                state.grouped_measure_exprs.push(expr.serialize_proto()?);
            }
        }
    }
    Ok(state.encode_to_vec())
}

pub fn deserialize(
    bind_data: &mut BindState,
    bytes: &[u8],
    types: &[&LogicalTypeRef],
) -> VortexResult<()> {
    let state = SerializedBindState::decode(bytes)
        .map_err(|e| vortex_err!("failed to decode bind state: {e}"))?;
    vortex_ensure!(
        state.aggregate_projection_ids.len() == state.aggregate_kinds.len()
            && state.projection_columns.len() == state.projection_exprs.len(),
        "bind state length mismatch"
    );
    if !state.aggregate_kinds.is_empty() || !state.grouped_keys.is_empty() {
        // A removed aggregate cannot be rebound to a new overload or column.
        // Reject older aggregate plans without a schema as well.
        vortex_ensure!(
            state.aggregate_schema == Some(dtype_pb::DType::try_from(&bind_data.dtype)?),
            "cannot restore pushed aggregates without a matching physical schema, replan the query"
        );
    }

    bind_data.aggregate_rows = state.aggregate_limit.map(|end| state.aggregate_offset..end);
    bind_data.extension_mode = state.extension_mode.or(bind_data.extension_mode);
    bind_data.filters.advisory = state
        .advisory_filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &bind_data.session))
        .collect::<VortexResult<Vec<_>>>()?;
    bind_data.filters.required = state
        .filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &bind_data.session))
        .collect::<VortexResult<Vec<_>>>()?;
    bind_data.aggregates = state
        .aggregate_projection_ids
        .iter()
        .zip(&state.aggregate_kinds)
        .map(|(projection_id, kind)| {
            Ok(if kind == COUNT_STAR_KIND {
                ColumnAggregate::CountStar
            } else {
                ColumnAggregate::Real {
                    projection_id: *projection_id,
                    aggregate: kind.parse()?,
                }
            })
        })
        .collect::<VortexResult<Vec<_>>>()?;

    for (column, expr) in state.projection_columns.iter().zip(&state.projection_exprs) {
        let column: usize = column.as_();
        let expr = Expression::from_proto(expr, &bind_data.session)?;
        let dtype = expr.return_dtype(&bind_data.dtype)?;
        if column == bind_data.columns.len() && !bind_data.aggregates.is_empty() && types.is_empty() {
            bind_data.columns.push(crate::projection::DuckdbField {
                name: expr.to_string(), logical_type: LogicalType::try_from(&dtype)?,
                dtype, projection_expr: Some(expr),
            });
            continue;
        }
        let Some(field) = bind_data.columns.get_mut(column) else {
            vortex_bail!("pushed projection {column} is out of range");
        };
        field.logical_type = match types.get(column).copied() {
            Some(lt) => lt.to_owned(),
            None if types.is_empty() => LogicalType::try_from(&dtype)?,
            None => vortex_bail!("pushed projection {column} is out of range"),
        };
        field.dtype = dtype;
        field.projection_expr = Some(expr);
    }

    if let Some(list_col) = state.unnest_list_col {
        let storage_idx: usize = state.unnest_storage_idx.as_();
        let list_path = FieldPath::from_name(list_col.as_str());
        let elem_dtype = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path)?;
        let Some(field) = bind_data.columns.get_mut(storage_idx) else {
            vortex_bail!("unnest storage_idx {storage_idx} is out of range");
        };
        field.logical_type = match types.get(storage_idx).copied() {
            Some(lt) => lt.to_owned(),
            None => LogicalType::try_from(&elem_dtype)?,
        };
        field.dtype = elem_dtype;
        let element_filters = state
            .unnest_element_filters
            .iter()
            .map(|expr| Expression::from_proto(expr, &bind_data.session))
            .collect::<VortexResult<Vec<_>>>()?;
        let post_filters = state
            .unnest_post_filters
            .iter()
            .map(|expr| Expression::from_proto(expr, &bind_data.session))
            .collect::<VortexResult<Vec<_>>>()?;
        let projected_subfields = state
            .has_unnest_projected_subfields
            .then_some(state.unnest_projected_subfields);
        bind_data.unnest = Some(UnnestPushdown {
            list_col,
            storage_idx,
            element_filters,
            post_filters,
            projected_subfields,
        });
    }
    if !state.grouped_keys.is_empty() {
        let keys = state
            .grouped_keys
            .iter()
            .map(|expr| {
                let key = Expression::from_proto(expr, &bind_data.session)?;
                let dtype = key.return_dtype(&bind_data.dtype)?;
                vortex_ensure!(
                    crate::convert::supports_scalar_export(&dtype),
                    "grouped key dtype {dtype} is not exportable"
                );
                Ok(key)
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut expr_iter = state.grouped_measure_exprs.iter();
        let mut measures = Vec::with_capacity(state.grouped_measure_kinds.len());
        for kind in &state.grouped_measure_kinds {
            let measure = match kind.as_str() {
                COUNT_STAR_KIND => GroupedMeasure::CountStar,
                other => {
                    let expr_pb = expr_iter
                        .next()
                        .ok_or_else(|| vortex_err!("missing grouped measure expr for {other}"))?;
                    let expr = Expression::from_proto(expr_pb, &bind_data.session)?;
                    drop(expr.return_dtype(&bind_data.dtype)?);
                    match other {
                        "count" => GroupedMeasure::Count(expr),
                        "min" => GroupedMeasure::Min(expr),
                        "max" => GroupedMeasure::Max(expr),
                        "sum" => GroupedMeasure::Sum(expr),
                        "mean" => GroupedMeasure::Mean(expr),
                        "decimal_sum" => GroupedMeasure::DecimalSum(expr),
                        "wide_sum" => GroupedMeasure::WideSum(expr),
                        _ => vortex_bail!("unknown grouped measure kind: {other}"),
                    }
                }
            };
            let req = measure.to_agg_request(&bind_data.dtype)?;
            vortex_ensure!(
                req.partial_dtype().is_some(),
                "cannot restore grouped measure {kind} for the rebound scan"
            );
            measures.push(measure);
        }
        vortex_ensure!(
            expr_iter.next().is_none(),
            "extra grouped measure expressions in bind state"
        );
        bind_data.grouped_agg = Some(GroupedAggregatePushdown { keys, measures });
    }
    // A serialized rewrite has already removed DuckDB's aggregate. Recheck
    // against the freshly bound files and restored input expressions.
    for spec in &bind_data.aggregates {
        if let ColumnAggregate::Real {
            projection_id,
            aggregate:
                aggregate @ (crate::convert::PushedAggregate::Sum
                | crate::convert::PushedAggregate::Mean),
        } = spec
        {
            vortex_ensure!(
                bind_data.unnest.is_none()
                    && can_push_projection_aggregate(aggregate, bind_data, *projection_id, None),
                "cannot restore {aggregate} pushdown for the rebound scan"
            );
        }
    }
    Ok(())
}
