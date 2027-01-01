// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use num_traits::AsPrimitive;
use prost::Message;
use scandal::plan::{FloatOrder, UnnestSpec};
use scandal::scan::{OrderKey, TopN};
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
use super::UnnestPushdown;
use super::reduction::Reduction;

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Ranking {
    #[prost(message, repeated, tag = "1")]
    pub keys: Vec<SortKey>,
    #[prost(uint64, tag = "2")]
    pub limit: u64,
    #[prost(uint64, tag = "3")]
    pub offset: u64,
    #[prost(bool, tag = "4")]
    pub complete: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SortKey {
    #[prost(message, required, tag = "1")]
    pub expr: expr_pb::Expr,
    #[prost(bool, tag = "2")]
    pub descending: bool,
    #[prost(bool, tag = "3")]
    pub nulls_first: bool,
}

impl Ranking {
    pub(crate) fn bind(&self, bind: &BindState) -> VortexResult<TopN> {
        let keys = self
            .keys
            .iter()
            .map(|key| {
                let expr = Expression::from_proto(&key.expr, &bind.session)?.bind(&bind.dtype)?;
                let key = OrderKey {
                    expr,
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                };
                vortex_ensure!(key.supported(), "unsupported saved order key");
                Ok(key)
            })
            .collect::<VortexResult<Vec<_>>>()?;
        vortex_ensure!(!keys.is_empty(), "missing saved order keys");
        Ok(TopN {
            keys,
            limit: self.limit,
            offset: self.offset,
            complete: self.complete,
            float_order: FloatOrder::Canonical,
        })
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct SerializedBindState {
    // Part of DuckDB's common-subplan key only. Replay binds fresh files.
    #[prost(bytes, tag = "22")]
    revision: Vec<u8>,
    #[prost(message, optional, tag = "23")]
    top_n: Option<Ranking>,
    // Tag 1 retired. The serialized predicates identify scan-owned filters.
    #[prost(message, repeated, tag = "2")]
    pub(super) filters: Vec<expr_pb::Expr>,
    #[prost(uint64, repeated, tag = "5")]
    pub(super) projection_columns: Vec<u64>,
    #[prost(message, repeated, tag = "6")]
    pub(super) projection_exprs: Vec<expr_pb::Expr>,
    #[prost(string, optional, tag = "7")]
    pub(super) unnest_list_col: Option<String>,
    #[prost(uint64, tag = "8")]
    pub(super) unnest_storage_idx: u64,
    #[prost(uint64, repeated, tag = "25")]
    pub(super) zip_columns: Vec<u64>,
    #[prost(message, repeated, tag = "9")]
    pub(super) unnest_element_filters: Vec<expr_pb::Expr>,
    #[prost(message, repeated, tag = "10")]
    pub(super) unnest_post_filters: Vec<expr_pb::Expr>,
    #[prost(uint64, repeated, tag = "24")]
    pub(super) nested_subfields: Vec<u64>,
    #[prost(bool, tag = "11")]
    pub(super) has_unnest_projected_subfields: bool,
    #[prost(string, repeated, tag = "12")]
    pub(super) unnest_projected_subfields: Vec<String>,
    #[prost(uint32, optional, tag = "13")]
    pub(super) extension_mode: Option<u32>,
    // A reduction must carry its own schema. Reject a separate schema at tag 14.
    #[prost(message, optional, tag = "14")]
    legacy_schema: Option<dtype_pb::DType>,
    #[prost(message, repeated, tag = "15")]
    pub(super) advisory_filters: Vec<expr_pb::Expr>,
    #[prost(message, optional, tag = "21")]
    pub(super) reduction: Option<Reduction>,
}

pub fn serialize(bind_data: &BindState) -> VortexResult<Vec<u8>> {
    let mut state = SerializedBindState {
        revision: bind_data.revision.clone(),
        top_n: bind_data.top_n.clone(),
        extension_mode: bind_data.extension_mode,
        reduction: bind_data.reduction.as_ref().map(|r| r.description.clone()),
        ..Default::default()
    };
    for expr in &bind_data.filters.advisory {
        state.advisory_filters.push(expr.serialize_proto()?);
    }
    for expr in &bind_data.filters.required {
        state.filters.push(expr.serialize_proto()?);
    }
    // Synthetic scalar inputs are rebuilt from their measures.
    let physical = if bind_data.has_reduction() {
        bind_data.dtype.as_struct_fields().nfields()
    } else {
        bind_data.columns.len()
    };
    for (column, field) in bind_data.columns.iter().take(physical).enumerate() {
        if let Some(expr) = &field.projection_expr {
            state.projection_columns.push(column.as_());
            state.projection_exprs.push(expr.serialize_proto()?);
        }
    }
    if let Some(unnest) = &bind_data.unnest {
        state.unnest_list_col = Some(unnest.list_col.clone());
        state.unnest_storage_idx = unnest.storage_idx.as_();
        state.zip_columns = unnest.zip_columns.iter().map(|&idx| idx.as_()).collect();
        for expr in &unnest.element_filters {
            state.unnest_element_filters.push(expr.serialize_proto()?);
        }
        for expr in &unnest.post_filters {
            state.unnest_post_filters.push(expr.serialize_proto()?);
        }
        state.nested_subfields.clone_from(&unnest.nested_subfields);
        if let Some(subfields) = &unnest.projected_subfields {
            state.has_unnest_projected_subfields = true;
            state.unnest_projected_subfields = subfields.clone();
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
        state.legacy_schema.is_none()
            && state.projection_columns.len() == state.projection_exprs.len(),
        "incompatible scan binding, replan the query"
    );
    bind_data.top_n = state.top_n;
    bind_data.extension_mode = state.extension_mode.or(bind_data.extension_mode);
    bind_data.filters.advisory = state
        .advisory_filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &bind_data.session))
        .collect::<VortexResult<Vec<_>>>()?;
    *bind_data.required_mut() = state
        .filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &bind_data.session))
        .collect::<VortexResult<Vec<_>>>()?;
    for (column, expr) in state.projection_columns.iter().zip(&state.projection_exprs) {
        let column: usize = column.as_();
        let expr = Expression::from_proto(expr, &bind_data.session)?;
        let dtype = expr.return_dtype(&bind_data.dtype)?;
        if column == bind_data.columns.len() && state.reduction.is_none() {
            bind_data.columns.push(crate::projection::DuckdbField {
                name: format!("expr_{column}"),
                logical_type: if crate::convert::wide_list_sum(&expr) {
                    LogicalType::int128()
                } else {
                    LogicalType::try_from(&dtype)?
                },
                dtype,
                projection_expr: Some(expr),
            });
            continue;
        }
        let Some(field) = bind_data.columns.get_mut(column) else {
            vortex_bail!("pushed projection {column} is out of range");
        };
        // After reduction DuckDB's saved types describe results, not inputs.
        field.logical_type = if state.reduction.is_some() || types.is_empty() {
            LogicalType::try_from(&dtype)?
        } else {
            types
                .get(column)
                .copied()
                .ok_or_else(|| vortex_err!("pushed projection {column} is out of range"))?
                .to_owned()
        };
        field.dtype = dtype;
        field.projection_expr = Some(expr);
    }

    if let Some(list_col) = state.unnest_list_col {
        let storage_idx: usize = state.unnest_storage_idx.as_();
        let zip_columns = state
            .zip_columns
            .iter()
            .map(|&idx| idx.as_())
            .collect::<Vec<usize>>();
        for idx in std::iter::once(storage_idx).chain(zip_columns.iter().copied()) {
            let Some(field) = bind_data.columns.get_mut(idx) else {
                vortex_bail!("unnest index {idx} is out of range");
            };
            let path = FieldPath::from_name(field.name.as_str());
            let dtype = UnnestSpec::elem_dtype(&bind_data.dtype, &path)?;
            field.logical_type = match types.get(idx).copied() {
                Some(lt) => lt.to_owned(),
                None => LogicalType::try_from(&dtype)?,
            };
            field.dtype = if zip_columns.is_empty() {
                dtype
            } else {
                dtype.as_nullable()
            };
        }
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
            zip_columns,
            element_filters,
            post_filters,
            projected_subfields,
            nested_subfields: state.nested_subfields,
        });
    }
    if let Some(reduction) = state.reduction {
        vortex_ensure!(
            reduction.bind(bind_data)?,
            "cannot restore pushed reduction, replan the query"
        );
    }
    Ok(())
}
