//! The wire description is the input to binding, including on the first bind.
//! DuckDB may clone or serialize it after removing the original operators.

use std::ops::Range;

use scandal::plan::BoundFieldExt;

use vortex::error::VortexResult;
use vortex::expr::Expression;
use vortex::proto::{dtype as dtype_pb, expr as expr_pb};

use super::aggregate::can_push_projection_aggregate;
use super::{
    BindState, COUNT_STAR_KIND, ColumnAggregate, GroupedAggregatePushdown, GroupedMeasure,
};
use crate::convert::PushedAggregate;
use crate::duckdb::LogicalType;
use crate::projection::DuckdbField;

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Reduction {
    #[prost(message, optional, tag = "1")]
    pub(super) schema: Option<dtype_pb::DType>,
    #[prost(message, repeated, tag = "2")]
    keys: Vec<expr_pb::Expr>,
    #[prost(message, repeated, tag = "3")]
    measures: Vec<Measure>,
    #[prost(uint64, optional, tag = "4")]
    end: Option<u64>,
    #[prost(uint64, tag = "5")]
    start: u64,
    #[prost(message, optional, tag = "6")]
    pub(super) having: Option<expr_pb::Expr>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Measure {
    #[prost(string, tag = "1")]
    pub kind: String,
    #[prost(message, optional, tag = "2")]
    pub expr: Option<expr_pb::Expr>,
    #[prost(uint64, optional, tag = "3")]
    pub column: Option<u64>,
}

impl Measure {
    pub(super) fn star() -> Self {
        Self {
            kind: COUNT_STAR_KIND.into(),
            expr: None,
            column: None,
        }
    }
}

#[derive(Clone)]
pub(super) struct BoundReduction {
    pub(super) description: Reduction,
    scalar: Vec<ColumnAggregate>,
    grouped: Option<GroupedAggregatePushdown>,
    // A live join targets the input GET's projection slots. Its handles and
    // slot mapping belong to this optimizer invocation only.
    pub(super) input_slots: Vec<u64>,
}

impl BindState {
    pub(crate) fn has_reduction(&self) -> bool {
        self.reduction.is_some()
    }

    pub fn aggregates(&self) -> &[ColumnAggregate] {
        self.reduction.as_ref().map_or(&[], |r| &r.scalar)
    }

    pub(crate) fn grouped_agg(&self) -> Option<&GroupedAggregatePushdown> {
        self.reduction.as_ref()?.grouped.as_ref()
    }

    pub(crate) fn aggregate_rows(&self) -> Option<Range<u64>> {
        let desc = &self.reduction.as_ref()?.description;
        Some(desc.start..desc.end?)
    }
}

impl Reduction {
    pub(super) fn new(
        bind: &BindState,
        keys: Vec<expr_pb::Expr>,
        measures: Vec<Measure>,
        rows: Option<Range<u64>>,
    ) -> VortexResult<Self> {
        Ok(Self {
            schema: Some(dtype_pb::DType::try_from(&bind.dtype)?),
            having: None,
            keys,
            measures,
            start: rows.as_ref().map_or(0, |r| r.start),
            end: rows.map(|r| r.end),
        })
    }

    pub(super) fn bind(self, bind: &mut BindState) -> VortexResult<bool> {
        if bind.reduction.is_some()
            || bind.unnest.is_some()
            || self.schema != Some(dtype_pb::DType::try_from(&bind.dtype)?)
            || (self.end.is_some() && bind.needs_survivor_limit())
            || (self.keys.is_empty() && self.measures.is_empty())
        {
            return Ok(false);
        }
        let decode = |expr| Expression::from_proto(expr, &bind.session);
        let keys = self
            .keys
            .iter()
            .map(decode)
            .collect::<VortexResult<Vec<_>>>()?;
        for key in &keys {
            if !crate::convert::supports_scalar_export(&key.return_dtype(&bind.dtype)?) {
                return Ok(false);
            }
        }
        let mut scalar = Vec::new();
        let mut fields = Vec::new();
        let mut measures = Vec::new();
        for spec in &self.measures {
            let measure = match (&spec.expr, spec.column) {
                (None, None) if spec.kind == COUNT_STAR_KIND => GroupedMeasure::CountStar,
                (None, Some(projection_id)) if keys.is_empty() => {
                    let aggregate = spec.kind.parse()?;
                    if !can_push_projection_aggregate(&aggregate, bind, projection_id, None) {
                        return Ok(false);
                    }
                    scalar.push(ColumnAggregate::Real {
                        projection_id,
                        aggregate,
                    });
                    continue;
                }
                (Some(expr), None) => {
                    let Some(measure) = GroupedMeasure::bind(
                        &spec.kind,
                        decode(expr)?,
                        &bind.dtype,
                        keys.is_empty(),
                    )?
                    else {
                        return Ok(false);
                    };
                    measure
                }
                _ => return Ok(false),
            };
            if !keys.is_empty() {
                measures.push(measure);
                continue;
            }
            let (expr, aggregate) = match measure {
                GroupedMeasure::CountStar => {
                    scalar.push(ColumnAggregate::CountStar);
                    continue;
                }
                GroupedMeasure::Count(e) => (e, PushedAggregate::Count),
                GroupedMeasure::Min(e) => (e, PushedAggregate::Min),
                GroupedMeasure::Max(e) => (e, PushedAggregate::Max),
                GroupedMeasure::Sum(e)
                | GroupedMeasure::DecimalSum(e)
                | GroupedMeasure::WideSum(e) => (e, PushedAggregate::Sum),
                GroupedMeasure::Mean(e) => (e, PushedAggregate::Mean),
            };
            let dtype = expr.return_dtype(&bind.dtype)?;
            let projection_id = (bind.columns.len() + fields.len()) as u64;
            fields.push(DuckdbField {
                name: expr.to_string(),
                logical_type: LogicalType::try_from(&dtype)?,
                dtype,
                projection_expr: Some(expr),
            });
            scalar.push(ColumnAggregate::Real {
                projection_id,
                aggregate,
            });
        }
        bind.columns.extend(fields);
        let having = if let ([key], [GroupedMeasure::CountStar], Some(test)) =
            (keys.as_slice(), measures.as_slice(), self.having.as_ref())
            && key.return_dtype(&bind.dtype)?.is_int()
            && key.bind(&bind.dtype)?.physical_field(&bind.dtype).is_some()
        {
            Some(decode(test)?)
        } else {
            None
        };
        let grouped = (!keys.is_empty()).then_some(GroupedAggregatePushdown {
            keys,
            measures,
            having,
        });
        bind.reduction = Some(BoundReduction {
            description: self,
            input_slots: Vec::new(),
            scalar,
            grouped,
        });
        Ok(true)
    }
}
