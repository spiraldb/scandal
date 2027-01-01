//! Bind scalar and grouped measures and convert scalar states for DataFusion.
mod distinct;
#[cfg(test)]
mod tests;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type};
use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use scandal::plan::{
    AggRequest, Emit, FieldOrdinal, IntegerSum, SumWidth, TotalOrderFloatExtremum,
    TotalOrderFloatOpts,
};
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::fns::{count::Count as VxCount, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::aggregate_fn::{
    AggregateFnRef, AggregateFnVTableExt, EmptyOptions as AggregateEmptyOptions,
    NumericalAggregateOpts,
};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_arrow::ExecuteArrowExt;
use vortex_expr::Expression;

use self::distinct::DistinctCount;
use crate::to_df;

/// Supported pushdown aggregate descriptor lowered onto `ScanEmit::Aggregate` and `ScanEmit::GroupBy`.
#[derive(Clone, Debug)]
pub enum ScandalAggExpr {
    /// `COUNT(*)` / `COUNT(1)`.
    CountStar,
    /// `COUNT(col)` (non-distinct).
    CountCol {
        /// Unprojected table column index.
        col: FieldOrdinal,
    },
    /// Distinct Int64 values for a list-state accumulator in partial mode.
    DistinctInt64 {
        /// Unprojected table column index.
        col: FieldOrdinal,
    },
    /// Local key whose values feed the host's final DISTINCT union.
    DistinctKey { expr: Expression },
    /// `COUNT(expr)` over an arbitrary non-distinct scalar expression.
    CountExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
    },
    /// `MIN(col)` with target Arrow output type.
    Min {
        /// Unprojected table column index.
        col: FieldOrdinal,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MIN(expr)` over an arbitrary scalar expression.
    MinExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MAX(col)` with target Arrow output type.
    Max {
        /// Unprojected table column index.
        col: FieldOrdinal,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MAX(expr)` over an arbitrary scalar expression.
    MaxExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `SUM(col)` with target Arrow output type (`Int64`, `UInt64`, `Float64`, or `Decimal`).
    Sum {
        /// Unprojected table column index.
        col: FieldOrdinal,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `SUM(expr)` over an arbitrary scalar expression.
    SumExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `AVG(expr)` in `AggregateMode::Partial` (`[count: UInt64, sum: Float64 | Decimal64 | Decimal128 | Decimal256]`).
    AvgPartial {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
        /// Target Arrow sum state type (`Float64` or the host decimal accumulator type).
        sum_data_type: DataType,
    },
    /// `AVG(expr)` in `AggregateMode::Single` (`Float64`).
    AvgSingle {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
    },
}

impl ScandalAggExpr {
    /// Converts an `AvgPartial` descriptor into `AvgSingle` when collapsing `Final -> Partial`.
    #[must_use]
    pub fn into_single_mode(self) -> Self {
        match self {
            Self::AvgPartial {
                expr,
                non_null,
                sum_data_type: DataType::Float64,
            } => Self::AvgSingle { expr, non_null },
            other => other,
        }
    }

    /// Appends one or two [`AggRequest`]s (`AVG` expands to `[COUNT, SUM]`) onto `out`.
    pub fn push_agg_requests(&self, root_dtype: &DType, out: &mut Vec<AggRequest>) -> DFResult<()> {
        let opts = NumericalAggregateOpts { skip_nans: false };
        let bind = |expr: &Expression| {
            expr.bind(root_dtype)
                .and_then(|b| b.optimize_recursive())
                .map_err(to_df)
        };
        let field =
            |col: &FieldOrdinal, func| AggRequest::top_field(root_dtype, *col, func).map_err(to_df);
        let request = match self {
            Self::CountStar => AggRequest::row_count(),
            Self::DistinctKey { .. } => {
                return Err(DataFusionError::Internal(
                    "a DISTINCT key must be bound with the grouping keys".into(),
                ));
            }
            Self::DistinctInt64 { col } => field(col, DistinctCount.bind(AggregateEmptyOptions))?,
            Self::CountCol { col } => field(col, VxCount.bind(opts))?,
            Self::CountExpr { expr } => AggRequest::expr(bind(expr)?, VxCount.bind(opts)),
            Self::Min { col, data_type } | Self::Max { col, data_type } => field(
                col,
                bind_extremum_fn(data_type, matches!(self, Self::Max { .. })),
            )?,
            Self::MinExpr { expr, data_type } | Self::MaxExpr { expr, data_type } => {
                AggRequest::expr(
                    bind(expr)?,
                    bind_extremum_fn(data_type, matches!(self, Self::MaxExpr { .. })),
                )
            }
            Self::Sum { col, data_type } => field(col, bind_sum_fn(data_type)?)?,
            Self::SumExpr { expr, data_type } => {
                AggRequest::expr(bind(expr)?, bind_sum_fn(data_type)?)
            }
            Self::AvgPartial { expr, non_null, .. } | Self::AvgSingle { expr, non_null } => {
                let input = bind(expr)?;
                let sum_dtype = match self {
                    Self::AvgPartial { sum_data_type, .. } if sum_data_type.is_decimal() => {
                        input.dtype().clone()
                    }
                    _ => DType::Primitive(PType::F64, input.dtype().nullability()),
                };
                out.extend(AggRequest::average(input, *non_null, sum_dtype, opts).map_err(to_df)?);
                return Ok(());
            }
        };
        out.push(request);
        Ok(())
    }

    pub(crate) const fn output_width(&self) -> usize {
        self.outputs().len()
    }

    pub(super) const fn outputs(&self) -> &'static [Output] {
        match self {
            Self::CountStar | Self::CountCol { .. } | Self::CountExpr { .. } => &[Output::Count],
            Self::DistinctInt64 { .. } => &[Output::DistinctInt64],
            Self::DistinctKey { .. } => &[Output::DistinctKey],
            Self::AvgPartial { .. } => &[Output::AvgCount, Output::Value],
            Self::AvgSingle { .. } => &[Output::AvgSingle],
            Self::Min { .. }
            | Self::MinExpr { .. }
            | Self::Max { .. }
            | Self::MaxExpr { .. }
            | Self::Sum { .. }
            | Self::SumExpr { .. } => &[Output::Value],
        }
    }
}

/// DataFusion fields in schema order. AVG uses a nullable count in partial mode.
pub(super) enum Output {
    Count,
    Value,
    AvgCount,
    AvgSingle,
    DistinctInt64,
    DistinctKey,
}

pub(super) fn top_field_ordinal(
    expr: &BoundExpression,
    root_dtype: &DType,
) -> Option<FieldOrdinal> {
    let name = expr.as_opt::<GetItem>()?;
    expr.child(0).is_root().then_some(())?;
    root_dtype
        .as_struct_fields_opt()?
        .find(name.as_ref())
        .map(FieldOrdinal)
}

fn bind_sum_fn(data_type: &DataType) -> DFResult<AggregateFnRef> {
    match data_type {
        DataType::Int64 | DataType::UInt64 => Ok(IntegerSum.bind(SumWidth::Wrapping)),
        DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _) => Ok(SumV2.bind(NumericalAggregateOpts { skip_nans: false })),
        _ => Err(DataFusionError::Plan(format!(
            "Unsupported SUM output type {data_type}"
        ))),
    }
}

fn bind_extremum_fn(data_type: &DataType, is_max: bool) -> AggregateFnRef {
    match data_type {
        DataType::Float32 => TotalOrderFloatExtremum.bind(TotalOrderFloatOpts {
            is_max,
            is_f32: true,
        }),
        DataType::Float64 => TotalOrderFloatExtremum.bind(TotalOrderFloatOpts {
            is_max,
            is_f32: false,
        }),
        _ if is_max => Max.bind(NumericalAggregateOpts { skip_nans: false }),
        _ => Min.bind(NumericalAggregateOpts { skip_nans: false }),
    }
}

/// State carried by [`super::ScanEmit::Aggregate`] inside [`super::ScandalExec`].
#[derive(Clone, Debug)]
pub struct AggregateEmit {
    pub(crate) aggs: Arc<[ScandalAggExpr]>,
}

impl AggregateEmit {
    pub(crate) fn properties(&self, output_schema: SchemaRef, partitions: usize) -> PlanProperties {
        let emission = if self.streams_partials() {
            EmissionType::Incremental
        } else {
            EmissionType::Final
        };
        PlanProperties::new(
            EquivalenceProperties::new(output_schema),
            Partitioning::UnknownPartitioning(partitions.max(1)),
            emission,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative)
    }

    pub fn accepts_parallel(req: &AggRequest) -> bool {
        req.func().is::<DistinctCount>()
    }

    pub fn bind(dtype: &DType, aggs: &[ScandalAggExpr], keys: &[Expression]) -> DFResult<Emit> {
        let mut requests = Vec::with_capacity(aggs.len() * 2);
        for agg in aggs {
            agg.push_agg_requests(dtype, &mut requests)?;
        }
        let requests = requests
            .into_iter()
            .map(|req| {
                if let Some(opts) = req.func().as_opt::<SumV2>()
                    && let Some(input) = req.input()
                    && (!keys.is_empty() || input.dtype().is_decimal())
                {
                    AggRequest::expr(input.clone(), scandal::plan::NullableSum.bind(*opts))
                } else {
                    req
                }
            })
            .map(AggRequest::with_float_reassociation)
            .collect();
        if keys.is_empty() {
            Ok(Emit::scalar_aggregate(requests))
        } else {
            let bound_keys = keys
                .iter()
                .map(|key| {
                    key.bind(dtype)
                        .and_then(|b| b.optimize_recursive())
                        .map_err(to_df)
                })
                .collect::<DFResult<Vec<_>>>()?;
            Emit::grouped_aggregate(bound_keys, requests).map_err(to_df)
        }
    }

    /// Lowered aggregate expressions.
    #[must_use]
    pub fn aggs(&self) -> &[ScandalAggExpr] {
        &self.aggs
    }

    /// Whether this aggregate produces an incremental stream of native partial states.
    #[must_use]
    pub fn streams_partials(&self) -> bool {
        self.aggs
            .iter()
            .any(ScandalAggExpr::requires_streaming_partial)
    }
}
impl ScandalAggExpr {
    pub(crate) const fn requires_streaming_partial(&self) -> bool {
        matches!(self, Self::DistinctInt64 { .. })
    }

    /// Each companion must have a stable input and a single, order-independent
    /// state. Wrapping SUM already emits DataFusion's nullable integer state.
    pub(crate) fn supports_streaming_partial(&self) -> bool {
        match self {
            Self::DistinctInt64 { .. } | Self::CountStar | Self::CountCol { .. } => true,
            Self::Min { data_type, .. } | Self::Max { data_type, .. } => data_type.is_integer(),
            Self::Sum { data_type, .. } => matches!(data_type, DataType::Int64 | DataType::UInt64),
            _ => false,
        }
    }
}
pub fn extract_row_scalars(
    array: ArrayRef,
    ctx: &mut ExecutionCtx,
    expected_len: usize,
) -> DFResult<Vec<Scalar>> {
    if array.len() != 1 {
        return Err(DataFusionError::Internal(format!(
            "Expected one aggregate partial row, got {}",
            array.len()
        )));
    }
    let row = array.execute_scalar(0, ctx).map_err(to_df)?;
    let states = row.as_struct_opt().ok_or_else(|| {
        DataFusionError::Internal("Expected a struct of aggregate partials".into())
    })?;
    let values = states
        .fields_iter()
        .filter(|fields| fields.len() == expected_len)
        .ok_or_else(|| DataFusionError::Internal("Invalid aggregate partial slots".into()))?;
    Ok(values.collect())
}
/// Translate one worker's slots into DataFusion's output schema. A late
/// partition supplies absent slots, distinct from a real, possibly null scalar.
pub fn output_agg_batch(
    ctx: &mut ExecutionCtx,
    aggs: &[ScandalAggExpr],
    mut slots: impl Iterator<Item = Option<Scalar>>,
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(output_schema.fields().len());
    let mut next = || {
        slots
            .next()
            .ok_or_else(|| DataFusionError::Internal("Missing aggregate slot".into()))
    };
    for output in aggs.iter().flat_map(ScandalAggExpr::outputs) {
        let value = next()?;
        let target = output_schema
            .fields()
            .get(columns.len())
            .ok_or_else(|| DataFusionError::Internal("Missing aggregate output field".into()))?
            .data_type();
        match output {
            Output::DistinctKey => {
                return Err(DataFusionError::Internal(
                    "a DISTINCT key requires a grouped partial".into(),
                ));
            }
            Output::DistinctInt64 => {
                let state = value
                    .ok_or_else(|| DataFusionError::Internal("Missing DISTINCT state".into()))?;
                columns.push(DistinctCount::arrow_state(&state, target)?);
            }
            Output::Count => {
                let count = i64::try_from(count_value(value.as_ref())?)
                    .map_err(|_| DataFusionError::Execution("COUNT overflowed i64".into()))?;
                columns.push(Arc::new(Int64Array::from(vec![count])));
            }
            Output::Value => {
                columns.push(output_array(ctx, value.as_ref(), target)?);
            }
            Output::AvgCount => {
                let count = count_value(value.as_ref())?;
                columns.push(Arc::new(UInt64Array::from(vec![
                    (count != 0).then_some(count),
                ])));
            }
            Output::AvgSingle => {
                let count = count_value(value.as_ref())?;
                let sum = output_scalar(ctx, next()?.as_ref(), &DataType::Float64)?;
                let avg = match sum {
                    #[expect(clippy::cast_precision_loss)]
                    ScalarValue::Float64(Some(sum)) if count != 0 => Some(sum / count as f64),
                    _ => None,
                };
                columns.push(ScalarValue::Float64(avg).to_array_of_size(1)?);
            }
        }
    }
    RecordBatch::try_new(Arc::clone(output_schema), columns).map_err(DataFusionError::from)
}

fn count_value(value: Option<&Scalar>) -> DFResult<u64> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(0);
    };
    value
        .as_primitive_opt()
        .and_then(|p| p.as_::<u64>())
        .ok_or_else(|| DataFusionError::Internal("Invalid COUNT state".into()))
}

/// Export checked decimal expressions and wrapping SUM states at Arrow's
/// physical width. A SQL cast would reject values above the precision cap.
#[expect(
    clippy::cast_possible_truncation,
    reason = "SUM state arithmetic wraps at the accumulator width."
)]
pub(super) fn partial_array(array: ArrowArrayRef, target: &DataType) -> DFResult<ArrowArrayRef> {
    if array.data_type() == target {
        return Ok(array);
    }
    macro_rules! narrow {
        ($from:ty, $to:ty, $convert:expr, $p:expr, $s:expr) => {
            Ok(Arc::new(
                array
                    .as_primitive::<$from>()
                    .unary::<_, $to>($convert)
                    .with_precision_and_scale(*$p, *$s)?,
            ))
        };
    }
    match (array.data_type(), target) {
        (DataType::Decimal256(_, a), DataType::Decimal128(p, s)) if a == s => {
            narrow!(Decimal256Type, Decimal128Type, |x| x.as_i128(), p, s)
        }
        (DataType::Decimal128(_, a), DataType::Decimal128(p, s)) if a == s => {
            narrow!(Decimal128Type, Decimal128Type, |x| x, p, s)
        }
        (DataType::Decimal128(_, a), DataType::Decimal64(p, s)) if a == s => {
            narrow!(Decimal128Type, Decimal64Type, |x| x as i64, p, s)
        }
        (DataType::Decimal128(_, a), DataType::Decimal32(p, s)) if a == s => {
            narrow!(Decimal128Type, Decimal32Type, |x| x as i32, p, s)
        }
        _ => Ok(arrow_cast::cast_with_options(
            &array,
            target,
            &arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            },
        )?),
    }
}

fn output_array(
    ctx: &mut ExecutionCtx,
    value: Option<&Scalar>,
    target: &DataType,
) -> DFResult<ArrowArrayRef> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(arrow_array::new_null_array(target, 1));
    };
    let array = ConstantArray::new(value.clone(), 1)
        .into_array()
        .execute_arrow(None, ctx)
        .map_err(to_df)?;
    partial_array(array, target)
}

pub(crate) fn output_scalar(
    ctx: &mut ExecutionCtx,
    value: Option<&Scalar>,
    target: &DataType,
) -> DFResult<ScalarValue> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return ScalarValue::try_from(target);
    };
    let array = ConstantArray::new(value.clone(), 1)
        .into_array()
        .execute_arrow(None, ctx)
        .map_err(to_df)?;
    let scalar = ScalarValue::try_from_array(&array, 0)?;
    if scalar.data_type() == *target {
        Ok(scalar)
    } else {
        scalar.cast_to(target)
    }
}
