// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Display;
use std::fmt::Formatter;
use std::fmt::Result;
use std::str::FromStr;

use scandal::plan::AggRequest;
use scandal::plan::NullableSum;
use scandal::plan::SumWidth;
use scandal::plan::{CanonicalFloatExtremum, IntegerSum, TotalOrderFloatOpts};
use vortex::aggregate_fn::AggregateFnVTableExt;
use vortex::aggregate_fn::EmptyOptions as AggregateEmptyOptions;
use vortex::aggregate_fn::NumericalAggregateOpts;
use vortex::aggregate_fn::combined::PairOptions;
use vortex::aggregate_fn::fns::count::Count;
use vortex::aggregate_fn::fns::first::First;
use vortex::aggregate_fn::fns::max::Max;
use vortex::aggregate_fn::fns::mean::Mean;
use vortex::aggregate_fn::fns::min::Min;
use vortex::aggregate_fn::fns::sum_v2::SumV2;
use vortex::dtype::DType;
use vortex::error::VortexError;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::expr::BoundExpression;

use crate::convert::integer_mean::IntegerMean;
use crate::duckdb::ExpressionClass;
use crate::duckdb::ExpressionRef;

/// Aggregations we have pushed down in Vortex
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushedAggregate {
    Min,
    Max,
    Sum,
    Mean,
    AnyValue,
    // Valid values in column
    Count,
}

impl Display for PushedAggregate {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            PushedAggregate::Min => f.write_str("min"),
            PushedAggregate::Max => f.write_str("max"),
            PushedAggregate::Sum => f.write_str("sum"),
            PushedAggregate::Mean => f.write_str("mean"),
            PushedAggregate::AnyValue => f.write_str("any_value"),
            PushedAggregate::Count => f.write_str("count"),
        }
    }
}

impl FromStr for PushedAggregate {
    type Err = VortexError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match s {
            "min" => PushedAggregate::Min,
            "max" => PushedAggregate::Max,
            "sum" => PushedAggregate::Sum,
            "mean" => PushedAggregate::Mean,
            "any_value" => PushedAggregate::AnyValue,
            "count" => PushedAggregate::Count,
            _ => vortex_bail!("unknown pushed aggregate: {s}"),
        })
    }
}

impl PushedAggregate {
    pub fn bind(self, input: BoundExpression) -> AggRequest {
        let dtype = input.dtype();
        let opts = if dtype.is_float() {
            NumericalAggregateOpts::include_nans()
        } else {
            NumericalAggregateOpts::default()
        };
        let func = match self {
            Self::Min | Self::Max if dtype.is_float() => {
                CanonicalFloatExtremum.bind(TotalOrderFloatOpts {
                    is_max: self == Self::Max,
                    is_f32: matches!(dtype, DType::Primitive(vortex::dtype::PType::F32, _)),
                })
            }
            Self::Min => Min.bind(opts),
            Self::Max => Max.bind(opts),
            Self::Sum if dtype.is_signed_int() => IntegerSum.bind(SumWidth::Wide),
            Self::Sum if dtype.is_decimal() => NullableSum.bind(opts),
            Self::Sum => SumV2.bind(opts),
            Self::Mean if dtype.is_signed_int() => {
                return AggRequest::combined(input, IntegerMean, PairOptions(SumWidth::Wide, opts));
            }
            Self::Mean => Mean::combined().bind(PairOptions(opts, opts)),
            Self::AnyValue => First.bind(AggregateEmptyOptions),
            Self::Count => Count.bind(opts),
        };
        AggRequest::expr(input, func).with_float_reassociation()
    }
}

/// Check if this is an aggregate function we can handle in Vortex
pub fn try_from_projection_aggregate(
    expr: &ExpressionRef,
) -> VortexResult<Option<PushedAggregate>> {
    let Some(ExpressionClass::BoundAggregate(agg)) = expr.as_class() else {
        return Ok(None);
    };
    Ok(Some(match agg.aggregate_function.name() {
        "min" => PushedAggregate::Min,
        "max" => PushedAggregate::Max,
        "sum" | "sum_no_overflow" => PushedAggregate::Sum,
        "avg" | "mean" => PushedAggregate::Mean,
        // Vortex First skips nulls. DuckDB FIRST retains a leading null.
        "any_value" => PushedAggregate::AnyValue,
        "count" => PushedAggregate::Count,
        _ => return Ok(None),
    }))
}
