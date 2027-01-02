// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use super::reduction::{Measure, Reduction};
use crate::convert::PushedAggregate;
use crate::duckdb::{ExpressionClass, ExtractedValue};
use scandal::plan::AggRequest;
use scandal::plan::NullableSum;
use tracing::debug;
use vortex::aggregate_fn::AggregateFnVTableExt;
use vortex::aggregate_fn::NumericalAggregateOpts;
use vortex::dtype::DType;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::expr::Expression;
use vortex::expr::proto::ExprSerializeProtoExt;
use vortex::expr::{col, compare, lit};
use vortex::scalar_fn::builtin::operators::CompareOperator;

use crate::convert::grouped;
use crate::duckdb::ExpressionRef;
use crate::duckdb::LogicalType;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableFilterSetRef;

use super::BindState;
use super::COUNT_STAR_KIND;
use super::filter::{convert_table_filters, pushdown_complex_filter};
use super::optimize_and_bind;

#[derive(Clone, Debug)]
pub struct GroupedAggregatePushdown {
    /// Key expressions emitted as `k0..k(K-1)`.
    pub keys: Vec<Expression>,
    /// Measures emitted as `a0..a(M-1)` after the keys.
    pub measures: Vec<GroupedMeasure>,
    pub(crate) having: Option<Expression>,
}

#[derive(Clone, Debug)]
pub enum GroupedMeasure {
    CountStar,
    Count(Expression),
    Min(Expression),
    Max(Expression),
    /// Nullable grouped sum.
    Sum(Expression),
    DecimalSum(Expression),
    /// Scalar only. Grouped means are a sum followed by a count.
    Mean(Expression),
    /// Emits Vortex `IntegerSum(SumWidth::Wide)` as DuckDB HUGEINT.
    WideSum(Expression),
}

impl GroupedMeasure {
    pub(super) fn bind(
        kind: &str,
        vx_expr: Expression,
        scope: &DType,
        scalar: bool,
    ) -> VortexResult<Option<Self>> {
        let dtype = vx_expr.return_dtype(scope)?;
        let measure = match kind {
            "decimal_sum" if dtype.is_decimal() => GroupedMeasure::DecimalSum(vx_expr),
            "count" => GroupedMeasure::Count(vx_expr),
            "min" => {
                if matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
                    || !crate::convert::supports_scalar_export(&dtype)
                {
                    return Ok(None);
                }
                GroupedMeasure::Min(vx_expr)
            }
            "max" => {
                if matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
                    || !crate::convert::supports_scalar_export(&dtype)
                {
                    return Ok(None);
                }
                GroupedMeasure::Max(vx_expr)
            }
            // Restrict to widths that
            // cannot overflow i64 within a single batch (plus f32/f64).
            "mean" if scalar && dtype.is_signed_int() => GroupedMeasure::Mean(vx_expr),
            "sum" | "mean" if scalar || kind == "sum" => {
                if !matches!(
                    dtype,
                    DType::Primitive(
                        PType::I8 | PType::I16 | PType::I32 | PType::F32 | PType::F64,
                        _
                    )
                ) {
                    return Ok(None);
                }
                if kind == "sum" {
                    GroupedMeasure::Sum(vx_expr)
                } else {
                    GroupedMeasure::Mean(vx_expr)
                }
            }
            // Overflow-free i128 sum for grouped AVG(BIGINT).
            "wide_sum" => {
                if !matches!(dtype, DType::Primitive(PType::I32 | PType::I64, _)) {
                    return Ok(None);
                }
                GroupedMeasure::WideSum(vx_expr)
            }
            _ => return Ok(None),
        };
        let req = measure.to_agg_request(scope)?;
        if req.partial_dtype().is_none() {
            return Ok(None);
        }
        Ok(Some(measure))
    }

    pub(super) fn kind_str(&self) -> &'static str {
        match self {
            Self::CountStar => COUNT_STAR_KIND,
            Self::Count(_) => "count",
            Self::Min(_) => "min",
            Self::Max(_) => "max",
            Self::Sum(_) => "sum",
            Self::DecimalSum(_) => "decimal_sum",
            Self::Mean(_) => "mean",
            Self::WideSum(_) => "wide_sum",
        }
    }

    pub(super) fn expr(&self) -> Option<&Expression> {
        match self {
            Self::CountStar => None,
            Self::Count(e)
            | Self::Min(e)
            | Self::Max(e)
            | Self::DecimalSum(e)
            | Self::Sum(e)
            | Self::Mean(e)
            | Self::WideSum(e) => Some(e),
        }
    }

    pub(super) fn to_agg_request(&self, scope: &DType) -> VortexResult<AggRequest> {
        let Some(expr) = self.expr() else {
            return Ok(AggRequest::row_count());
        };
        let bound = optimize_and_bind(expr.clone(), scope)?;
        let aggregate = match self {
            Self::CountStar => unreachable!(),
            Self::Count(_) => PushedAggregate::Count,
            Self::Min(_) => PushedAggregate::Min,
            Self::Max(_) => PushedAggregate::Max,
            Self::Mean(_) => PushedAggregate::Mean,
            Self::DecimalSum(_) | Self::WideSum(_) => PushedAggregate::Sum,
            Self::Sum(_) => {
                let opts = if bound.dtype().is_float() {
                    NumericalAggregateOpts::include_nans()
                } else {
                    NumericalAggregateOpts::default()
                };
                let request = AggRequest::expr(bound, NullableSum.bind(opts));
                return Ok(request.with_float_reassociation());
            }
        };
        Ok(aggregate.bind(bound))
    }
}

/// Returns true when DuckDB's logical type matches the physical type ScanDAL emits for `vortex_ty`.
/// Guards against DuckDB's `compressed_materialization` narrowing integer/string columns before
/// our optimizer extension runs (e.g. `INTEGER` -> `TINYINT` or `VARCHAR` -> `UBIGINT`).
pub(crate) fn duckdb_type_matches(duckdb_ty: &LogicalTypeRef, vortex_ty: &DType) -> bool {
    let Ok(expected) = LogicalType::try_from(vortex_ty) else {
        return false;
    };
    // SAFETY: both logical types are live for the duration of the comparison.
    unsafe { crate::cpp::duckdb_vx_type_matches(duckdb_ty.as_ptr(), expected.as_ptr()) }
}

/// Configures a scan to emit streaming partial grouped aggregates / DISTINCT batches
/// `[k0..k(K-1), a0..a(M-1)]` via `Emit::grouped_aggregate`.
#[allow(clippy::too_many_arguments)]
pub fn pushdown_grouped_aggregates<'a>(
    bind_data: &mut BindState,
    key_exprs: &[&ExpressionRef],
    measures_in: &[(&str, Option<&ExpressionRef>)],
    table_filters: &TableFilterSetRef,
    column_ids: &[u64],
    predicates: impl Iterator<Item = &'a ExpressionRef>,
    rows: Option<std::ops::Range<u64>>,
    having: Option<&ExpressionRef>,
) -> VortexResult<bool> {
    if bind_data.unnest.is_some()
        || bind_data.has_reduction()
        || (key_exprs.is_empty() && measures_in.is_empty())
    {
        return Ok(false);
    }

    let mut keys = Vec::with_capacity(key_exprs.len());
    for expr in key_exprs {
        let Some(vx_expr) = grouped(expr, &bind_data.columns)? else {
            debug!(%expr, "grouped aggregate key failed to convert");
            return Ok(false);
        };
        let Ok(dtype) = vx_expr.return_dtype(&bind_data.dtype) else {
            debug!(%expr, "grouped aggregate key failed to bind");
            return Ok(false);
        };
        if !crate::convert::supports_scalar_export(&dtype)
            || !duckdb_type_matches(expr.return_type(), &dtype)
        {
            return Ok(false);
        }
        keys.push(vx_expr.serialize_proto()?);
    }

    let mut measures = Vec::with_capacity(measures_in.len());
    for &(kind, expr_opt) in measures_in {
        if kind == COUNT_STAR_KIND {
            measures.push(Measure::star());
            continue;
        }
        let Some(expr) = expr_opt else {
            return Ok(false);
        };
        let Some(vx_expr) = grouped(expr, &bind_data.columns)? else {
            debug!(%expr, %kind, "grouped aggregate measure failed to convert");
            return Ok(false);
        };
        let Ok(dtype) = vx_expr.return_dtype(&bind_data.dtype) else {
            debug!(%expr, %kind, "grouped aggregate measure failed to bind");
            return Ok(false);
        };
        if !duckdb_type_matches(expr.return_type(), &dtype) {
            return Ok(false);
        }
        measures.push(Measure {
            kind: kind.into(),
            expr: Some(vx_expr.serialize_proto()?),
            column: None,
        });
    }

    let Some(filters) = convert_table_filters(bind_data, table_filters, |scan_index| {
        usize::try_from(scan_index)
            .ok()
            .and_then(|idx| column_ids.get(idx))
            .copied()
            .and_then(|id| usize::try_from(id).ok())
            .unwrap_or(usize::MAX)
    }) else {
        return Ok(false);
    };

    // Append in execution order: GET filters first, then the logical
    // filters above the GET, from the innermost to the outermost.
    bind_data.required_mut().extend(filters);
    for predicate in predicates {
        if !pushdown_complex_filter(bind_data, predicate)? {
            return Ok(false);
        }
    }
    let mut description = Reduction::new(bind_data, keys, measures, rows.clone())?;
    if rows.is_none()
        && bind_data.filters.is_empty()
        && bind_data.positions.is_none()
        && bind_data.top_n.is_none()
        && let Some(test) = having.and_then(count_comparison)
    {
        description.having = Some(test.serialize_proto()?);
    }
    let accepted = description.bind(bind_data)?;
    if accepted && let Some(reduction) = &mut bind_data.reduction {
        reduction.input_slots.extend_from_slice(column_ids);
    }
    Ok(accepted)
}

fn count_comparison(test: &ExpressionRef) -> Option<Expression> {
    let ExpressionClass::BoundComparison(cmp) = test.as_class()? else {
        return None;
    };
    let op = CompareOperator::try_from(cmp.op).ok()?;
    let (op, bound) = match (cmp.left.as_class()?, cmp.right.as_class()?) {
        (ExpressionClass::BoundColumnRef(_), ExpressionClass::BoundConstant(n)) => (op, n),
        (ExpressionClass::BoundConstant(n), ExpressionClass::BoundColumnRef(_)) => (op.swap(), n),
        _ => return None,
    };
    let ExtractedValue::BigInt(n) = bound.value.extract() else {
        return None;
    };
    Some(compare(op, col("a0"), lit(u64::try_from(n).ok()?)))
}
