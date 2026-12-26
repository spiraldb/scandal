// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::convert::PushedAggregate;
use crate::projection::DuckdbField;
use super::ColumnAggregate;
use scandal::plan::AggRequest;
use scandal::plan::IntegerSum;
use scandal::plan::SumWidth;
use tracing::debug;
use vortex::aggregate_fn::AggregateFnVTableExt;
use vortex::aggregate_fn::NumericalAggregateOpts;
use vortex::aggregate_fn::combined::PairOptions;
use vortex::aggregate_fn::fns::count::Count;
use vortex::aggregate_fn::fns::max::Max;
use vortex::aggregate_fn::fns::mean::Mean;
use vortex::aggregate_fn::fns::min::Min;
use vortex::aggregate_fn::fns::sum_v2::SumV2;
use vortex::dtype::DType;
use vortex::dtype::PType;
use vortex::error::VortexResult;
use vortex::expr::Expression;

use crate::convert::try_from_grouped_expression;
use crate::duckdb::ExpressionRef;
use crate::duckdb::LogicalType;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableFilterSetRef;

use super::BindState;
use super::COUNT_STAR_KIND;
use super::filter::convert_table_filters;
use super::optimize_and_bind;

#[derive(Clone, Debug)]
pub struct GroupedAggregatePushdown {
    /// Key expressions emitted as `k0..k(K-1)`.
    pub keys: Vec<Expression>,
    /// Measures emitted as `a0..a(M-1)` after the keys.
    pub measures: Vec<GroupedMeasure>,
}

#[derive(Clone, Debug)]
pub enum GroupedMeasure {
    CountStar,
    Count(Expression),
    Min(Expression),
    Max(Expression),
    /// Emits Vortex `SumV2` partial struct `{sum, is_overflow, is_empty}`.
    Sum(Expression),
    DecimalSum(Expression),
    /// Emits Vortex `Mean` partial struct `{sum, count}`.
    Mean(Expression),
    /// Emits Vortex `IntegerSum(SumWidth::Wide)` (`Decimal(39, 0)`, narrowed to
    /// `Decimal(38, 0)` on export) for overflow-free `AVG(BIGINT)`.
    WideSum(Expression),
}

impl GroupedMeasure {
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
        let opts = if bound.dtype().is_float() {
            NumericalAggregateOpts::include_nans()
        } else {
            NumericalAggregateOpts::default()
        };
        let func = match self {
            Self::CountStar => unreachable!(),
            Self::Count(_) => Count.bind(opts),
            Self::Min(_) => Min.bind(opts),
            Self::Max(_) => Max.bind(opts),
            Self::Sum(_) | Self::DecimalSum(_) => SumV2.bind(opts),
            Self::Mean(_) => Mean::combined().bind(PairOptions(opts, opts)),
            Self::WideSum(_) => IntegerSum.bind(SumWidth::Wide),
        };
        Ok(AggRequest::expr(bound, func))
    }
}

/// Returns true when DuckDB's logical type matches the physical type Scandal emits for `vortex_ty`.
/// Guards against DuckDB's `compressed_materialization` narrowing integer/string columns before
/// our optimizer extension runs (e.g. `INTEGER` -> `TINYINT` or `VARCHAR` -> `UBIGINT`).
fn duckdb_type_matches(duckdb_ty: &LogicalTypeRef, vortex_ty: &DType) -> bool {
    let Ok(expected) = LogicalType::try_from(vortex_ty) else {
        return false;
    };
    if duckdb_ty.as_type_id() != expected.as_type_id() {
        return false;
    }
    if let DType::Decimal(dec, _) = vortex_ty {
        let (width, scale) = duckdb_ty.as_decimal();
        return width == dec.precision() && scale as i8 == dec.scale();
    }
    true
}

/// Configures a scan to emit streaming partial grouped aggregates / DISTINCT batches
/// `[k0..k(K-1), a0..a(M-1)]` via `Emit::grouped_aggregate`.
pub fn pushdown_grouped_aggregates(
    bind_data: &mut BindState,
    key_exprs: &[&ExpressionRef],
    measures_in: &[(&str, Option<&ExpressionRef>)],
    table_filters: &TableFilterSetRef,
    column_ids: &[u64],
) -> VortexResult<bool> {
    if bind_data.unnest.is_some()
        || !bind_data.aggregates.is_empty()
        || bind_data.grouped_agg.is_some()
        || (key_exprs.is_empty() && (measures_in.is_empty() || (!bind_data.pinned_reader && measures_in.iter().any(|(kind, _)| *kind != "decimal_sum"))))
    {
        return Ok(false);
    }

    let mut keys = Vec::with_capacity(key_exprs.len());
    for expr in key_exprs {
        let Some(vx_expr) = try_from_grouped_expression(expr, &bind_data.columns)? else {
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
        keys.push(vx_expr);
    }

    let mut measures = Vec::with_capacity(measures_in.len());
    for &(kind, expr_opt) in measures_in {
        if kind == COUNT_STAR_KIND {
            measures.push(GroupedMeasure::CountStar);
            continue;
        }
        let Some(expr) = expr_opt else {
            return Ok(false);
        };
        let Some(vx_expr) = try_from_grouped_expression(expr, &bind_data.columns)? else {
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
        let measure = match kind {
            "decimal_sum" if dtype.is_decimal() => GroupedMeasure::DecimalSum(vx_expr),
            "count" => GroupedMeasure::Count(vx_expr),
            "min" => {
                if dtype.is_float()
                    || matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
                    || !crate::convert::supports_scalar_export(&dtype)
                {
                    return Ok(false);
                }
                GroupedMeasure::Min(vx_expr)
            }
            "max" => {
                if matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
                    || !crate::convert::supports_scalar_export(&dtype)
                {
                    return Ok(false);
                }
                GroupedMeasure::Max(vx_expr)
            }
            // SumV2 emits {sum, is_overflow, is_empty}; restrict to widths that
            // cannot overflow i64 within a single batch (plus f32/f64).
            "mean" if keys.is_empty() && dtype.is_signed_int() => GroupedMeasure::Mean(vx_expr),
            "sum" | "mean" => {
                if !matches!(
                    dtype,
                    DType::Primitive(
                        PType::I8 | PType::I16 | PType::I32 | PType::F32 | PType::F64,
                        _
                    )
                ) {
                    return Ok(false);
                }
                if kind == "sum" {
                    GroupedMeasure::Sum(vx_expr)
                } else {
                    GroupedMeasure::Mean(vx_expr)
                }
            }
            // Overflow-free i128 sum for grouped AVG(BIGINT).
            "wide_sum" => {
                if !matches!(dtype, DType::Primitive(PType::I64, _)) {
                    return Ok(false);
                }
                GroupedMeasure::WideSum(vx_expr)
            }
            _ => return Ok(false),
        };
        let req = measure.to_agg_request(&bind_data.dtype)?;
        if req.partial_dtype().is_none() {
            return Ok(false);
        }
        measures.push(measure);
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

    bind_data.filters.required.extend(filters);
    if keys.is_empty() {
        for measure in measures {
            let (expr, aggregate) = match measure {
                GroupedMeasure::CountStar => {
                    bind_data.aggregates.push(ColumnAggregate::CountStar);
                    continue;
                }
                GroupedMeasure::Count(e) => (e, PushedAggregate::Count),
                GroupedMeasure::Min(e) => (e, PushedAggregate::Min),
                GroupedMeasure::Max(e) => (e, PushedAggregate::Max),
                GroupedMeasure::Sum(e) | GroupedMeasure::DecimalSum(e) | GroupedMeasure::WideSum(e) =>
                    (e, PushedAggregate::Sum),
                GroupedMeasure::Mean(e) => (e, PushedAggregate::Mean),
            };
            let dtype = expr.return_dtype(&bind_data.dtype)?;
            let projection_id = bind_data.columns.len() as u64;
            bind_data.columns.push(DuckdbField {
                name: expr.to_string(),
                logical_type: LogicalType::try_from(&dtype)?,
                dtype,
                projection_expr: Some(expr),
            });
            bind_data.aggregates.push(ColumnAggregate::Real { projection_id, aggregate });
        }
    } else {
        bind_data.grouped_agg = Some(GroupedAggregatePushdown { keys, measures });
    }
    Ok(true)
}
