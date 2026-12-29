// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use vortex::dtype::DType;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::expr::Expression;
use vortex::expr::ScalarFnExprExt;
use vortex::expr::lit;
use vortex::scalar::Scalar;
use vortex::scalar_fn::EmptyOptions as ScalarEmptyOptions;
use vortex::scalar_fn::builtin::compare::Compare;
use vortex::scalar_fn::builtin::operators::CompareOperator;
use vortex_spatial::extension::LineString;
use vortex_spatial::extension::MultiLineString;
use vortex_spatial::extension::MultiPoint;
use vortex_spatial::extension::MultiPolygon;
use vortex_spatial::extension::Point;
use vortex_spatial::extension::Polygon;
use vortex_spatial::extension::WellKnownBinary;
use vortex_spatial::extension::native_geometry_scalar_from_wkb;
use vortex_spatial::scalar_fn::contains::SpatialContains;
use vortex_spatial::scalar_fn::distance::SpatialDistance;
use vortex_spatial::scalar_fn::intersects::SpatialIntersects;

use crate::SESSION;
use crate::duckdb::BoundFunction;
use crate::duckdb::ExpressionClass::BoundColumnRef;
use crate::duckdb::ExpressionClass::BoundConstant;
use crate::duckdb::ExpressionRef;
use crate::projection::DuckdbField;

use super::ConvertCtx;
use super::try_from_expression_inner;

/// Read an `f64` from a constant expression (the `ST_DWithin` radius); `None` for non-constants.
fn from_bound_f64(value: &ExpressionRef) -> VortexResult<Option<f64>> {
    match value.as_class().vortex_expect("unknown class") {
        BoundConstant(constant) => Ok(Some(f64::try_from(&Scalar::try_from(constant.value)?)?)),
        _ => Ok(None),
    }
}

/// Whether `name` is a non-nullable native geometry column of the scan. The pushed spatial kernels
/// reject nullable operands and cannot evaluate `vortex.st.wkb` columns, which also surface to
/// DuckDB as `GEOMETRY`.
fn is_native_spatial_column(fields: Option<&[DuckdbField]>, name: &str) -> bool {
    fields
        .into_iter()
        .flatten()
        .filter(|field| field.name == name && !field.dtype.is_nullable())
        .any(|field| match field.dtype.as_extension_opt() {
            Some(ext) => {
                ext.is::<Point>()
                    || ext.is::<LineString>()
                    || ext.is::<MultiPoint>()
                    || ext.is::<Polygon>()
                    || ext.is::<MultiLineString>()
                    || ext.is::<MultiPolygon>()
            }
            None => false,
        })
}

/// Lower a spatial operand: a `GEOMETRY` literal arrives as WKB, decoded once to its native type so the
/// pushed `SpatialDistance` stays native; a column must be native geometry. `None` skips the push.
fn spatial_operand(value: &ExpressionRef, ctx: ConvertCtx<'_>) -> VortexResult<Option<Expression>> {
    match value.as_class() {
        Some(BoundConstant(constant)) => {
            let scalar = Scalar::try_from(constant.value)?;
            let DType::Extension(ext_dtype) = scalar.dtype() else {
                return Ok(None);
            };
            let Some(wkb_metadata) = ext_dtype.metadata_opt::<WellKnownBinary>() else {
                return Ok(None);
            };
            let Some(value) = scalar.value() else {
                return Ok(None);
            };
            let bytes = value.as_binary().as_slice();
            Ok(native_geometry_scalar_from_wkb(bytes, wkb_metadata.get_crs(), &SESSION)?.map(lit))
        }
        Some(BoundColumnRef(col_ref))
            if is_native_spatial_column(ctx.fields(), col_ref.name.as_ref()) =>
        {
            try_from_expression_inner(value, ctx)
        }
        _ => Ok(None),
    }
}

/// Lower all geometry operands of a spatial function. Returns `None`, skipping the push, when any
/// operand is neither a constant geometry nor a native geometry column.
fn spatial_operands(
    children: &[&ExpressionRef],
    ctx: ConvertCtx<'_>,
) -> VortexResult<Option<Vec<Expression>>> {
    children
        .iter()
        .map(|child| spatial_operand(child, ctx))
        .collect()
}

/// Lower spatial UDFs to native Vortex spatial operations so the work runs in the scan. `None` otherwise.
pub(super) fn try_from_spatial_function(
    name: &str,
    func: &BoundFunction,
    ctx: ConvertCtx<'_>,
) -> VortexResult<Option<Expression>> {
    let children: Vec<_> = func.children().collect();
    let expr = match name.to_ascii_lowercase().as_str() {
        // DuckDB's spatial extension folds the radius of `ST_DWithin` into bind data; the override
        // (cpp/spatial_overrides.cpp) keeps it visible here as `children[2]`.
        "st_dwithin" => {
            if children.len() != 3 {
                return Ok(None);
            }
            let Some(operands) = spatial_operands(&children[..2], ctx)? else {
                return Ok(None);
            };
            // A non-constant radius is left for DuckDB to evaluate.
            let Some(distance) = from_bound_f64(children[2])? else {
                return Ok(None);
            };
            let spatial_distance = SpatialDistance.new_expr(ScalarEmptyOptions, operands);
            Compare.new_expr(
                CompareOperator::Lte.into(),
                [spatial_distance, lit(distance)],
            )
        }
        "st_distance" => {
            if children.len() != 2 {
                return Ok(None);
            }
            let Some(operands) = spatial_operands(&children, ctx)? else {
                return Ok(None);
            };
            SpatialDistance.new_expr(ScalarEmptyOptions, operands)
        }
        "st_intersects" => {
            if children.len() != 2 {
                return Ok(None);
            }
            let Some(operands) = spatial_operands(&children, ctx)? else {
                return Ok(None);
            };
            SpatialIntersects.new_expr(ScalarEmptyOptions, operands)
        }
        containment @ ("st_contains" | "st_within") => {
            if children.len() != 2 {
                return Ok(None);
            }
            let Some(mut operands) = spatial_operands(&children, ctx)? else {
                return Ok(None);
            };
            // `st_within(a, b)` is `st_contains(b, a)`; both lower to the contains kernel.
            if containment == "st_within" {
                operands.swap(0, 1);
            }
            SpatialContains.new_expr(ScalarEmptyOptions, operands)
        }
        _ => return Ok(None),
    };

    Ok(Some(expr))
}
