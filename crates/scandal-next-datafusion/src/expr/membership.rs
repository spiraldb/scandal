use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    CastExpr, Column as PhysicalColumn, InListExpr as PhysicalInListExpr, TryCastExpr,
};
use scandal_next::compile::membership::integer_in_list;
use scandal_next::plan::FieldOrdinal;
use std::sync::Arc;
use vortex::functions::expr::in_list_of_with_mode;
use vortex_array::arrays::Primitive;
use vortex_array::dtype::DType;
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar_fn::builtin::operators::{CompareMode as ScalarCompareMode, FloatOrder};
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{get_item, not, root};
use vortex_session::VortexSession;

use super::{
    PushedPredicate, TranslatedFilter, expr_any, extract_physical_lit, is_lossless_string_view_cast,
};

/// Translates `col IN (lit_1, ..., lit_k)` (including `FixedSizeBinary(16)` UUID columns and
/// lossless `Utf8`/`Utf8View` or `Binary`/`BinaryView` cast wrappers) directly into a pure-column
/// Vortex `InList` predicate so `ParquetBloomStore` SBBF and Vortex secondary indexes recognize
/// the top-level column `FieldOrdinal` without cast indirection.
pub(super) fn try_translate_pure_col_in_list(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> Option<TranslatedFilter> {
    let in_list = expr_any(remapped).downcast_ref::<PhysicalInListExpr>()?;
    if in_list.list().is_empty() {
        return None;
    }
    let (col_id, field) = try_unwrap_lossless_col(in_list.expr(), table_schema)?;
    let col_dtype = table_dtype
        .as_struct_fields_opt()?
        .field_by_index(col_id.0)?;

    // Build and coerce the set once. A null (including a failed Arrow
    // cast) requires the original SQL three-valued IN semantics.
    let values = in_list
        .list()
        .iter()
        .map(extract_physical_lit)
        .collect::<Option<Vec<_>>>()?;
    if values.iter().any(|v| v.is_null()) {
        return None;
    }
    let elem_dt = col_dtype.try_as_nonnullable()?;
    let mut exec_ctx = session.create_execution_ctx();
    let needle = get_item(field.name().as_str(), root());
    let mode = ScalarCompareMode::new(FloatOrder::ZerosEqual);
    let vx_expr = if matches!(field.data_type(), DataType::FixedSizeBinary(_))
        && matches!(col_dtype, DType::Binary(_))
    {
        let scalars = values
            .into_iter()
            .map(|v| df_scalar_to_vortex_for_field(v, field, &elem_dt, session, &mut exec_ctx))
            .collect::<Option<Vec<_>>>()?;
        in_list_of_with_mode(needle, elem_dt, scalars, mode).ok()?
    } else {
        let array = ScalarValue::iter_to_array(values.into_iter().cloned()).ok()?;
        let array = arrow_cast::cast(&array, field.data_type()).ok()?;
        if array.null_count() != 0 {
            return None;
        }
        let set = session
            .arrow()
            .from_arrow_array(array, &field.clone().with_nullable(false))
            .ok()?;
        if let Some(a) = set.as_opt::<Primitive>()
            && a.ptype().is_int()
        {
            match_each_integer_ptype!(a.ptype(), |I| {
                integer_in_list(needle, a.as_slice::<I>().to_vec(), mode).ok()?
            })
        } else {
            let scalars = (0..set.len())
                .map(|i| set.execute_scalar(i, &mut exec_ctx).ok())
                .collect::<Option<Vec<_>>>()?;
            in_list_of_with_mode(needle, elem_dt, scalars, mode).ok()?
        }
    };
    let vx_expr = if in_list.negated() {
        not(vx_expr)
    } else {
        vx_expr
    };
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    Some(TranslatedFilter::Exact(PushedPredicate::new(
        vx_expr,
        vec![col_id],
    )))
}

fn try_unwrap_lossless_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let idx = col.index();
        let field = table_schema.fields().get(idx)?;
        return Some((FieldOrdinal(idx), field.as_ref()));
    }
    let (inner, target_dt) = if let Some(c) = any.downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        let c = any.downcast_ref::<TryCastExpr>()?;
        (c.expr(), c.cast_type())
    };
    let (id, field) = try_unwrap_lossless_col(inner, table_schema)?;
    let src_dt = field.data_type();
    let lossless_str =
        is_lossless_string_view_cast(src_dt) && is_lossless_string_view_cast(target_dt);
    let lossless_bin = matches!(
        src_dt,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    ) && matches!(
        target_dt,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    );
    (lossless_str || lossless_bin).then_some((id, field))
}

pub(crate) fn df_scalar_to_vortex_for_field(
    sv: &ScalarValue,
    field: &Field,
    col_dtype: &DType,
    session: &VortexSession,
    exec_ctx: &mut ExecutionCtx,
) -> Option<vortex_array::scalar::Scalar> {
    if let (ScalarValue::FixedSizeBinary(_, Some(bytes)), DataType::FixedSizeBinary(w)) =
        (sv, field.data_type())
        && usize::try_from(*w).ok() == Some(bytes.len())
        && field.extension_type_name().is_none()
        && matches!(col_dtype, DType::Binary(_))
    {
        return Some(vortex_array::scalar::Scalar::binary(
            vortex_buffer::ByteBuffer::copy_from(bytes.as_slice()),
            col_dtype.nullability(),
        ));
    }
    let arr = sv.to_array_of_size(1).ok()?;
    let casted = if arr.data_type() == field.data_type() {
        arr
    } else {
        arrow_cast::cast(arr.as_ref(), field.data_type()).ok()?
    };
    let vx_arr = session.arrow().from_arrow_array(casted, field).ok()?;
    vx_arr.execute_scalar(0, exec_ctx).ok()
}
