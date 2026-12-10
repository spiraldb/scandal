//! DataFusion 56 logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//! translation into open `vortex_expr::Expression`s and `scandal::host::DynamicFilter`.

use std::any::Any;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::{Array as ArrowArray, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{ColumnarValue, Expr, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr as PhysicalInListExpr, IsNullExpr,
    Literal as PhysicalLiteral, TryCastExpr,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, PhysicalExpr, create_physical_expr,
    split_conjunction as split_physical_conjunction,
};
use datafusion::physical_expr_common::physical_expr::{
    snapshot_generation, snapshot_physical_expr,
};
use rustc_hash::FxHashMap;
use scandal::plan::FieldId;

/// Lightweight comparable scalar used for zone-stat min/max ordering in `agg_exec`, `exec`, and `rules`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DynamicValue {
    I64(i64),
    I128(i128),
    U64(u64),
    F64(f64),
    Utf8(Arc<str>),
    Bytes(bytes::Bytes),
}

impl DynamicValue {
    pub(crate) fn from_scalar(s: &vortex_array::scalar::Scalar) -> Option<Self> {
        if let Some(ext) = s.as_extension_opt() {
            return Self::from_scalar(&ext.to_storage_scalar());
        }
        if let Some(p) = s.as_primitive_opt() {
            if let Some(v) = p.as_::<i64>() {
                return Some(Self::I64(v));
            }
            if let Some(v) = p.as_::<u64>() {
                return Some(Self::U64(v));
            }
            if let Some(v) = p.as_::<f64>() {
                return (!v.is_nan()).then_some(Self::F64(v));
            }
        }
        if let Some(d) = s.as_decimal_opt() {
            let v = match d.decimal_value()? {
                vortex_array::scalar::DecimalValue::I8(x) => i128::from(x),
                vortex_array::scalar::DecimalValue::I16(x) => i128::from(x),
                vortex_array::scalar::DecimalValue::I32(x) => i128::from(x),
                vortex_array::scalar::DecimalValue::I64(x) => i128::from(x),
                vortex_array::scalar::DecimalValue::I128(x) => x,
                vortex_array::scalar::DecimalValue::I256(_) => return None,
            };
            return Some(Self::I128(v));
        }
        if let Some(u) = s.as_utf8_opt() {
            return u.value().map(|v| Self::Utf8(Arc::from(v.as_str())));
        }
        if let Some(b) = s.as_binary_opt() {
            return b
                .value()
                .map(|v| Self::Bytes(bytes::Bytes::copy_from_slice(v.as_slice())));
        }
        None
    }

    pub(crate) fn partial_cmp_value(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.partial_cmp(other)
    }
}

impl PartialOrd for DynamicValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => a.partial_cmp(b),
            (Self::I128(a), Self::I128(b)) => a.partial_cmp(b),
            (Self::U64(a), Self::U64(b)) => a.partial_cmp(b),
            (Self::F64(a), Self::F64(b)) => a.partial_cmp(b),
            (Self::Utf8(a), Self::Utf8(b)) => a.partial_cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.partial_cmp(b),
            _ => None,
        }
    }
}
use scandal::plan::{
    Arity, ChildName, ExecutionArgs, FloatOrder, ScalarCompareMode, ScalarFnExprExt, ScalarFnId,
    ScalarFnVTable,
};
use vortex::expr::dynamic_expression;
use vortex::functions::between::find_between;
use vortex::functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex::functions::expr::in_list_of_with_mode;
use vortex_array::arrays::BoolArray;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::BitBuffer;
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{
    Expression, and_collect, get_item, lit, root, transform::replace as replace_expr,
};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

#[inline]
fn expr_any(expr: &Arc<dyn PhysicalExpr>) -> &dyn Any {
    expr.as_ref()
}

/// An open Vortex [`Expression`] pushed down from DataFusion along with its referenced top-level
/// table [`FieldId`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushedPredicate {
    expr: Expression,
    cols: Arc<[FieldId]>,
}

impl PushedPredicate {
    /// Creates a new [`PushedPredicate`] from an open Vortex `expr` and referenced table `cols`.
    #[must_use]
    pub fn new(expr: Expression, mut cols: Vec<FieldId>) -> Self {
        cols.sort_unstable();
        cols.dedup();
        Self {
            expr,
            cols: Arc::from(cols),
        }
    }

    /// Underlying open [`Expression`].
    #[inline]
    #[must_use]
    pub const fn expr(&self) -> &Expression {
        &self.expr
    }

    /// Sorted, deduplicated top-level table [`FieldId`]s referenced by this predicate.
    #[inline]
    #[must_use]
    pub fn referenced_cols(&self) -> &[FieldId] {
        &self.cols
    }

    /// Binds this predicate against `root_dtype`, validating that its result is `DType::Bool(_)`.
    pub fn bind(&self, root_dtype: &DType) -> VortexResult<BoundExpression> {
        let bound = self.expr.bind(root_dtype)?;
        if !matches!(bound.dtype(), DType::Bool(_)) {
            vortex_bail!(
                "PushedPredicate bound to non-boolean DType {:?}",
                bound.dtype()
            );
        }
        Ok(bound)
    }

    /// Binds a slice of [`PushedPredicate`]s as a conjunctive `Option<BoundExpression>` against `root_dtype`.
    pub fn bind_conjunction(
        preds: &[Self],
        root_dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        let Some(combined) = and_collect(preds.iter().map(|p| p.expr.clone())) else {
            return Ok(None);
        };
        let bound = combined.bind(root_dtype)?;
        if !matches!(bound.dtype(), DType::Bool(_)) {
            vortex_bail!(
                "Combined PushedPredicate bound to non-boolean DType {:?}",
                bound.dtype()
            );
        }
        Ok(Some(bound))
    }
}

/// Outcome of translating a DataFusion logical or physical filter into `scandal`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TranslatedFilter {
    /// `scandal` evaluates this predicate with 100% SQL parity; DataFusion may drop `FilterExec`.
    Exact(PushedPredicate),
    /// `scandal` evaluates this predicate as a sound superset / zone pruner; DataFusion retains
    /// a residual filter for exact row semantics.
    Inexact(PushedPredicate),
    /// Predicate cannot be pushed down into `scandal`.
    Unsupported,
}

impl TranslatedFilter {
    /// Extracts the underlying [`PushedPredicate`], if any.
    #[must_use]
    pub fn into_predicate(self) -> Option<PushedPredicate> {
        match self {
            Self::Exact(p) | Self::Inexact(p) => Some(p),
            Self::Unsupported => None,
        }
    }

    /// Returns `true` iff the filter is evaluated with exact DataFusion semantics.
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// Translates a DataFusion logical [`Expr`] over `table_schema` into a [`TranslatedFilter`] via
/// `create_physical_expr` + [`DefaultExpressionConverter`].
#[must_use]
pub fn translate_logical_expr(
    expr: &Expr,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    let Ok(df_schema) = DFSchema::try_from(table_schema.clone()) else {
        return TranslatedFilter::Unsupported;
    };
    // Logical filters passed to `TableProvider::supports_filters_pushdown` / `scan` carry
    // table-qualified `Column`s (e.g. `logs.body`), whereas `DFSchema::try_from(Schema)` is
    // unqualified; strip table qualifiers before physical expression binding.
    let Ok(unqualified) = expr.clone().transform(|node| match node {
        Expr::Column(mut col) if col.relation.is_some() => {
            col.relation = None;
            Ok(Transformed::yes(Expr::Column(col)))
        }
        other => Ok(Transformed::no(other)),
    }) else {
        return TranslatedFilter::Unsupported;
    };
    let props = ExecutionProps::new();
    let planning_ctx = PhysicalPlanningContext::default();
    let Ok(phys) = create_physical_expr(&unqualified.data, &df_schema, &props, &planning_ctx)
    else {
        return TranslatedFilter::Unsupported;
    };
    translate_remapped_physical_expr(&phys, table_schema, session)
}

/// Translates a DataFusion physical [`PhysicalExpr`] (whose column indices refer to `projection`
/// into `table_schema`) into a [`TranslatedFilter`] with table-level [`FieldId`]s.
#[must_use]
pub fn translate_physical_expr(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    let Some(remapped) = remap_physical_expr_to_table(expr, projection, table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    translate_remapped_physical_expr(&remapped, table_schema, session)
}

fn translate_remapped_physical_expr(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    if contains_dynamic_filter(remapped) {
        return TranslatedFilter::Unsupported;
    }

    if let Some(bin) = expr_any(remapped).downcast_ref::<PhysicalBinaryExpr>()
        && *bin.op() == Operator::And
    {
        return combine_and(
            translate_remapped_physical_expr(bin.left(), table_schema, session),
            translate_remapped_physical_expr(bin.right(), table_schema, session),
        );
    }

    let Ok(table_dtype) = session.arrow().from_arrow_schema(table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    if let Some(in_list_filter) =
        try_translate_pure_col_in_list(remapped, table_schema, &table_dtype, session)
    {
        return in_list_filter;
    }
    let converter = DefaultExpressionConverter::new(session.clone());
    let Ok(Some(vx_expr)) = converter.try_convert(remapped, table_schema) else {
        return try_translate_decimal_cast_comparison(
            remapped,
            table_schema,
            &table_dtype,
            &converter,
        )
        .unwrap_or(TranslatedFilter::Unsupported);
    };
    let Ok(bound) = vx_expr.bind(&table_dtype) else {
        return TranslatedFilter::Unsupported;
    };
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return TranslatedFilter::Unsupported;
    }

    let mut cols: Vec<FieldId> = collect_columns(remapped)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldId(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();

    TranslatedFilter::Exact(PushedPredicate::new(vx_expr, cols))
}

/// Translates `col IN (lit_1, ..., lit_k)` (including `FixedSizeBinary(16)` UUID columns and
/// lossless `Utf8`/`Utf8View` or `Binary`/`BinaryView` cast wrappers) directly into a pure-column
/// Vortex `InList` predicate so `ParquetBloomStore` SBBF and Vortex secondary indexes recognize
/// the top-level column `FieldId` without cast indirection.
fn try_translate_pure_col_in_list(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> Option<TranslatedFilter> {
    let in_list = expr_any(remapped).downcast_ref::<PhysicalInListExpr>()?;
    if in_list.negated() || in_list.list().is_empty() {
        return None;
    }
    let (col_id, field) = try_unwrap_lossless_col(in_list.expr(), table_schema)?;
    let col_dtype = table_dtype
        .as_struct_fields_opt()?
        .field_by_index(col_id.0)?;

    let mut scalars = Vec::with_capacity(in_list.list().len());
    let mut exec_ctx = session.create_execution_ctx();
    for item in in_list.list() {
        let lit_expr = expr_any(item).downcast_ref::<PhysicalLiteral>()?;
        let sv = lit_expr.value();
        if sv.is_null() {
            return None;
        }
        let vx_sc = df_scalar_to_vortex_for_field(sv, field, &col_dtype, session, &mut exec_ctx)?;
        scalars.push(vx_sc);
    }
    if scalars.is_empty() {
        return None;
    }

    let elem_dt = col_dtype.as_nonnullable();
    let mut non_null_scalars = Vec::with_capacity(scalars.len());
    for sc in scalars {
        let coerced = if sc.dtype() == &elem_dt {
            sc
        } else {
            sc.cast(&elem_dt).ok()?
        };
        non_null_scalars.push(coerced);
    }
    let needle = get_item(field.name().as_str(), root());
    let vx_expr = in_list_of_with_mode(
        needle,
        elem_dt,
        non_null_scalars,
        ScalarCompareMode::new(FloatOrder::ZerosEqual),
    )
    .ok()?;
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
) -> Option<(FieldId, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let idx = col.index();
        let field = table_schema.fields().get(idx)?;
        return Some((FieldId(idx), field.as_ref()));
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

fn combine_and(lhs: TranslatedFilter, rhs: TranslatedFilter) -> TranslatedFilter {
    match (lhs, rhs) {
        (TranslatedFilter::Exact(a), TranslatedFilter::Exact(b)) => {
            TranslatedFilter::Exact(and_pushed_predicates(a, b))
        }
        (
            TranslatedFilter::Exact(a) | TranslatedFilter::Inexact(a),
            TranslatedFilter::Exact(b) | TranslatedFilter::Inexact(b),
        ) => TranslatedFilter::Inexact(and_pushed_predicates(a, b)),
        (
            TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p),
            TranslatedFilter::Unsupported,
        )
        | (
            TranslatedFilter::Unsupported,
            TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p),
        ) => TranslatedFilter::Inexact(p),
        (TranslatedFilter::Unsupported, TranslatedFilter::Unsupported) => {
            TranslatedFilter::Unsupported
        }
    }
}

fn and_pushed_predicates(lhs: PushedPredicate, rhs: PushedPredicate) -> PushedPredicate {
    let mut cols = lhs.cols.to_vec();
    cols.extend_from_slice(&rhs.cols);
    let expr = vortex_expr::and(lhs.expr, rhs.expr);
    PushedPredicate::new(expr, cols)
}

#[inline]
fn step_f64_down(mut v: f64, steps: usize) -> f64 {
    for _ in 0..steps {
        v = v.next_down();
    }
    v
}

#[inline]
fn step_f64_up(mut v: f64, steps: usize) -> f64 {
    for _ in 0..steps {
        v = v.next_up();
    }
    v
}

#[inline]
fn step_f32_down(mut v: f32, steps: usize) -> f32 {
    for _ in 0..steps {
        v = v.next_down();
    }
    v
}

#[inline]
fn step_f32_up(mut v: f32, steps: usize) -> f32 {
    for _ in 0..steps {
        v = v.next_up();
    }
    v
}

/// Translates `CAST(dec_col AS Float64 | Float32 | Decimal128) <op> lit` (emitted by DataFusion SQL
/// when comparing a `DECIMAL(p, s)` column against float literals like `l_discount BETWEEN 0.05 AND 0.07`
/// or wider `DECIMAL` scales) into a ULP-widened sound `TranslatedFilter::Inexact` over `dec_col` so
/// RowGroups/zones are pruned in 0 I/O while DataFusion retains exact residual filtering.
fn try_translate_decimal_cast_comparison(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    converter: &DefaultExpressionConverter,
) -> Option<TranslatedFilter> {
    let bin = expr_any(remapped).downcast_ref::<PhysicalBinaryExpr>()?;
    let (cast_side, op, lit_val) = if let Some(sv) = extract_physical_lit(bin.right()) {
        (bin.left(), *bin.op(), sv)
    } else {
        let sv = extract_physical_lit(bin.left())?;
        (bin.right(), flip_operator(*bin.op())?, sv)
    };

    if !matches!(
        op,
        Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
    ) {
        return None;
    }

    let (inner_expr, cast_dt) = if let Some(c) = expr_any(cast_side).downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        let c = expr_any(cast_side).downcast_ref::<TryCastExpr>()?;
        (c.expr(), c.cast_type())
    };

    let phys_col = expr_any(inner_expr).downcast_ref::<PhysicalColumn>()?;
    let col_idx = phys_col.index();
    let col_field = table_schema.fields().get(col_idx)?;
    let &DataType::Decimal128(col_p, col_s) = col_field.data_type() else {
        return None;
    };
    if !(1..=38).contains(&col_p) || !(0..=38).contains(&col_s) {
        return None;
    }
    let max_k = 10_i128.checked_pow(u32::from(col_p))?.saturating_sub(1);
    let min_k = -max_k;

    let (k_lo_opt, k_hi_opt): (Option<i128>, Option<i128>) = match (cast_dt, lit_val) {
        (DataType::Float64, ScalarValue::Float64(Some(v))) if v.is_finite() => {
            decimal_float_outer_bounds(
                step_f64_down(*v, 4),
                step_f64_up(*v, 4),
                col_s,
                min_k,
                max_k,
            )?
        }
        (DataType::Float32, ScalarValue::Float32(Some(v))) if v.is_finite() => {
            decimal_float_outer_bounds(
                f64::from(step_f32_down(*v, 4)),
                f64::from(step_f32_up(*v, 4)),
                col_s,
                min_k,
                max_k,
            )?
        }
        (&DataType::Decimal128(_, target_s), &ScalarValue::Decimal128(Some(v2), _, lit_s))
            if target_s == lit_s && target_s >= col_s && (target_s - col_s) <= 38 =>
        {
            let scale_diff = u32::try_from(i32::from(target_s) - i32::from(col_s)).ok()?;
            let mul = 10_i128.checked_pow(scale_diff)?;
            let lo = div_ceil_i128(v2, mul);
            let hi = div_floor_i128(v2, mul);
            (Some(lo), Some(hi))
        }
        _ => return None,
    };

    let col_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(col_field.name(), col_idx));
    let mk_dec_lit = |k: i128| -> Arc<dyn PhysicalExpr> {
        Arc::new(PhysicalLiteral::new(ScalarValue::Decimal128(
            Some(k),
            col_p,
            col_s,
        )))
    };

    let mut is_exact = false;
    let rewritten_phys: Arc<dyn PhysicalExpr> = match (cast_dt, lit_val) {
        (DataType::Float64, ScalarValue::Float64(Some(v)))
            if v.is_finite() && col_p <= 15 && col_s <= 22 =>
        {
            let pow10 = 10_f64.powi(i32::from(col_s));
            #[expect(clippy::cast_precision_loss)]
            let cast_f64 = |k: i128| -> f64 { (k as f64) / pow10 };
            let satisfies = |k: i128| -> bool {
                let lhs = cast_f64(k);
                match op {
                    Operator::Gt => lhs > *v,
                    Operator::GtEq => lhs >= *v,
                    Operator::Lt => lhs < *v,
                    Operator::LtEq => lhs <= *v,
                    Operator::Eq => lhs == *v,
                    _ => false,
                }
            };
            match op {
                Operator::Gt | Operator::GtEq => {
                    let mut k = k_lo_opt?;
                    for _ in 0..=8 {
                        if k > max_k || satisfies(k) {
                            break;
                        }
                        k += 1;
                    }
                    if k <= min_k || k > max_k {
                        return None;
                    }
                    is_exact = satisfies(k) && !satisfies(k - 1);
                    Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::GtEq,
                        mk_dec_lit(k),
                    ))
                }
                Operator::Lt | Operator::LtEq => {
                    let mut k = k_hi_opt?;
                    for _ in 0..=8 {
                        if k < min_k || satisfies(k) {
                            break;
                        }
                        k -= 1;
                    }
                    if k < min_k || k >= max_k {
                        return None;
                    }
                    is_exact = satisfies(k) && !satisfies(k + 1);
                    Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::LtEq,
                        mk_dec_lit(k),
                    ))
                }
                Operator::Eq => {
                    let lo = k_lo_opt?.max(min_k);
                    let hi = k_hi_opt?.min(max_k);
                    if lo > hi || (lo == min_k && hi == max_k) {
                        return None;
                    }
                    let exact_k = (hi - lo <= 16)
                        .then(|| {
                            let mut found = None;
                            for k in lo..=hi {
                                if satisfies(k) {
                                    if found.is_some() {
                                        return None;
                                    }
                                    found = Some(k);
                                }
                            }
                            found.filter(|&k| {
                                (k == min_k || !satisfies(k - 1))
                                    && (k == max_k || !satisfies(k + 1))
                            })
                        })
                        .flatten();
                    if let Some(k) = exact_k {
                        is_exact = true;
                        Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::Eq,
                            mk_dec_lit(k),
                        ))
                    } else if lo == hi {
                        Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::Eq,
                            mk_dec_lit(lo),
                        ))
                    } else {
                        let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                            Arc::clone(&col_expr),
                            Operator::GtEq,
                            mk_dec_lit(lo),
                        ));
                        let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::LtEq,
                            mk_dec_lit(hi),
                        ));
                        Arc::new(PhysicalBinaryExpr::new(ge, Operator::And, le))
                    }
                }
                _ => return None,
            }
        }
        _ => match op {
            Operator::Gt | Operator::GtEq => {
                let k_lo = k_lo_opt?;
                if k_lo <= min_k || k_lo > max_k {
                    return None;
                }
                Arc::new(PhysicalBinaryExpr::new(
                    col_expr,
                    Operator::GtEq,
                    mk_dec_lit(k_lo),
                ))
            }
            Operator::Lt | Operator::LtEq => {
                let k_hi = k_hi_opt?;
                if k_hi < min_k || k_hi >= max_k {
                    return None;
                }
                Arc::new(PhysicalBinaryExpr::new(
                    col_expr,
                    Operator::LtEq,
                    mk_dec_lit(k_hi),
                ))
            }
            Operator::Eq => {
                let (k_lo, k_hi) = (k_lo_opt?, k_hi_opt?);
                let lo_clamped = k_lo.max(min_k);
                let hi_clamped = k_hi.min(max_k);
                if lo_clamped > hi_clamped || (lo_clamped == min_k && hi_clamped == max_k) {
                    return None;
                }
                if lo_clamped == hi_clamped {
                    Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::Eq,
                        mk_dec_lit(lo_clamped),
                    ))
                } else {
                    let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                        Arc::clone(&col_expr),
                        Operator::GtEq,
                        mk_dec_lit(lo_clamped),
                    ));
                    let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::LtEq,
                        mk_dec_lit(hi_clamped),
                    ));
                    Arc::new(PhysicalBinaryExpr::new(ge, Operator::And, le))
                }
            }
            _ => return None,
        },
    };

    let vx_expr = converter
        .try_convert(&rewritten_phys, table_schema)
        .ok()??;
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    let pred = PushedPredicate::new(vx_expr, vec![FieldId(col_idx)]);
    Some(if is_exact {
        TranslatedFilter::Exact(pred)
    } else {
        TranslatedFilter::Inexact(pred)
    })
}

fn decimal_float_outer_bounds(
    v_lo: f64,
    v_hi: f64,
    col_s: i8,
    min_k: i128,
    max_k: i128,
) -> Option<(Option<i128>, Option<i128>)> {
    let pow10 = 10_f64.powi(i32::from(col_s));
    if !pow10.is_finite() {
        return None;
    }
    let raw_lo = step_f64_down(
        if v_lo >= 0.0 {
            v_lo * step_f64_down(pow10, 2)
        } else {
            v_lo * step_f64_up(pow10, 2)
        },
        2,
    );
    let raw_hi = step_f64_up(
        if v_hi >= 0.0 {
            v_hi * step_f64_up(pow10, 2)
        } else {
            v_hi * step_f64_down(pow10, 2)
        },
        2,
    );
    if !raw_lo.is_finite() || !raw_hi.is_finite() {
        return None;
    }

    #[expect(clippy::cast_precision_loss)]
    let (min_f, max_f) = (min_k as f64, max_k as f64);
    let lo_c = raw_lo.ceil();
    let hi_f = raw_hi.floor();
    #[expect(clippy::cast_possible_truncation)]
    let k_lo = if lo_c >= min_f && lo_c <= max_f && lo_c.abs() < (i128::MAX as f64) {
        Some(lo_c as i128)
    } else {
        None
    };
    #[expect(clippy::cast_possible_truncation)]
    let k_hi = if hi_f >= min_f && hi_f <= max_f && hi_f.abs() < (i128::MAX as f64) {
        Some(hi_f as i128)
    } else {
        None
    };
    Some((k_lo, k_hi))
}

#[inline]
const fn div_floor_i128(a: i128, b: i128) -> i128 {
    let d = a / b;
    let r = a % b;
    if r < 0 { d - 1 } else { d }
}

#[inline]
const fn div_ceil_i128(a: i128, b: i128) -> i128 {
    let d = a / b;
    let r = a % b;
    if r > 0 { d + 1 } else { d }
}

/// Rewrites `PhysicalColumn` indices in `expr` from `projection` (projected output positions)
/// to `table_schema` positions so `DynamicFilterPhysicalExpr` snapshots and pushed physical
/// expressions reference table [`FieldId`]s.
#[must_use]
pub fn remap_physical_expr_to_table(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut valid = true;
    let transformed = Arc::clone(expr)
        .transform_down(|node| {
            if let Some(col) = expr_any(&node).downcast_ref::<PhysicalColumn>() {
                let Some(&table_idx) = projection.get(col.index()) else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let Some(field) = table_schema.fields().get(table_idx) else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let remapped: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(field.name(), table_idx));
                return Ok(Transformed::yes(remapped));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    valid.then_some(transformed.data)
}

/// Whether evaluating `expr` can never fail, so the scan may evaluate it on rows the host would
/// skip (e.g. element filters hoisted ahead of an `UNNEST`, or advisory dynamic filters).
pub(crate) fn is_infallible(expr: &Expression) -> bool {
    expr.as_scalar()
        .is_none_or(|scalar_fn| scalar_fn.signature().is_infallible())
        && expr.children().iter().all(is_infallible)
}

/// Returns `true` iff `expr` contains a DataFusion runtime `DynamicFilterPhysicalExpr`.
#[must_use]
pub fn contains_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    DynamicFilterTracking::classify(expr).contains_dynamic_filter()
}

/// Returns `true` iff every top-level conjunct in `expr` is purely a DataFusion runtime
/// `DynamicFilterPhysicalExpr` (with zero residual static filter conjuncts).
#[must_use]
pub fn is_pure_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let conjuncts = split_physical_conjunction(expr);
    !conjuncts.is_empty()
        && conjuncts
            .into_iter()
            .all(|c| expr_any(c).is::<DynamicFilterPhysicalExpr>())
}

/// Extracts sorted, deduplicated table [`FieldId`]s referenced by `dynamic_exprs` (whose column
/// indices refer to `projection` into `table_schema`).
#[must_use]
pub fn extract_dynamic_field_ids(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
) -> Vec<FieldId> {
    let mut ids = Vec::new();
    for expr in dynamic_exprs {
        for col in collect_columns(expr) {
            if let Some(&table_idx) = projection.get(col.index())
                && table_idx < table_schema.fields().len()
            {
                ids.push(FieldId(table_idx));
            }
        }
    }
    ids.sort_unstable_by_key(|f| f.0);
    ids.dedup();
    ids
}

/// Snapshot of already-resolved runtime dynamic filter bounds available when lazy scan initialization runs.
#[derive(Clone, Debug, Default)]
pub(crate) struct OpenTimeDynamicPruning {
    pub predicates: Vec<PushedPredicate>,
    pub always_false: bool,
    pub has_unresolved: bool,
}

/// Extracts any already-populated bounds from `dynamic_exprs` at lazy `init_shared_state()` time
/// (after `HashJoinExec` has finished building its hash table and before the probe scan begins)
/// so RowGroups, `ColumnIndex` pages, and Vortex zones outside `[min, max]` are pruned upfront in 0 I/O.
#[must_use]
pub(crate) fn extract_open_time_dynamic_pruning(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    session: &VortexSession,
) -> OpenTimeDynamicPruning {
    extract_open_time_dynamic_pruning_opts(
        dynamic_exprs,
        projection,
        table_schema,
        file_int_bounds,
        session,
        true,
    )
}

/// Like [`extract_open_time_dynamic_pruning`], with `include_discrete_sets` controlling whether
/// `IN`-list (`PhysicalInListExpr`) conjuncts are included in open-time pruning or deferred to
/// `Worker` (`EvidenceSource::eval_index` + two-factor Bloom I/O ROI gate).
#[must_use]
pub(crate) fn extract_open_time_dynamic_pruning_opts(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    session: &VortexSession,
    include_discrete_sets: bool,
) -> OpenTimeDynamicPruning {
    let mut out = OpenTimeDynamicPruning::default();
    for expr in dynamic_exprs {
        if snapshot_generation(expr) == 0 {
            out.has_unresolved = true;
            continue;
        }
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(expr)) else {
            out.has_unresolved = true;
            continue;
        };
        if let Some(lit) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(lit.value(), ScalarValue::Boolean(Some(false) | None))
        {
            out.always_false = true;
            return out;
        }
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) {
                out.has_unresolved = true;
                continue;
            }
            if !include_discrete_sets && expr_any(conj).is::<PhysicalInListExpr>() {
                out.has_unresolved = true;
                continue;
            }
            if let Some(bin) = expr_any(conj).downcast_ref::<PhysicalBinaryExpr>() {
                if let (Some((col, _)), Some(sv)) = (
                    extract_physical_col(bin.left(), projection, table_schema),
                    extract_physical_lit(bin.right()),
                ) && is_tautological_int_bound(col, *bin.op(), sv, file_int_bounds)
                {
                    continue;
                }
                if let (Some(sv), Some((col, _))) = (
                    extract_physical_lit(bin.left()),
                    extract_physical_col(bin.right(), projection, table_schema),
                ) && let Some(flipped) = flip_operator(*bin.op())
                    && is_tautological_int_bound(col, flipped, sv, file_int_bounds)
                {
                    continue;
                }
            }
            match translate_physical_expr(conj, projection, table_schema, session) {
                TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) => {
                    if !out.predicates.contains(&pred) {
                        out.predicates.push(pred);
                    }
                }
                TranslatedFilter::Unsupported => {}
            }
        }
    }
    out
}

fn is_tautological_int_bound(
    col: FieldId,
    op: datafusion::logical_expr::Operator,
    sv: &ScalarValue,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
) -> bool {
    let Some(&(file_min, file_max)) = file_int_bounds.get(&col) else {
        return false;
    };
    let val = match sv {
        ScalarValue::Int8(Some(v)) => i64::from(*v),
        ScalarValue::Int16(Some(v)) => i64::from(*v),
        ScalarValue::Int32(Some(v)) => i64::from(*v),
        ScalarValue::Int64(Some(v)) | ScalarValue::Date64(Some(v)) => *v,
        ScalarValue::Date32(Some(v)) => i64::from(*v),
        _ => return false,
    };
    use datafusion::logical_expr::Operator;
    match op {
        Operator::GtEq => val <= file_min,
        Operator::Gt => val < file_min,
        Operator::LtEq => val >= file_max,
        Operator::Lt => val > file_max,
        _ => false,
    }
}

fn extract_physical_proj_idx(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    expr_any(expr)
        .downcast_ref::<PhysicalColumn>()
        .map(PhysicalColumn::index)
}

fn extract_physical_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &'a Schema,
) -> Option<(FieldId, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let &table_idx = projection.get(col.index())?;
        let field = table_schema.fields().get(table_idx)?;
        return Some((FieldId(table_idx), field.as_ref()));
    }
    if let Some(cast) = any.downcast_ref::<CastExpr>()
        && is_lossless_string_view_cast(cast.cast_type())
    {
        let (id, field) = extract_physical_col(cast.expr(), projection, table_schema)?;
        return matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
        .then_some((id, field));
    }
    if let Some(cast) = any.downcast_ref::<TryCastExpr>()
        && is_lossless_string_view_cast(cast.cast_type())
    {
        let (id, field) = extract_physical_col(cast.expr(), projection, table_schema)?;
        return matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
        .then_some((id, field));
    }
    None
}

fn extract_physical_lit(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    expr_any(expr)
        .downcast_ref::<PhysicalLiteral>()
        .map(PhysicalLiteral::value)
}

const fn is_lossless_string_view_cast(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

const fn flip_operator(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::NotEq => Some(Operator::NotEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

fn is_non_nullable_is_null(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> bool {
    let Some(is_null) = expr_any(expr).downcast_ref::<IsNullExpr>() else {
        return false;
    };
    extract_physical_col(is_null.arg(), projection, table_schema)
        .is_some_and(|(_, field)| !field.is_nullable())
}

fn unwrap_non_nullable_is_null_or(
    bin: &PhysicalBinaryExpr,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    if is_non_nullable_is_null(bin.left(), projection, table_schema) {
        return Some(Arc::clone(bin.right()));
    }
    if is_non_nullable_is_null(bin.right(), projection, table_schema) {
        return Some(Arc::clone(bin.left()));
    }
    None
}

fn extract_simple_col_cmp(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<(FieldId, usize, Operator, ScalarValue)> {
    let mut cur = Arc::clone(expr);
    while let Some(b) = expr_any(&cur).downcast_ref::<PhysicalBinaryExpr>() {
        if *b.op() != Operator::Or {
            break;
        }
        let Some(next) = unwrap_non_nullable_is_null_or(b, projection, table_schema) else {
            break;
        };
        cur = next;
    }
    let b = expr_any(&cur).downcast_ref::<PhysicalBinaryExpr>()?;
    if let (Some((col, _)), Some(proj_idx), Some(sv)) = (
        extract_physical_col(b.left(), projection, table_schema),
        extract_physical_proj_idx(b.left()),
        extract_physical_lit(b.right()),
    ) {
        return Some((col, proj_idx, *b.op(), sv.clone()));
    }
    if let (Some(sv), Some((col, _)), Some(proj_idx), Some(flipped)) = (
        extract_physical_lit(b.left()),
        extract_physical_col(b.right(), projection, table_schema),
        extract_physical_proj_idx(b.right()),
        flip_operator(*b.op()),
    ) {
        return Some((col, proj_idx, flipped, sv.clone()));
    }
    None
}

fn split_physical_disjunction<'a>(expr: &'a Arc<dyn PhysicalExpr>) -> Vec<&'a Arc<dyn PhysicalExpr>> {
    let mut out = Vec::new();
    let mut stack = vec![expr];
    while let Some(cur) = stack.pop() {
        if let Some(bin) = expr_any(cur).downcast_ref::<PhysicalBinaryExpr>()
            && *bin.op() == Operator::Or
        {
            stack.push(bin.right());
            stack.push(bin.left());
        } else {
            out.push(cur);
        }
    }
    out
}

fn extract_topk_lex_prefix_bound(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<(FieldId, usize, Operator, ScalarValue, bool)> {
    let disjuncts = split_physical_disjunction(expr);
    if disjuncts.len() < 2 {
        return None;
    }
    let mut bound: Option<(FieldId, usize, Operator, ScalarValue)> = None;
    for d in &disjuncts {
        if let Some((col, proj_idx, op, sv)) = extract_simple_col_cmp(d, projection, table_schema) {
            let relaxed_op = match op {
                Operator::Gt | Operator::GtEq => Operator::GtEq,
                Operator::Lt | Operator::LtEq => Operator::LtEq,
                _ => continue,
            };
            bound = Some((col, proj_idx, relaxed_op, sv));
            break;
        }
    }
    let (col, proj_idx, relaxed_op, sv) = bound?;
    let mut allows_null = false;
    let mut matched_eq = false;
    for d in &disjuncts {
        if let Some(is_null_expr) = expr_any(d).downcast_ref::<IsNullExpr>()
            && extract_physical_col(is_null_expr.arg(), projection, table_schema)
                .is_some_and(|(nc, _)| nc == col)
        {
            allows_null = true;
            continue;
        }
        if let Some((dc, _, dop, dsv)) = extract_simple_col_cmp(d, projection, table_schema)
            && dc == col
            && dsv == sv
            && matches!(dop, Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq)
        {
            continue;
        }
        let conj_parts = split_physical_conjunction(d);
        let has_eq = conj_parts.iter().any(|c| {
            extract_simple_col_cmp(c, projection, table_schema).is_some_and(|(rc, _, rop, rsv)| {
                rc == col && rop == Operator::Eq && rsv == sv
            })
        });
        if has_eq {
            matched_eq = true;
        } else {
            return None;
        }
    }
    (matched_eq || allows_null).then_some((col, proj_idx, relaxed_op, sv, allows_null))
}

#[derive(Clone)]
struct OpaquePhysicalFilterOpts {
    /// Remapped `PhysicalExpr` whose `Column` indices point directly into `0..eval_schema.fields().len()`.
    expr: Arc<dyn PhysicalExpr>,
    /// Compact precomputed schema containing ONLY the `0..k` referenced columns (marked nullable).
    eval_schema: SchemaRef,
    /// Original `PhysicalExpr` retained alive for ABA-safe `Arc::ptr_eq` / `Hash` identity.
    orig_expr: Arc<dyn PhysicalExpr>,
    input_proj_indices: Arc<[usize]>,
}

impl fmt::Debug for OpaquePhysicalFilterOpts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpaquePhysicalFilterOpts")
            .field("expr", &format_args!("{}", self.expr))
            .field("input_proj_indices", &self.input_proj_indices)
            .finish()
    }
}

impl fmt::Display for OpaquePhysicalFilterOpts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expr, f)
    }
}

impl PartialEq for OpaquePhysicalFilterOpts {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.orig_expr, &other.orig_expr)
            && self.input_proj_indices == other.input_proj_indices
    }
}

impl Eq for OpaquePhysicalFilterOpts {}

impl Hash for OpaquePhysicalFilterOpts {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.orig_expr) as *const () as usize).hash(state);
        self.input_proj_indices.hash(state);
    }
}

fn build_opaque_filter_opts(
    conj: &Arc<dyn PhysicalExpr>,
    eval_schema: &SchemaRef,
    input_proj_indices: &Arc<[usize]>,
) -> Option<OpaquePhysicalFilterOpts> {
    let mut valid = true;
    let remapped = Arc::clone(conj)
        .transform_down(|node| {
            if let Some(col) = expr_any(&node).downcast_ref::<PhysicalColumn>() {
                let Some(compact_idx) = input_proj_indices.iter().position(|&p| p == col.index())
                else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let new_col: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(col.name(), compact_idx));
                return Ok(Transformed::yes(new_col));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    valid.then(|| OpaquePhysicalFilterOpts {
        expr: remapped.data,
        eval_schema: Arc::clone(eval_schema),
        orig_expr: Arc::clone(conj),
        input_proj_indices: Arc::clone(input_proj_indices),
    })
}

#[derive(Clone, Debug)]
struct DataFusionOpaqueFilterFn;

impl ScalarFnVTable for DataFusionOpaqueFilterFn {
    type Options = OpaquePhysicalFilterOpts;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.df.opaque_physical_filter");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("DataFusionOpaqueFilterFn is an in-memory host function")
    }

    fn arity(&self, options: &Self::Options) -> Arity {
        Arity::Exact(options.eval_schema.fields().len())
    }

    fn child_name(&self, _options: &Self::Options, child_idx: usize) -> ChildName {
        ChildName::from(Arc::<str>::from(format!("col_{child_idx}")))
    }

    fn return_dtype(&self, _options: &Self::Options, _arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(Nullability::Nullable))
    }

    fn supports(&self, _supports: SupportsFn<'_>, options: &Self::Options, args: &[DType]) -> bool {
        args.len() == options.eval_schema.fields().len()
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        let fields = options.eval_schema.fields();
        let mut columns: Vec<arrow_array::ArrayRef> = Vec::with_capacity(fields.len());
        for (arg_idx, target_field) in fields.iter().enumerate() {
            let vx_arr = args.get(arg_idx)?;
            columns.push(vx_arr.execute_arrow(Some(target_field.as_ref()), ctx)?);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&options.eval_schema),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(len)),
        )
        .map_err(|e| vortex_err!("opaque filter RecordBatch build failed: {e}"))?;
        let val = options
            .expr
            .evaluate(&batch)
            .map_err(|e| vortex_err!("opaque filter eval failed: {e}"))?;
        let bool_arr = match val {
            ColumnarValue::Array(a) => a,
            ColumnarValue::Scalar(s) => s
                .to_array_of_size(len)
                .map_err(|e| vortex_err!("opaque filter scalar expand failed: {e}"))?,
        };
        let b = bool_arr
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| vortex_err!("opaque filter returned non-boolean array"))?;
        let vals = BitBuffer::from(b.values().clone());
        let validity = match b.nulls() {
            Some(nb) if nb.null_count() > 0 => Validity::from(BitBuffer::from(nb.inner().clone())),
            _ => Validity::AllValid,
        };
        Ok(BoolArray::new(vals, validity).into_array())
    }
}

struct ScandalDynamicFilterSource {
    expression: Arc<dyn PhysicalExpr>,
    projection: Arc<[usize]>,
    table_schema: SchemaRef,
    /// Schema of the `0..cols.len()` remapped columns passed to opaque DF evaluation.
    opaque_eval_schema: SchemaRef,
    /// Table [`FieldId`]s passed as inputs (`input_0`, `input_1`, ...).
    cols: Arc<[FieldId]>,
    /// Projected schema index corresponding to each entry in `cols`.
    input_proj_indices: Arc<[usize]>,
    session: VortexSession,
    /// When a companion 1-column `PrefixGuard` is also pushed for the same TopK filter, throttle
    /// full multi-column proof recompilation so tie-breaker bumps do not thrash `Optimizer::optimize`.
    has_companion_prefix: bool,
    cached: parking_lot::RwLock<(u64, Vec<(DType, BoundExpression)>)>,
}

impl fmt::Debug for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expression, f)
    }
}

impl fmt::Display for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expression, f)
    }
}

impl DynamicExpressionSource for ScandalDynamicFilterSource {
    fn generation(&self) -> u64 {
        let raw = snapshot_generation(&self.expression);
        if !self.has_companion_prefix || raw <= 1 {
            raw
        } else {
            1 + (raw / 64)
        }
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let cur_gen = self.generation();
        {
            let guard = self.cached.read();
            if guard.0 == cur_gen
                && let Some((_, expr)) = guard.1.iter().find(|(dt, _)| dt == scope)
            {
                return Ok(expr.clone());
            }
        }
        let store_cache = |bound: BoundExpression| -> VortexResult<BoundExpression> {
            let mut guard = self.cached.write();
            if guard.0 != cur_gen {
                guard.0 = cur_gen;
                guard.1.clear();
            }
            if !guard.1.iter().any(|(dt, _)| dt == scope) {
                guard.1.push((scope.clone(), bound.clone()));
            }
            Ok(bound)
        };
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(&self.expression)) else {
            return store_cache(lit(true).bind(scope)?);
        };
        if let Some(l) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(l.value(), ScalarValue::Boolean(Some(false) | None))
        {
            return store_cache(lit(false).bind(scope)?);
        }

        let mut scope_override_schema: Option<Schema> = None;
        if let Some(sf) = scope.as_struct_fields_opt() {
            let mut need_override = false;
            let mut override_fields: Vec<Arc<Field>> = self.table_schema.fields().to_vec();
            for (slot_idx, &col_id) in self.cols.iter().enumerate() {
                if let (Some(actual_dt), Some(orig_f)) =
                    (sf.field_by_index(slot_idx), override_fields.get(col_id.0))
                    && matches!(actual_dt, DType::Binary(_))
                    && matches!(orig_f.data_type(), DataType::FixedSizeBinary(_))
                {
                    override_fields[col_id.0] = Arc::new(Field::new(
                        orig_f.name(),
                        DataType::Binary,
                        orig_f.is_nullable(),
                    ));
                    need_override = true;
                }
            }
            if need_override {
                scope_override_schema = Some(Schema::new_with_metadata(
                    override_fields,
                    self.table_schema.metadata().clone(),
                ));
            }
        }
        let eff_table_schema: &Schema = scope_override_schema
            .as_ref()
            .unwrap_or_else(|| self.table_schema.as_ref());

        let mut parts: Vec<Expression> = Vec::new();
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) {
                continue;
            }
            if let Some(l) = expr_any(conj).downcast_ref::<PhysicalLiteral>() {
                match l.value() {
                    ScalarValue::Boolean(Some(true)) => continue,
                    ScalarValue::Boolean(Some(false) | None) => {
                        return store_cache(lit(false).bind(scope)?);
                    }
                    _ => {}
                }
            }
            match translate_physical_expr(conj, &self.projection, eff_table_schema, &self.session) {
                TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) => {
                    parts.push(pred.expr().clone());
                    continue;
                }
                TranslatedFilter::Unsupported => {}
            }
            if let Some((col, proj_idx, relaxed_op, sv, allows_null)) =
                extract_topk_lex_prefix_bound(
                    conj,
                    &self.projection,
                    self.table_schema.as_ref(),
                )
            {
                let col_name = self.table_schema.field(col.0).name();
                let col_expr: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(col_name, proj_idx));
                let cmp_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    Arc::clone(&col_expr),
                    relaxed_op,
                    Arc::new(PhysicalLiteral::new(sv)),
                ));
                let synthetic: Arc<dyn PhysicalExpr> = if allows_null {
                    Arc::new(PhysicalBinaryExpr::new(
                        Arc::new(IsNullExpr::new(col_expr)),
                        Operator::Or,
                        cmp_expr,
                    ))
                } else {
                    cmp_expr
                };
                if let TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) =
                    translate_physical_expr(
                        &synthetic,
                        &self.projection,
                        self.table_schema.as_ref(),
                        &self.session,
                    )
                {
                    parts.push(pred.expr().clone());
                    continue;
                }
            }

            if !self.input_proj_indices.is_empty()
                && let Some(opts) = build_opaque_filter_opts(
                    conj,
                    &self.opaque_eval_schema,
                    &self.input_proj_indices,
                )
            {
                let fn_children: Vec<Expression> = self
                    .cols
                    .iter()
                    .map(|c| get_item(self.table_schema.field(c.0).name().as_str(), root()))
                    .collect();
                parts.push(DataFusionOpaqueFilterFn.new_expr(opts, fn_children));
            }
        }

        let expr = if parts.is_empty() {
            lit(true)
        } else {
            let mut combined = and_collect(parts).unwrap_or_else(|| lit(true));
            for (idx, c) in self.cols.iter().enumerate() {
                let col_expr = get_item(self.table_schema.field(c.0).name().as_str(), root());
                let input_expr = get_item(input_field_name(idx), root());
                combined = replace_expr(combined, &col_expr, input_expr);
            }
            combined
        };
        let bound = find_between(expr.bind(scope)?)?;
        store_cache(bound)
    }
}

/// Bridges a DataFusion runtime [`DynamicFilterPhysicalExpr`] into a Vortex `dynamic_expression`
/// [`PushedPredicate`] supporting live zone pruning (TopK / HashJoin bounds) and row-level
/// evaluation (including opaque `HashTableLookupExpr` runtime probes).
#[must_use]
pub(crate) fn convert_dynamic_filter_to_vortex_with_prefix_flag(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    session: &VortexSession,
    has_companion_prefix: bool,
) -> Option<PushedPredicate> {
    convert_dynamic_filter_to_vortex_inner(
        dyn_expr,
        projection,
        table_schema,
        projected_schema,
        session,
        has_companion_prefix,
    )
}

fn convert_dynamic_filter_to_vortex_inner(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    session: &VortexSession,
    has_companion_prefix: bool,
) -> Option<PushedPredicate> {
    let cols = extract_dynamic_field_ids(
        std::slice::from_ref(dyn_expr),
        projection,
        table_schema.as_ref(),
    );
    if cols.is_empty() {
        return None;
    }
    let mut input_proj_indices = Vec::with_capacity(cols.len());
    let mut compact_fields = Vec::with_capacity(cols.len());
    for c in &cols {
        let proj_idx = projection.iter().position(|&p| p == c.0)?;
        let orig_field = projected_schema.fields().get(proj_idx)?;
        compact_fields.push(Arc::new(orig_field.as_ref().clone().with_nullable(true)));
        input_proj_indices.push(proj_idx);
    }
    let opaque_eval_schema = Arc::new(Schema::new(compact_fields));
    let inputs: Vec<Expression> = cols
        .iter()
        .map(|c| get_item(table_schema.field(c.0).name().as_str(), root()))
        .collect();
    let source = ScandalDynamicFilterSource {
        expression: Arc::clone(dyn_expr),
        projection: Arc::from(projection),
        table_schema: Arc::clone(table_schema),
        opaque_eval_schema,
        cols: Arc::from(cols.as_slice()),
        input_proj_indices: Arc::from(input_proj_indices.as_slice()),
        session: session.clone(),
        has_companion_prefix,
        cached: parking_lot::RwLock::new((u64::MAX, Vec::new())),
    };
    let vx_expr = dynamic_expression(Arc::new(source), inputs);
    Some(PushedPredicate::new(vx_expr, cols))
}

#[derive(PartialEq, Eq)]
enum PrefixBoundSig {
    True,
    False,
    Bounds(Vec<(Operator, ScalarValue, bool)>),
}

struct PrefixFilterState {
    last_raw_gen: u64,
    effective_gen: u64,
    sig: PrefixBoundSig,
    cached_expr: Expression,
    bound_cache: Vec<(DType, BoundExpression)>,
}

struct ScandalDynamicPrefixFilterSource {
    expression: Arc<dyn PhysicalExpr>,
    projection: Arc<[usize]>,
    table_schema: SchemaRef,
    lead_col: FieldId,
    session: VortexSession,
    state: parking_lot::RwLock<PrefixFilterState>,
}

impl fmt::Debug for ScandalDynamicPrefixFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PrefixGuard({} -> {})",
            self.table_schema.field(self.lead_col.0).name(),
            self.expression
        )
    }
}

impl fmt::Display for ScandalDynamicPrefixFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl ScandalDynamicPrefixFilterSource {
    fn refresh_if_needed(&self) -> u64 {
        let raw_gen = snapshot_generation(&self.expression);
        {
            let guard = self.state.read();
            if guard.last_raw_gen == raw_gen {
                return guard.effective_gen;
            }
        }
        let mut guard = self.state.write();
        if guard.last_raw_gen == raw_gen {
            return guard.effective_gen;
        }
        guard.last_raw_gen = raw_gen;

        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(&self.expression)) else {
            if guard.sig != PrefixBoundSig::True {
                guard.sig = PrefixBoundSig::True;
                guard.cached_expr = lit(true);
                guard.effective_gen = guard.effective_gen.wrapping_add(1);
                guard.bound_cache.clear();
            }
            return guard.effective_gen;
        };
        if let Some(l) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(l.value(), ScalarValue::Boolean(Some(false) | None))
        {
            if guard.sig != PrefixBoundSig::False {
                guard.sig = PrefixBoundSig::False;
                guard.cached_expr = lit(false);
                guard.effective_gen = guard.effective_gen.wrapping_add(1);
                guard.bound_cache.clear();
            }
            return guard.effective_gen;
        }
        let mut sig_bounds: Vec<(Operator, ScalarValue, bool)> = Vec::new();
        let mut parts: Vec<Expression> = Vec::new();
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) {
                continue;
            }
            if let Some(l) = expr_any(conj).downcast_ref::<PhysicalLiteral>() {
                match l.value() {
                    ScalarValue::Boolean(Some(true)) => continue,
                    ScalarValue::Boolean(Some(false) | None) => {
                        if guard.sig != PrefixBoundSig::False {
                            guard.sig = PrefixBoundSig::False;
                            guard.cached_expr = lit(false);
                            guard.effective_gen = guard.effective_gen.wrapping_add(1);
                            guard.bound_cache.clear();
                        }
                        return guard.effective_gen;
                    }
                    _ => {}
                }
            }
            if let Some((col, proj_idx, relaxed_op, sv, allows_null)) =
                extract_topk_lex_prefix_bound(conj, &self.projection, self.table_schema.as_ref())
                && col == self.lead_col
            {
                sig_bounds.push((relaxed_op, sv.clone(), allows_null));
                let col_name = self.table_schema.field(col.0).name();
                let col_expr: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(col_name, proj_idx));
                let cmp_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    Arc::clone(&col_expr),
                    relaxed_op,
                    Arc::new(PhysicalLiteral::new(sv)),
                ));
                let synthetic: Arc<dyn PhysicalExpr> = if allows_null {
                    Arc::new(PhysicalBinaryExpr::new(
                        Arc::new(IsNullExpr::new(col_expr)),
                        Operator::Or,
                        cmp_expr,
                    ))
                } else {
                    cmp_expr
                };
                if let TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) =
                    translate_physical_expr(
                        &synthetic,
                        &self.projection,
                        self.table_schema.as_ref(),
                        &self.session,
                    )
                {
                    parts.push(pred.expr().clone());
                }
            }
        }
        let new_sig = if parts.is_empty() {
            PrefixBoundSig::True
        } else {
            PrefixBoundSig::Bounds(sig_bounds)
        };
        if guard.sig == new_sig {
            return guard.effective_gen;
        }
        let expr = if parts.is_empty() {
            lit(true)
        } else {
            let combined = and_collect(parts).unwrap_or_else(|| lit(true));
            let col_expr =
                get_item(self.table_schema.field(self.lead_col.0).name().as_str(), root());
            let input_expr = get_item(input_field_name(0), root());
            replace_expr(combined, &col_expr, input_expr)
        };
        guard.sig = new_sig;
        guard.cached_expr = expr;
        guard.effective_gen = guard.effective_gen.wrapping_add(1);
        guard.bound_cache.clear();
        guard.effective_gen
    }
}

impl DynamicExpressionSource for ScandalDynamicPrefixFilterSource {
    fn generation(&self) -> u64 {
        self.refresh_if_needed()
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let _ = self.refresh_if_needed();
        {
            let guard = self.state.read();
            if let Some((_, bound)) = guard.bound_cache.iter().find(|(dt, _)| dt == scope) {
                return Ok(bound.clone());
            }
        }
        let expr = self.state.read().cached_expr.clone();
        let bound = find_between(expr.bind(scope)?)?;
        let mut guard = self.state.write();
        if !guard.bound_cache.iter().any(|(dt, _)| dt == scope) {
            guard.bound_cache.push((scope.clone(), bound.clone()));
        }
        Ok(bound)
    }
}

/// Emits a 1-column implied leading-key dynamic guard (`lead_col >= X` or `lead_col IS NULL OR ...`)
/// for multi-column TopK dynamic filters so `Scandal` can prune chunks and skip expensive string
/// tie-breaker/text-search columns using ONLY the leading sort column.
#[must_use]
pub(crate) fn convert_dynamic_filter_prefix_to_vortex(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &SchemaRef,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    let cols = extract_dynamic_field_ids(
        std::slice::from_ref(dyn_expr),
        projection,
        table_schema.as_ref(),
    );
    if cols.len() <= 1 {
        return None;
    }
    let mut lead_col: Option<FieldId> = None;
    for child in dyn_expr.children() {
        if let Some((c, _)) = extract_physical_col(child, projection, table_schema.as_ref()) {
            lead_col = Some(c);
            break;
        }
    }
    let lead_col = lead_col?;
    let input = get_item(table_schema.field(lead_col.0).name().as_str(), root());
    let source = ScandalDynamicPrefixFilterSource {
        expression: Arc::clone(dyn_expr),
        projection: Arc::from(projection),
        table_schema: Arc::clone(table_schema),
        lead_col,
        session: session.clone(),
        state: parking_lot::RwLock::new(PrefixFilterState {
            last_raw_gen: u64::MAX,
            effective_gen: 0,
            sig: PrefixBoundSig::True,
            cached_expr: lit(true),
            bound_cache: Vec::new(),
        }),
    };
    let vx_expr = dynamic_expression(Arc::new(source), vec![input]);
    Some(PushedPredicate::new(vx_expr, vec![lead_col]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::{ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
    use datafusion::physical_expr::ScalarFunctionExpr;
    use vortex::VortexSessionDefault;
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::arrays::{BoolArray, StructArray};
    use vortex_array::builders::DecimalBuilder;
    use vortex_array::dtype::{DecimalDType, FieldNames, Nullability, PType};
    use vortex_array::validity::Validity;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::BufferAllocatorRef;
    use vortex_expr::ArrayExprExt;
    use vortex_functions::expr::variant_get;
    use vortex_functions::variant_get::{VariantPath, VariantPathElement};

    fn eval_decimal4_2_filter(
        pred: &PushedPredicate,
        schema: &Schema,
        session: &VortexSession,
        values: &[i16],
    ) -> VortexResult<Vec<bool>> {
        let root_dt = session.arrow().from_arrow_schema(schema)?;
        let bound = pred.bind(&root_dt)?;
        let dec_dt = DecimalDType::try_new(4, 2)?;
        let mut builder = DecimalBuilder::with_capacity_in(
            values.len(),
            dec_dt,
            Nullability::NonNullable,
            BufferAllocatorRef::static_ref(),
        );
        for &v in values {
            builder.append_value(v);
        }
        let col_arr = builder.finish_into_decimal().into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["d"]),
            vec![col_arr],
            values.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let mut ctx = session.create_execution_ctx();
        let mask = batch
            .apply_bound(&bound)?
            .execute::<BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        Ok((0..values.len()).map(|i| mask.value(i)).collect())
    }

    #[test]
    fn decimal_cast_comparison_pushdown_edge_cases() -> VortexResult<()> {
        let session = VortexSession::default();
        let schema = Schema::new(vec![Field::new("d", DataType::Decimal128(4, 2), false)]);
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("d", 0));
        let proj = [0_usize];

        let mk_cast_cmp = |cast_dt: DataType, op: Operator, sv: ScalarValue| {
            let cast: Arc<dyn PhysicalExpr> =
                Arc::new(CastExpr::new(Arc::clone(&col_expr), cast_dt, None));
            let lit: Arc<dyn PhysicalExpr> = Arc::new(PhysicalLiteral::new(sv));
            Arc::new(PhysicalBinaryExpr::new(cast, op, lit)) as Arc<dyn PhysicalExpr>
        };

        // 1. NaN and ±inf are rejected.
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let e = mk_cast_cmp(
                DataType::Float64,
                Operator::GtEq,
                ScalarValue::Float64(Some(bad)),
            );
            assert_eq!(
                translate_physical_expr(&e, &proj, &schema, &session),
                TranslatedFilter::Unsupported
            );
        }

        // 2. NotEq is rejected.
        let neq = mk_cast_cmp(
            DataType::Float64,
            Operator::NotEq,
            ScalarValue::Float64(Some(0.06)),
        );
        assert_eq!(
            translate_physical_expr(&neq, &proj, &schema, &session),
            TranslatedFilter::Unsupported
        );

        // 3. Halfway non-representable equality (`= 0.065` on scale 2: `k_lo=7 > k_hi=6`) is rejected.
        let halfway_eq = mk_cast_cmp(
            DataType::Float64,
            Operator::Eq,
            ScalarValue::Float64(Some(0.065)),
        );
        assert_eq!(
            translate_physical_expr(&halfway_eq, &proj, &schema, &session),
            TranslatedFilter::Unsupported
        );

        // 4. Negative decimal `CAST(d AS Float64) <= -0.06`: `-0.07` & `-0.06` match, `-0.05` & `0.06` falsify.
        let neg_le = mk_cast_cmp(
            DataType::Float64,
            Operator::LtEq,
            ScalarValue::Float64(Some(-0.06)),
        );
        let TranslatedFilter::Exact(neg_pred) =
            translate_physical_expr(&neg_le, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Exact pushdown for negative Float64 cast");
        };
        assert_eq!(
            eval_decimal4_2_filter(&neg_pred, &schema, &session, &[-7, -6, -5, 0, 6])?,
            vec![true, true, false, false, false]
        );

        // 5. Float32 cast `CAST(d AS Float32) >= 0.06_f32`: `0.05` falsifies, `0.06` & `0.07` match.
        let f32_ge = mk_cast_cmp(
            DataType::Float32,
            Operator::GtEq,
            ScalarValue::Float32(Some(0.06_f32)),
        );
        let TranslatedFilter::Inexact(f32_pred) =
            translate_physical_expr(&f32_ge, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Inexact pushdown for Float32 cast");
        };
        assert_eq!(
            eval_decimal4_2_filter(&f32_pred, &schema, &session, &[5, 6, 7])?,
            vec![false, true, true]
        );

        // 6. Decimal128 scale widening `CAST(d AS Decimal128(15, 4)) >= 0.0625` (`625` -> `k >= 7`).
        let dec_wide = mk_cast_cmp(
            DataType::Decimal128(15, 4),
            Operator::GtEq,
            ScalarValue::Decimal128(Some(625), 15, 4),
        );
        let TranslatedFilter::Inexact(wide_pred) =
            translate_physical_expr(&dec_wide, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Inexact pushdown for Decimal128 scale widening");
        };
        assert_eq!(
            eval_decimal4_2_filter(&wide_pred, &schema, &session, &[6, 7, 8])?,
            vec![false, true, true]
        );

        Ok(())
    }

    #[test]
    fn decimal_cast_float64_exact_and_inexact_verification() -> VortexResult<()> {
        let session = VortexSession::default();
        let schema_15 = Arc::new(Schema::new(vec![Field::new(
            "l_discount",
            DataType::Decimal128(15, 2),
            false,
        )]));
        let proj = vec![0];
        let mk_cmp = |op: Operator, val: f64| -> Arc<dyn PhysicalExpr> {
            let col: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("l_discount", 0));
            let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(col, DataType::Float64, None));
            let lit: Arc<dyn PhysicalExpr> =
                Arc::new(PhysicalLiteral::new(ScalarValue::Float64(Some(val))));
            Arc::new(PhysicalBinaryExpr::new(cast, op, lit))
        };

        for (op, val) in [
            (Operator::GtEq, 0.05),
            (Operator::LtEq, 0.07),
            (Operator::Eq, 0.06),
        ] {
            let expr = mk_cmp(op, val);
            assert!(
                matches!(
                    translate_physical_expr(&expr, &proj, &schema_15, &session),
                    TranslatedFilter::Exact(_)
                ),
                "expected Exact for Decimal128(15, 2) {op} {val}"
            );
        }

        // High-precision Decimal128(38, 2) near 1e20 exceeds f64 exact integer range (p > 15).
        let schema_38 = Arc::new(Schema::new(vec![Field::new(
            "d_hi",
            DataType::Decimal128(38, 2),
            false,
        )]));
        let col_38: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("d_hi", 0));
        let cast_38: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(col_38, DataType::Float64, None));
        let lit_38: Arc<dyn PhysicalExpr> =
            Arc::new(PhysicalLiteral::new(ScalarValue::Float64(Some(1e20))));
        let expr_38: Arc<dyn PhysicalExpr> =
            Arc::new(PhysicalBinaryExpr::new(cast_38, Operator::GtEq, lit_38));
        assert!(matches!(
            translate_physical_expr(&expr_38, &proj, &schema_38, &session),
            TranslatedFilter::Inexact(_)
        ));
        Ok(())
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestVariantGetUdf {
        name: &'static str,
        signature: Signature,
        return_type: DataType,
    }

    impl ScalarUDFImpl for TestVariantGetUdf {
        fn name(&self) -> &str {
            self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
            Ok(self.return_type.clone())
        }

        fn invoke_with_args(
            &self,
            _args: ScalarFunctionArgs,
        ) -> datafusion::common::Result<ColumnarValue> {
            Err(datafusion::common::DataFusionError::Internal(format!(
                "test UDF {} should not be invoked during translation",
                self.name
            )))
        }
    }

    #[test]
    fn try_variant_get_translates_to_native_and_strict_variant_get_stays_unsupported()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = crate::default_scandal_session();
        let variant_field = session
            .arrow()
            .to_arrow_field("data", &DType::Variant(Nullability::NonNullable))?;
        let schema = Schema::new(vec![variant_field]);
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("data", 0));
        let proj = [0_usize];

        let mk_udf = |name: &'static str,
                      path: &str,
                      hint: Option<&str>,
                      ret_dt: DataType|
         -> Result<Arc<dyn PhysicalExpr>, Box<dyn std::error::Error>> {
            let mut args: Vec<Arc<dyn PhysicalExpr>> = vec![
                Arc::clone(&col_expr),
                Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(
                    path.to_string(),
                )))),
            ];
            if let Some(h) = hint {
                args.push(Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(
                    h.to_string(),
                )))));
            }
            let udf = TestVariantGetUdf {
                name,
                signature: Signature::any(args.len(), Volatility::Immutable),
                return_type: ret_dt,
            };
            Ok(Arc::new(ScalarFunctionExpr::try_new(
                Arc::new(ScalarUDF::from(udf)),
                args,
                &schema,
                Arc::new(ConfigOptions::new()),
            )?))
        };

        // 1. 3-arg `try_variant_get(data, '$.commit.collection', 'VARCHAR') = 'posts'` -> Exact native `variant_get`.
        let vg3 = mk_udf(
            "try_variant_get",
            "$.commit.collection",
            Some("VARCHAR"),
            DataType::Utf8View,
        )?;
        let eq_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
            vg3,
            Operator::Eq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8View(Some(
                "posts".to_string(),
            )))),
        ));
        let TranslatedFilter::Exact(pred3) =
            translate_physical_expr(&eq_expr, &proj, &schema, &session)
        else {
            return Err("expected Exact translation for 3-arg try_variant_get".into());
        };
        assert_eq!(pred3.referenced_cols(), &[FieldId(0)]);
        let expected_vg3 = vortex_expr::eq(
            variant_get(
                get_item("data", root()),
                VariantPath::new([
                    VariantPathElement::field("commit"),
                    VariantPathElement::field("collection"),
                ]),
                Some(DType::Utf8(Nullability::Nullable)),
            ),
            lit("posts"),
        );
        assert_eq!(pred3.expr(), &expected_vg3);

        // 2. 2-arg rewritten `try_variant_get(data, '$.lat') >= 100` -> Exact native `variant_get`.
        let vg2 = mk_udf("try_variant_get", "$.lat", None, DataType::Int64)?;
        let ge_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
            vg2,
            Operator::GtEq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(100)))),
        ));
        let TranslatedFilter::Exact(pred2) =
            translate_physical_expr(&ge_expr, &proj, &schema, &session)
        else {
            return Err("expected Exact translation for 2-arg try_variant_get".into());
        };
        assert_eq!(pred2.referenced_cols(), &[FieldId(0)]);
        let expected_vg2 = vortex_expr::gt_eq(
            variant_get(
                get_item("data", root()),
                VariantPath::field("lat"),
                Some(DType::Primitive(PType::I64, Nullability::Nullable)),
            ),
            lit(100_i64),
        );
        assert_eq!(pred2.expr(), &expected_vg2);

        // 3. Strict `variant_get(data, '$.lat', 'BIGINT') >= 100` stays in DataFusion (Unsupported).
        let strict_vg = mk_udf("variant_get", "$.lat", Some("BIGINT"), DataType::Int64)?;
        let strict_ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
            strict_vg,
            Operator::GtEq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(100)))),
        ));
        assert_eq!(
            translate_physical_expr(&strict_ge, &proj, &schema, &session),
            TranslatedFilter::Unsupported
        );

        Ok(())
    }
}
