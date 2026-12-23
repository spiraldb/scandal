//! Lossless string/binary cast unwrapping and `SUBSTRING(col, 1, k) = lit / IN (...)`
//! exact UTF-8 prefix range rewriting for filter pushdown.

use std::fmt;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    InListExpr as PhysicalInListExpr, IsNotNullExpr, IsNullExpr, LikeExpr,
    Literal as PhysicalLiteral, TryCastExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use scandal::plan::{
    Arity, ChildName, ExecutionArgs, FieldOrdinal, ScalarFnExprExt, ScalarFnId, ScalarFnVTable,
};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{BoolArray, Constant, ConstantArray, Dict, DictArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_expr::{Expression, and, compare_with_mode, get_item, lit, or_collect, root};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use super::{
    PushedPredicate, TranslatedFilter, expr_any, extract_physical_lit, is_lossless_binary_cast,
    is_lossless_string_view_cast,
};

fn is_lossless_cast_pair(src: &DataType, dst: &DataType) -> bool {
    (is_lossless_string_view_cast(src) && is_lossless_string_view_cast(dst))
        || (is_lossless_binary_cast(src) && is_lossless_binary_cast(dst))
}

fn unwrap_lossless_cast_node(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut cur = Arc::clone(expr);
    let mut changed = false;
    loop {
        let any = expr_any(&cur);
        let (inner, target_dt) = if let Some(c) = any.downcast_ref::<CastExpr>() {
            (c.expr(), c.cast_type())
        } else if let Some(c) = any.downcast_ref::<TryCastExpr>() {
            (c.expr(), c.cast_type())
        } else {
            break;
        };
        let Ok(src_dt) = inner.data_type(table_schema) else {
            break;
        };
        if !is_lossless_cast_pair(&src_dt, target_dt) {
            break;
        }
        cur = Arc::clone(inner);
        changed = true;
    }
    changed.then_some(cur)
}

fn coerce_string_or_binary_literal(sv: &ScalarValue, target: &DataType) -> Option<ScalarValue> {
    match (sv, target) {
        (
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v),
            DataType::Utf8,
        ) => Some(ScalarValue::Utf8(v.clone())),
        (
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v),
            DataType::LargeUtf8,
        ) => Some(ScalarValue::LargeUtf8(v.clone())),
        (
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v),
            DataType::Utf8View,
        ) => Some(ScalarValue::Utf8View(v.clone())),
        (
            ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v),
            DataType::Binary,
        ) => Some(ScalarValue::Binary(v.clone())),
        (
            ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v),
            DataType::LargeBinary,
        ) => Some(ScalarValue::LargeBinary(v.clone())),
        (
            ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v),
            DataType::BinaryView,
        ) => Some(ScalarValue::BinaryView(v.clone())),
        _ => None,
    }
}

/// Strips lossless `Utf8`/`LargeUtf8`/`Utf8View` and `Binary`/`LargeBinary`/`BinaryView`
/// `CastExpr` / `TryCastExpr` wrappers inside filter comparisons, `LIKE`, and `IS [NOT] NULL`
/// predicates, re-aligning sibling string/binary literals to the unwrapped column's Arrow type so
/// Vortex sees direct column references for zone pruning and Bloom probing.
pub(super) fn unwrap_lossless_string_binary_casts(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
) -> Arc<dyn PhysicalExpr> {
    let Ok(transformed) = Arc::clone(expr).transform_up(|node| {
        let any = expr_any(&node);
        if let Some(bin) = any.downcast_ref::<PhysicalBinaryExpr>()
            && matches!(
                bin.op(),
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            )
        {
            let ul = unwrap_lossless_cast_node(bin.left(), table_schema);
            let ur = unwrap_lossless_cast_node(bin.right(), table_schema);
            if ul.is_some() || ur.is_some() {
                let left = ul.unwrap_or_else(|| Arc::clone(bin.left()));
                let right = ur.unwrap_or_else(|| Arc::clone(bin.right()));
                if let (Ok(ldt), Ok(rdt)) =
                    (left.data_type(table_schema), right.data_type(table_schema))
                {
                    if ldt == rdt {
                        return Ok(Transformed::yes(Arc::new(PhysicalBinaryExpr::new(
                            left,
                            *bin.op(),
                            right,
                        ))));
                    }
                    if let Some(sv) = extract_physical_lit(&right)
                        && let Some(coerced) = coerce_string_or_binary_literal(sv, &ldt)
                    {
                        return Ok(Transformed::yes(Arc::new(PhysicalBinaryExpr::new(
                            left,
                            *bin.op(),
                            Arc::new(PhysicalLiteral::new(coerced)),
                        ))));
                    }
                    if let Some(sv) = extract_physical_lit(&left)
                        && let Some(coerced) = coerce_string_or_binary_literal(sv, &rdt)
                    {
                        return Ok(Transformed::yes(Arc::new(PhysicalBinaryExpr::new(
                            Arc::new(PhysicalLiteral::new(coerced)),
                            *bin.op(),
                            right,
                        ))));
                    }
                }
            }
        }
        if let Some(like) = any.downcast_ref::<LikeExpr>()
            && let Some(unwrapped) = unwrap_lossless_cast_node(like.expr(), table_schema)
            && let Ok(expr_dt) = unwrapped.data_type(table_schema)
            && let Some(sv) = extract_physical_lit(like.pattern())
            && let Some(coerced) = coerce_string_or_binary_literal(sv, &expr_dt)
        {
            return Ok(Transformed::yes(Arc::new(LikeExpr::new(
                like.negated(),
                like.case_insensitive(),
                unwrapped,
                Arc::new(PhysicalLiteral::new(coerced)),
            ))));
        }
        if let Some(is_null) = any.downcast_ref::<IsNullExpr>()
            && let Some(unwrapped) = unwrap_lossless_cast_node(is_null.arg(), table_schema)
        {
            return Ok(Transformed::yes(Arc::new(IsNullExpr::new(unwrapped))));
        }
        if let Some(is_not_null) = any.downcast_ref::<IsNotNullExpr>()
            && let Some(unwrapped) = unwrap_lossless_cast_node(is_not_null.arg(), table_schema)
        {
            return Ok(Transformed::yes(Arc::new(IsNotNullExpr::new(unwrapped))));
        }
        Ok(Transformed::no(node))
    }) else {
        return Arc::clone(expr);
    };
    transformed.data
}

fn extract_string_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let field = table_schema.fields().get(col.index())?;
        return is_lossless_string_view_cast(field.data_type())
            .then_some((FieldOrdinal(col.index()), field.as_ref()));
    }
    let (inner, target_dt) = if let Some(c) = any.downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        let c = any.downcast_ref::<TryCastExpr>()?;
        (c.expr(), c.cast_type())
    };
    is_lossless_string_view_cast(target_dt)
        .then(|| extract_string_col(inner, table_schema))
        .flatten()
}

fn extract_pos_int(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    let sv = extract_physical_lit(expr)?;
    let n: i64 = match sv {
        ScalarValue::Int8(Some(v)) => i64::from(*v),
        ScalarValue::Int16(Some(v)) => i64::from(*v),
        ScalarValue::Int32(Some(v)) => i64::from(*v),
        ScalarValue::Int64(Some(v)) => *v,
        ScalarValue::UInt8(Some(v)) => i64::from(*v),
        ScalarValue::UInt16(Some(v)) => i64::from(*v),
        ScalarValue::UInt32(Some(v)) => i64::from(*v),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).ok()?,
        _ => return None,
    };
    usize::try_from(n).ok().filter(|&v| v > 0)
}

fn extract_non_null_str(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    match extract_physical_lit(expr)? {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Extracts `(col, field, prefix_char_len)` from `substr(col, 1, k)` / `substring(col, 1, k)`.
fn extract_substr_prefix_call<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field, usize)> {
    let func = expr_any(expr).downcast_ref::<ScalarFunctionExpr>()?;
    let name = func.name();
    if !name.eq_ignore_ascii_case("substr") && !name.eq_ignore_ascii_case("substring") {
        return None;
    }
    let [arg_col, arg_start, arg_len] = func.args() else {
        return None;
    };
    if extract_pos_int(arg_start)? != 1 {
        return None;
    }
    let prefix_len = extract_pos_int(arg_len)?;
    let (col_id, field) = extract_string_col(arg_col, table_schema)?;
    Some((col_id, field, prefix_len))
}

/// Computes the smallest valid UTF-8 string strictly greater than every string starting with
/// `prefix`, or `None` if `prefix` consists solely of `'\u{10FFFF}'` characters (unbounded above).
pub(super) fn next_utf8_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(ch) = chars.pop() {
        let code = ch as u32;
        let next = if code == 0xD7FF {
            // Skip UTF-16 surrogate range 0xD800..=0xDFFF; 0xE000 is the next valid char.
            char::from_u32(0xE000)
        } else if code < 0x10_FFFF {
            char::from_u32(code + 1)
        } else {
            None
        };
        if let Some(next_ch) = next {
            chars.push(next_ch);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn prefix_range_expr(
    col_expr: &Expression,
    lower: &str,
    upper: Option<&str>,
    col_nullability: vortex_array::dtype::Nullability,
) -> Expression {
    let mode = CompareMode::new(FloatOrder::ZerosEqual);
    let ge = compare_with_mode(
        CompareOperator::Gte,
        mode,
        col_expr.clone(),
        lit(Scalar::utf8(lower, col_nullability)),
    );
    match upper {
        Some(hi) => and(
            ge,
            compare_with_mode(
                CompareOperator::Lt,
                mode,
                col_expr.clone(),
                lit(Scalar::utf8(hi, col_nullability)),
            ),
        ),
        None => ge,
    }
}

/// Rewrites `SUBSTRING(col, 1, k) = lit` and `SUBSTRING(col, 1, k) IN (lit_1, ...)` into exact
/// UTF-8 lexicographical range predicates over `col` (`col >= p AND col < next_utf8_prefix(p)`),
/// enabling 0-I/O zone/row-group pruning and avoiding per-row substring allocations (TPC-H Q22).
pub(super) fn try_translate_substr_prefix(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
) -> Option<TranslatedFilter> {
    let any = expr_any(remapped);
    let (col_id, field, prefix_len, needles): (FieldOrdinal, &Field, usize, Vec<&str>) =
        if let Some(bin) = any.downcast_ref::<PhysicalBinaryExpr>()
            && *bin.op() == Operator::Eq
        {
            if let (Some((col, f, k)), Some(s)) = (
                extract_substr_prefix_call(bin.left(), table_schema),
                extract_non_null_str(bin.right()),
            ) {
                (col, f, k, vec![s])
            } else if let (Some(s), Some((col, f, k))) = (
                extract_non_null_str(bin.left()),
                extract_substr_prefix_call(bin.right(), table_schema),
            ) {
                (col, f, k, vec![s])
            } else {
                return None;
            }
        } else if let Some(in_list) = any.downcast_ref::<PhysicalInListExpr>()
            && !in_list.negated()
            && !in_list.list().is_empty()
        {
            let (col, f, k) = extract_substr_prefix_call(in_list.expr(), table_schema)?;
            let mut strs = Vec::with_capacity(in_list.list().len());
            for item in in_list.list() {
                // Any null in the IN list requires SQL three-valued logic fallback.
                strs.push(extract_non_null_str(item)?);
            }
            (col, f, k, strs)
        } else {
            return None;
        };

    let col_dtype = table_dtype
        .as_struct_fields_opt()?
        .field_by_index(col_id.0)?;
    if !matches!(col_dtype, DType::Utf8(_)) {
        return None;
    }
    let col_null = col_dtype.nullability();
    let col_expr = get_item(field.name().as_str(), root());
    let mode = CompareMode::new(FloatOrder::ZerosEqual);

    // Partition needles into exact-length prefixes (range predicates) and shorter strings
    // (exact equality `col = lit`). Reject strings longer than `prefix_len` so SQL handles
    // them cleanly (rare edge case).
    let mut raw_prefixes: Vec<&str> = Vec::new();
    let mut ranges: Vec<(String, Option<String>)> = Vec::new();
    let mut exact_eqs: Vec<&str> = Vec::new();
    for s in needles {
        let char_len = s.chars().count();
        if char_len == prefix_len {
            raw_prefixes.push(s);
            ranges.push((s.to_owned(), next_utf8_prefix(s)));
        } else if char_len < prefix_len {
            exact_eqs.push(s);
        } else {
            return None;
        }
    }

    // Sort and coalesce adjacent/overlapping prefix ranges (e.g. '30', '31' -> ['30', '32')).
    ranges.sort_by(|a, b| a.0.cmp(&b.0));
    let mut merged: Vec<(String, Option<String>)> = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges {
        if let Some((_, prev_hi)) = merged.last_mut() {
            match prev_hi.as_deref() {
                None => continue, // previous range is already unbounded above
                Some(p_hi) if lo.as_str() <= p_hi => {
                    // Adjacent or overlapping: extend upper bound.
                    match hi {
                        None => *prev_hi = None,
                        Some(new_hi) if new_hi.as_str() > p_hi => *prev_hi = Some(new_hi),
                        Some(_) => {}
                    }
                    continue;
                }
                Some(_) => {}
            }
        }
        merged.push((lo, hi));
    }

    exact_eqs.sort_unstable();
    exact_eqs.dedup();
    raw_prefixes.sort_unstable();
    raw_prefixes.dedup();

    // For <= 2 disjoint ranges/equalities, keep exact UTF-8 range/equality disjuncts so both
    // zone pruning and compressed evaluation stay minimal. For >= 3 literals (e.g. TPC-H Q22's
    // 7 phone prefixes), emit a single-pass native `Utf8PrefixIn` kernel (1 pass over VarBinView
    // / DictArray instead of 14 FSST decompressions) paired with an exact bounding envelope
    // `col >= min_needle [AND col < next(max_needle)]` for 0-I/O zone/row-group pruning.
    let vx_expr = if merged.len() + exact_eqs.len() <= 2 {
        let mut disjuncts: Vec<Expression> = Vec::with_capacity(merged.len() + exact_eqs.len());
        for (lo, hi) in &merged {
            disjuncts.push(prefix_range_expr(&col_expr, lo, hi.as_deref(), col_null));
        }
        for s in &exact_eqs {
            disjuncts.push(compare_with_mode(
                CompareOperator::Eq,
                mode,
                col_expr.clone(),
                lit(Scalar::utf8(*s, col_null)),
            ));
        }
        or_collect(disjuncts)?
    } else {
        let env_lo = merged
            .first()
            .map(|(lo, _)| lo.as_str())
            .into_iter()
            .chain(exact_eqs.first().copied())
            .min()?;
        let env_hi: Option<String> = match (merged.last(), exact_eqs.last().copied()) {
            (Some((_, None)), _) => None,
            (Some((_, Some(r_hi))), Some(e_hi)) => {
                if e_hi < r_hi.as_str() {
                    Some(r_hi.clone())
                } else {
                    next_utf8_prefix(e_hi)
                }
            }
            (Some((_, Some(r_hi))), None) => Some(r_hi.clone()),
            (None, Some(e_hi)) => next_utf8_prefix(e_hi),
            (None, None) => return None,
        };
        let opts = Utf8PrefixInOptions::new(prefix_len, &raw_prefixes, &exact_eqs);
        let prefix_in = Utf8PrefixIn.new_expr(opts, [col_expr.clone()]);
        let envelope = prefix_range_expr(&col_expr, env_lo, env_hi.as_deref(), col_null);
        and(envelope, prefix_in)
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

/// Options for [`Utf8PrefixIn`]: matches strings whose first `prefix_len` Unicode scalar values
/// equal any entry in `prefixes`, or (when shorter than `prefix_len` chars) equal any entry in
/// `exact_eqs`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Utf8PrefixInOptions {
    prefix_len: usize,
    prefixes: Arc<[Box<str>]>,
    exact_eqs: Arc<[Box<str>]>,
    all_ascii: bool,
    /// Pre-packed inline `u32` prefixes for `all_ascii && prefix_len <= 4` (`BinaryView::prefix()`).
    inline_prefixes: Arc<[u32]>,
    inline_mask: u32,
}

impl Utf8PrefixInOptions {
    pub(crate) fn new(prefix_len: usize, prefixes: &[&str], exact_eqs: &[&str]) -> Self {
        let all_ascii =
            prefixes.iter().all(|s| s.is_ascii()) && exact_eqs.iter().all(|s| s.is_ascii());
        let (inline_prefixes, inline_mask) = if all_ascii && prefix_len <= 4 {
            let mask = match prefix_len {
                1 => 0x0000_00FF_u32,
                2 => 0x0000_FFFF_u32,
                3 => 0x00FF_FFFF_u32,
                _ => 0xFFFF_FFFF_u32,
            };
            let packed: Vec<u32> = prefixes
                .iter()
                .map(|s| u32::from_le_bytes(BinaryView::prefix_of(s.as_bytes())) & mask)
                .collect();
            (Arc::from(packed), mask)
        } else {
            (Arc::from([]), 0)
        };
        Self {
            prefix_len,
            prefixes: prefixes.iter().map(|&s| Box::from(s)).collect(),
            exact_eqs: exact_eqs.iter().map(|&s| Box::from(s)).collect(),
            all_ascii,
            inline_prefixes,
            inline_mask,
        }
    }

    #[inline]
    fn matches_str(&self, s: &str) -> bool {
        if self.all_ascii {
            return self.matches_ascii_bytes(s.as_bytes());
        }
        let mut char_end = s.len();
        let mut count = 0usize;
        for (idx, _) in s.char_indices() {
            if count == self.prefix_len {
                char_end = idx;
                break;
            }
            count += 1;
        }
        if count == self.prefix_len {
            let pref = &s[..char_end];
            self.prefixes.iter().any(|p| p.as_ref() == pref)
        } else {
            self.exact_eqs.iter().any(|e| e.as_ref() == s)
        }
    }

    #[inline]
    fn matches_ascii_bytes(&self, bytes: &[u8]) -> bool {
        if bytes.len() >= self.prefix_len {
            let head = &bytes[..self.prefix_len];
            self.prefixes.iter().any(|p| p.as_bytes() == head)
        } else {
            self.exact_eqs.iter().any(|e| e.as_bytes() == bytes)
        }
    }
}

impl fmt::Display for Utf8PrefixInOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "utf8_prefix_in(len={}, prefixes={}, exact={})",
            self.prefix_len,
            self.prefixes.len(),
            self.exact_eqs.len()
        )
    }
}

/// Native single-pass Vortex `ScalarFnVTable` evaluating `SUBSTRING(col, 1, k) IN (...)`
/// directly over `Constant`, `Dict` (once per unique dictionary entry!), and `VarBinViewArray`
/// (using inline `BinaryView::prefix()` for `k <= 4` ASCII prefixes with zero buffer indirection).
#[derive(Clone, Debug)]
pub(crate) struct Utf8PrefixIn;

impl ScalarFnVTable for Utf8PrefixIn {
    type Options = Utf8PrefixInOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.df.utf8_prefix_in");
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
        vortex_bail!("Utf8PrefixIn is an in-memory host function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("input")
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            arg_dtypes.len() == 1,
            "Utf8PrefixIn requires 1 argument, got {}",
            arg_dtypes.len()
        );
        match &arg_dtypes[0] {
            DType::Utf8(nullability) => Ok(DType::Bool(*nullability)),
            other => vortex_bail!("Utf8PrefixIn requires Utf8 input, got {other}"),
        }
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Utf8(_)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        execute_utf8_prefix_in(options, input, ctx)
    }
}

fn execute_utf8_prefix_in(
    opts: &Utf8PrefixInOptions,
    input: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let len = input.len();
    let nullability = match input.dtype() {
        DType::Utf8(n) => *n,
        other => vortex_bail!("Utf8PrefixIn requires Utf8 input, got {other}"),
    };

    if let Some(c) = input.as_opt::<Constant>() {
        let scalar = match c.scalar().as_utf8().value() {
            Some(s) => Scalar::bool(opts.matches_str(s.as_str()), nullability),
            None => Scalar::null(DType::Bool(Nullability::Nullable)),
        };
        return Ok(ConstantArray::new(scalar, len).into_array());
    }

    if let Some(dict) = input.as_opt::<Dict>() {
        let eval_values = execute_utf8_prefix_in(opts, dict.values().clone(), ctx)?;
        return Ok(DictArray::try_new(dict.codes().clone(), eval_values)?.into_array());
    }

    let vbv = input.execute::<VarBinViewArray>(ctx)?;
    let validity = vbv.validity()?;
    let resolved = vbv.resolved_views();
    let mut bits = BitBufferMut::with_capacity(len);

    if opts.all_ascii && opts.prefix_len <= 4 {
        let views = resolved.views();
        let packed = opts.inline_prefixes.as_ref();
        let mask = opts.inline_mask;
        let k = opts.prefix_len;
        if opts.exact_eqs.is_empty() {
            for view in views {
                let matched = (view.len() as usize) >= k && {
                    let head = u32::from_le_bytes(view.prefix()) & mask;
                    packed.contains(&head)
                };
                bits.append(matched);
            }
        } else {
            let exacts = opts.exact_eqs.as_ref();
            for view in views {
                let vlen = view.len() as usize;
                let matched = if vlen >= k {
                    let head = u32::from_le_bytes(view.prefix()) & mask;
                    packed.contains(&head)
                } else {
                    let pref = view.prefix();
                    exacts.iter().any(|e| e.as_bytes() == &pref[..vlen])
                };
                bits.append(matched);
            }
        }
    } else if opts.all_ascii {
        for row in 0..len {
            bits.append(opts.matches_ascii_bytes(resolved.bytes(row)));
        }
    } else {
        for row in 0..len {
            let matched =
                std::str::from_utf8(resolved.bytes(row)).is_ok_and(|s| opts.matches_str(s));
            bits.append(matched);
        }
    }

    Ok(BoolArray::new(bits.freeze(), validity).into_array())
}
