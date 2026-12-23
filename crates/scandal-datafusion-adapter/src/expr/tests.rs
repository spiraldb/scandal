use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr as PhysicalInListExpr, IsNullExpr, LikeExpr,
    Literal as PhysicalLiteral,
};
use scandal::plan::FieldOrdinal;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;

use super::opaque::{HASH_LOOKUP_SAMPLE_ROWS, SelectivityGate};
use super::{
    PushedPredicate, TranslatedFilter, convert_dynamic_filter_to_vortex, expr_any,
    translate_physical_expr, try_translate_pure_col_in_list,
};
use arrow_array::Int32Array;
use scandal::compile::MembershipClause;
use scandal::operator::scan::ScanRequest;
use scandal::plan::Emit;

use vortex::VortexSessionDefault;
use vortex::functions::dynamic_expression::DynamicExpression;
use vortex::functions::list_contains::PreparedSet;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::builders::DecimalBuilder;
use vortex_array::dtype::{DecimalDType, FieldNames, Nullability};
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::BufferAllocatorRef;
use vortex_expr::ArrayExprExt;

#[test]
fn numeric_column_name_does_not_alias_a_dynamic_input() -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("0", DataType::Int32, false),
    ]));
    let session = VortexSession::default();
    let dtype = session.arrow().from_arrow_schema(&schema)?;
    let keys: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(PhysicalColumn::new("a", 0)),
        Arc::new(PhysicalColumn::new("0", 1)),
    ];
    let comparison = |idx: usize, value| -> Arc<dyn PhysicalExpr> {
        Arc::new(PhysicalBinaryExpr::new(
            Arc::clone(&keys[idx]),
            Operator::Eq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Int32(Some(value)))),
        ))
    };
    let current = Arc::new(PhysicalBinaryExpr::new(
        comparison(0, 7),
        Operator::And,
        comparison(1, 9),
    ));
    let dynamic: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(keys, current));
    let pred = convert_dynamic_filter_to_vortex(&dynamic, &[0, 1], &schema, &schema, &session)
        .ok_or("missing dynamic expression")?;
    let request = ScanRequest::new_with_session(
        Some(pred.bind(&dtype)?),
        Emit::project_all(&dtype),
        &session,
    );
    let expansion = request.for_expansion(&session);
    let clauses = expansion
        .open_conjuncts()
        .iter()
        .flat_map(|conjunct| MembershipClause::extract_all(&conjunct.eval))
        .collect::<Vec<_>>();
    assert_eq!(clauses.len(), 2);
    assert_eq!(clauses[0].column, FieldOrdinal(0));
    assert_eq!(clauses[1].column, FieldOrdinal(1));
    Ok(())
}

#[test]
fn independent_dynamic_leaves_only_subscribe_to_their_own_fields()
-> Result<(), Box<dyn std::error::Error>> {
    let session = VortexSession::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]));
    let leaf = |name, idx| -> Arc<dyn PhysicalExpr> {
        let key: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(name, idx));
        let current = Arc::new(PhysicalBinaryExpr::new(
            Arc::clone(&key),
            Operator::Eq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Int32(Some(7)))),
        ));
        Arc::new(DynamicFilterPhysicalExpr::new(vec![key], current))
    };
    let a = leaf("a", 0);
    let expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::clone(&a),
        Operator::And,
        leaf("b", 1),
    ));
    let pred = convert_dynamic_filter_to_vortex(&expr, &[0, 1], &schema, &schema, &session)
        .ok_or("missing dynamic filter")?;
    let only_a = session.arrow().from_arrow_schema(&schema.project(&[0])?)?;
    let only_b = session.arrow().from_arrow_schema(&schema.project(&[1])?)?;
    let left = pred.expr().child(0).bind(&only_a)?;
    let right = pred.expr().child(1).bind(&only_b)?;
    // Each dynamic leaf splits into `(NativeBounds, OpaqueLookup)` conjuncts,
    // both subscribing exclusively to that leaf's columns.
    let left_native = left
        .child(0)
        .as_opt::<DynamicExpression>()
        .ok_or("left native source")?;
    let left_opaque = left
        .child(1)
        .as_opt::<DynamicExpression>()
        .ok_or("left opaque source")?;
    let right_native = right
        .child(0)
        .as_opt::<DynamicExpression>()
        .ok_or("right native source")?;
    let right_opaque = right
        .child(1)
        .as_opt::<DynamicExpression>()
        .ok_or("right opaque source")?;
    let before = (
        left_native.source().generation(),
        left_opaque.source().generation(),
        right_native.source().generation(),
        right_opaque.source().generation(),
    );
    expr_any(&a)
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or("physical source")?
        .update(Arc::new(PhysicalLiteral::new(ScalarValue::Boolean(Some(
            false,
        )))))?;
    assert_ne!(left_native.source().generation(), before.0);
    assert_ne!(left_opaque.source().generation(), before.1);
    assert_eq!(right_native.source().generation(), before.2);
    assert_eq!(right_opaque.source().generation(), before.3);

    let mixed: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        a,
        Operator::And,
        Arc::new(IsNullExpr::new(Arc::new(PhysicalColumn::new("b", 1)))),
    ));
    let pred = convert_dynamic_filter_to_vortex(&mixed, &[0, 1], &schema, &schema, &session)
        .ok_or("missing dynamic filter")?;
    assert_eq!(pred.referenced_cols(), &[FieldOrdinal(0)]);
    Ok(())
}

#[test]
fn repeated_build_rows_produce_one_probe_per_distinct_key() -> Result<(), Box<dyn std::error::Error>>
{
    let session = VortexSession::default();
    let schema = Schema::new(vec![Field::new("key", DataType::Int32, false)]);
    let dtype = session.arrow().from_arrow_schema(&schema)?;
    let keys = Int32Array::from_iter_values((0..20_000).map(|i| 2 * (i % 3)));
    let list: Arc<dyn PhysicalExpr> = Arc::new(PhysicalInListExpr::try_new_from_array(
        Arc::new(PhysicalColumn::new("key", 0)),
        Arc::new(keys),
        false,
        &schema,
    )?);
    let Some(TranslatedFilter::Exact(pred)) =
        try_translate_pure_col_in_list(&list, &schema, &dtype, &session)
    else {
        return Err("lost exact IN filter".into());
    };
    let clauses = MembershipClause::extract_all(&pred.bind(&dtype)?);
    assert_eq!(clauses.len(), 1);
    assert_eq!(clauses[0].literals.len(), 3);
    Ok(())
}

#[test]
fn runtime_in_list_is_shared_until_the_build_keys_change() -> Result<(), Box<dyn std::error::Error>>
{
    let session = VortexSession::default();
    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
    let key: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("key", 0));
    let list = |values: Vec<i32>| {
        PhysicalInListExpr::try_new_from_array(
            Arc::clone(&key),
            Arc::new(Int32Array::from(values)),
            false,
            &schema,
        )
    };
    let source = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&key)],
        Arc::new(list(vec![2, 4, 6])?),
    ));
    let dynamic = Arc::clone(&source) as Arc<dyn PhysicalExpr>;
    let pred = convert_dynamic_filter_to_vortex(&dynamic, &[0], &schema, &schema, &session)
        .ok_or("missing dynamic filter")?
        .bind(&session.arrow().from_arrow_schema(&schema)?)?;
    // `child(0)` is the native bounds/IN-list DynamicExpression conjunct.
    let options = pred
        .child(0)
        .as_opt::<DynamicExpression>()
        .ok_or("missing native source")?;
    let scope = session
        .arrow()
        .from_arrow_schema(&Schema::new(vec![Field::new("0", DataType::Int32, false)]))?;
    let current = || options.current(&scope);
    let a = current()?;
    let b = current()?;
    let mut ctx = session.create_execution_ctx();
    let set = a.child(1).as_::<PreparedSet>();
    assert!(std::ptr::eq(
        set.elements(&mut ctx)?,
        b.child(1).as_::<PreparedSet>().elements(&mut ctx)?
    ));
    source.update(Arc::new(list(vec![2, 6])?))?;
    let next = current()?;
    let new_set = next.child(1).as_::<PreparedSet>();
    assert_eq!(set.elements(&mut ctx)?.len(), 3);
    assert_eq!(new_set.elements(&mut ctx)?.len(), 2);
    Ok(())
}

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
    let cast_38: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(col_38, DataType::Float64, None));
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

#[test]
fn selectivity_gate_trips_for_non_selective_and_keeps_selective_active() {
    // Selective probe (25% pass rate) stays active even well past the sample window.
    let selective = SelectivityGate::default();
    for _ in 0..4 {
        selective.record(HASH_LOOKUP_SAMPLE_ROWS / 2, HASH_LOOKUP_SAMPLE_ROWS / 8);
    }
    assert!(!selective.is_disabled());

    // Non-selective probe (60% pass rate) stays active until the sample window is
    // reached, then trips permanently.
    let non_selective = SelectivityGate::default();
    non_selective.record(
        HASH_LOOKUP_SAMPLE_ROWS / 2,
        HASH_LOOKUP_SAMPLE_ROWS * 3 / 10,
    );
    assert!(!non_selective.is_disabled());
    non_selective.record(
        HASH_LOOKUP_SAMPLE_ROWS / 2,
        HASH_LOOKUP_SAMPLE_ROWS * 3 / 10,
    );
    assert!(non_selective.is_disabled());
}

#[test]
fn dynamic_filter_separates_native_bounds_from_opaque_conjunct()
-> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let session = crate::default_scandal_session();
    let dtype = session.arrow().from_arrow_schema(&schema)?;
    let id_col: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("id", 0));
    let tag_col: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("tag", 1));
    let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&id_col), Arc::clone(&tag_col)],
        Arc::new(PhysicalLiteral::new(ScalarValue::Boolean(Some(true)))),
    ));

    // Combine a cheap native range bound (`id >= 10 AND id <= 20`) with an
    // opaque predicate (`LikeExpr`, not handled by the base adapter converter).
    let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::clone(&id_col),
        Operator::GtEq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(10)))),
    ));
    let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        id_col,
        Operator::LtEq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(20)))),
    ));
    let opaque: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
        false,
        false,
        tag_col,
        Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(
            "%foo%".to_string(),
        )))),
    ));
    let combined: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::new(PhysicalBinaryExpr::new(ge, Operator::And, le)),
        Operator::And,
        opaque,
    ));
    dyn_filter.update(combined)?;

    let dyn_expr: Arc<dyn PhysicalExpr> = dyn_filter;
    let pred = convert_dynamic_filter_to_vortex(&dyn_expr, &[0, 1], &schema, &schema, &session)
        .ok_or("expected dynamic filter predicate")?;
    let bound = pred.bind(&dtype)?;
    // Top-level must be an `And` of TWO separate DynamicExpression conjuncts
    // so Scandal's EWMA ordering can schedule cheap bounds ahead of opaque probes.
    let children = bound.children();
    assert_eq!(children.len(), 2);
    let scope = DType::Struct(
        vortex_array::dtype::StructFields::new(
            FieldNames::from(["0", "1"]),
            vec![
                dtype
                    .as_struct_fields_opt()
                    .ok_or("struct dtype")?
                    .field_by_index(0)
                    .ok_or("field 0")?,
                dtype
                    .as_struct_fields_opt()
                    .ok_or("struct dtype")?
                    .field_by_index(1)
                    .ok_or("field 1")?,
            ],
        ),
        Nullability::NonNullable,
    );
    let mut native_seen = false;
    let mut opaque_seen = false;
    for conj in children {
        let dyn_node = conj
            .as_opt::<DynamicExpression>()
            .ok_or("expected DynamicExpression conjunct")?;
        let resolved = dyn_node.source().current(&scope)?;
        let rendered = format!("{resolved}");
        if rendered.contains("scandal.df.physical_expr") {
            opaque_seen = true;
        } else if rendered.contains("between") || rendered.contains("10i64") {
            native_seen = true;
        }
    }
    assert!(native_seen, "expected separate native bounds conjunct");
    assert!(opaque_seen, "expected separate opaque lookup conjunct");
    Ok(())
}
