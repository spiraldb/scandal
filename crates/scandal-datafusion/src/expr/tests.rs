use crate::convert::ExpressionConverter;
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::functions::unicode::substr;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::in_list;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr as PhysicalInListExpr, IsNullExpr,
    Literal as PhysicalLiteral,
};
use scandal::plan::FieldOrdinal;
use std::sync::Arc;
use vortex_array::arrays::{ConstantArray, Dict, DictArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::DType;
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;

use super::{
    PushedPredicate, TranslatedFilter, convert_dynamic_filter_to_vortex, expr_any,
    translate_physical_expr, try_translate_pure_col_in_list,
};
use arrow_array::Int32Array;
use scandal::condition::{Advice, Conditions, InclusiveUpper, MembershipClause, Zone, ZoneTable};

use vortex::VortexSessionDefault;
use vortex::functions::dynamic_expression::DynamicExpression;
use vortex::functions::list_contains::PreparedSet;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, DecimalArray, StructArray};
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
    let snapshot = scandal::condition::snapshot_dynamic_expr(&pred.bind(&dtype)?)?;
    let clauses = MembershipClause::extract_all(&snapshot);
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
    pred.bind(&only_a)?;
    assert!(pred.bind(&only_b).is_err());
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
    let compiled = Conditions::compile(&root_dt, Some(&bound), &[])?;
    let mask = batch
        .apply_bound(compiled.iter().next().unwrap().expr())?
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

    for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.065] {
        let e = mk_cast_cmp(
            DataType::Float64,
            Operator::Eq,
            ScalarValue::Float64(Some(v)),
        );
        let TranslatedFilter::Exact(pred) = translate_physical_expr(&e, &proj, &schema, &session)
        else {
            vortex_bail!("expected exact float comparison");
        };
        assert_eq!(
            eval_decimal4_2_filter(&pred, &schema, &session, &[6, 7])?,
            [false, false]
        );
    }

    // Negative decimal `CAST(d AS Float64) <= -0.06`: `-0.07` & `-0.06` match, `-0.05` & `0.06` falsify.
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

    // Float32 cast `CAST(d AS Float32) >= 0.06_f32`: `0.05` falsifies, `0.06` & `0.07` match.
    let f32_ge = mk_cast_cmp(
        DataType::Float32,
        Operator::GtEq,
        ScalarValue::Float32(Some(0.06_f32)),
    );
    let TranslatedFilter::Exact(f32_pred) =
        translate_physical_expr(&f32_ge, &proj, &schema, &session)
    else {
        vortex_bail!("Expected Exact pushdown for Float32 cast");
    };
    assert_eq!(
        eval_decimal4_2_filter(&f32_pred, &schema, &session, &[5, 6, 7])?,
        vec![false, true, true]
    );

    // Decimal128 scale widening `CAST(d AS Decimal128(15, 4)) >= 0.0625` (`625` -> exact `k >= 7`).
    let dec_wide = mk_cast_cmp(
        DataType::Decimal128(15, 4),
        Operator::GtEq,
        ScalarValue::Decimal128(Some(625), 15, 4),
    );
    let TranslatedFilter::Exact(wide_pred) =
        translate_physical_expr(&dec_wide, &proj, &schema, &session)
    else {
        vortex_bail!("Expected Exact pushdown for infallible Decimal128 scale widening");
    };
    assert_eq!(
        eval_decimal4_2_filter(&wide_pred, &schema, &session, &[6, 7, 8])?,
        vec![false, true, true]
    );

    let root = session.arrow().from_arrow_schema(&schema)?;
    let mut ctx = session.create_execution_ctx();
    let ty = DecimalDType::new(4, 2);
    let zones = [5, 6, 7].map(|n| {
        let v = Scalar::decimal(DecimalValue::I16(n), ty, Nullability::NonNullable);
        Zone {
            min: Some(v.clone()),
            upper: Some(InclusiveUpper(v)),
            null_count: Some(0),
            ..Zone::default()
        }
    });
    let table = ZoneTable::from_zones(
        DType::Decimal(ty, Nullability::NonNullable),
        [2, 4, 6].into(),
        &zones,
        &mut ctx,
    )?;
    for (predicate, first) in [(&wide_pred, 4), (&f32_pred, 2)] {
        let tests = Conditions::compile(&root, Some(&predicate.bind(&root)?), &[])?;
        let proof = tests.iter().next().unwrap().prove(
            0..6,
            &[(&FieldOrdinal(0).into(), &table)],
            &mut ctx,
        )?;
        for row in 0..6 {
            assert_eq!(proof.permits(row, true), row >= first);
            assert_eq!(proof.permits(row, false), row < first);
        }
    }

    // Strict `>` / `<` and exact `=` on infallible Decimal128 scale widening.
    let dec_gt = mk_cast_cmp(
        DataType::Decimal128(15, 4),
        Operator::Gt,
        ScalarValue::Decimal128(Some(600), 15, 4),
    );
    let TranslatedFilter::Exact(gt_pred) =
        translate_physical_expr(&dec_gt, &proj, &schema, &session)
    else {
        vortex_bail!("Expected Exact pushdown for Decimal128 scale widening >");
    };
    assert_eq!(
        eval_decimal4_2_filter(&gt_pred, &schema, &session, &[5, 6, 7])?,
        vec![false, false, true]
    );

    let dec_lt = mk_cast_cmp(
        DataType::Decimal128(15, 4),
        Operator::Lt,
        ScalarValue::Decimal128(Some(600), 15, 4),
    );
    let TranslatedFilter::Exact(lt_pred) =
        translate_physical_expr(&dec_lt, &proj, &schema, &session)
    else {
        vortex_bail!("Expected Exact pushdown for Decimal128 scale widening <");
    };
    assert_eq!(
        eval_decimal4_2_filter(&lt_pred, &schema, &session, &[5, 6, 7])?,
        vec![true, false, false]
    );

    let dec_eq = mk_cast_cmp(
        DataType::Decimal128(15, 4),
        Operator::Eq,
        ScalarValue::Decimal128(Some(600), 15, 4),
    );
    let TranslatedFilter::Exact(eq_pred) =
        translate_physical_expr(&dec_eq, &proj, &schema, &session)
    else {
        vortex_bail!("Expected Exact pushdown for Decimal128 scale widening =");
    };
    assert_eq!(
        eval_decimal4_2_filter(&eq_pred, &schema, &session, &[5, 6, 7])?,
        vec![false, true, false]
    );

    // A cast with fewer integer digits may fail in DataFusion.
    let dec_narrow = mk_cast_cmp(
        DataType::Decimal128(5, 4),
        Operator::GtEq,
        ScalarValue::Decimal128(Some(625), 5, 4),
    );
    assert!(matches!(
        translate_physical_expr(&dec_narrow, &proj, &schema, &session),
        TranslatedFilter::Unsupported
    ));
    Ok(())
}

#[test]
fn decimal_cast_float64_rounds_once() -> VortexResult<()> {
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

    // Dividing the rounded integer by 100 gives 90071992547409.92.
    let schema = Schema::new(vec![Field::new(
        "l_discount",
        DataType::Decimal128(38, 2),
        false,
    )]);
    let expr = mk_cmp(Operator::Eq, 90_071_992_547_409.94);
    let TranslatedFilter::Exact(pred) = translate_physical_expr(&expr, &proj, &schema, &session)
    else {
        vortex_bail!("expected a decimal comparison");
    };
    let ty = DecimalDType::new(38, 2);
    let n = 9_007_199_254_740_993_i128;
    let array = DecimalArray::from_iter([n - 1, n], ty).into_array();
    let rows = StructArray::try_new(
        FieldNames::from(["l_discount"]),
        vec![array],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let root = session.arrow().from_arrow_schema(&schema)?;
    let tests = Conditions::compile(&root, Some(&pred.bind(&root)?), &[])?;
    let mut ctx = session.create_execution_ctx();
    let hits = rows
        .apply_bound(tests.iter().next().unwrap().expr())?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert!(!hits.value(0));
    assert!(hits.value(1));

    Ok(())
}

#[test]
fn a_cast_declared_without_nulls_still_passes_them_on() -> Result<(), Box<dyn std::error::Error>> {
    let session = VortexSession::default();
    for precision in [15, 38] {
        let schema = Schema::new(vec![Field::new(
            "d",
            DataType::Decimal128(precision, 2),
            true,
        )]);
        let target = Arc::new(Field::new("d", DataType::Float64, false));
        let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new_with_target_field(
            Arc::new(PhysicalColumn::new("d", 0)),
            target,
            None,
        ));
        let limit: Arc<dyn PhysicalExpr> =
            Arc::new(PhysicalLiteral::new(ScalarValue::Float64(Some(0.5))));
        let expr: Arc<dyn PhysicalExpr> =
            Arc::new(PhysicalBinaryExpr::new(cast, Operator::Gt, limit));
        let TranslatedFilter::Exact(pred) = translate_physical_expr(&expr, &[0], &schema, &session)
        else {
            return Err("expected an exact filter".into());
        };
        let array =
            DecimalArray::from_option_iter([None, Some(100_i128)], DecimalDType::new(precision, 2))
                .into_array();
        let rows = StructArray::try_new(
            FieldNames::from(["d"]),
            vec![array],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let root = session.arrow().from_arrow_schema(&schema)?;
        let mut ctx = session.create_execution_ctx();
        let hits = rows
            .apply_bound(&pred.bind(&root)?)?
            .execute::<BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        assert!(!hits.value(0) && hits.value(1));
    }
    Ok(())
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
    // opaque predicate (custom immutable UDF, never converted natively).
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
    let opaque_udf = datafusion::logical_expr::create_udf(
        "test_opaque_pred",
        vec![DataType::Utf8],
        DataType::Boolean,
        datafusion::logical_expr::Volatility::Immutable,
        Arc::new(|_| unreachable!()),
    );
    let opaque: Arc<dyn PhysicalExpr> =
        Arc::new(datafusion::physical_expr::ScalarFunctionExpr::new(
            "test_opaque_pred",
            Arc::new(opaque_udf),
            vec![tag_col],
            Arc::new(Field::new("opaque", DataType::Boolean, false)),
            Arc::new(datafusion::common::config::ConfigOptions::default()),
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
    // so ScanDAL can schedule cheap bounds ahead of opaque probes.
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

#[test]
fn wrapping_int_math_handles_overflow_nulls_constants_and_dicts()
-> Result<(), Box<dyn std::error::Error>> {
    let session = crate::default_scandal_session();
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::UInt8, false),
        Field::new("s", DataType::Utf8View, true),
    ]);
    let root_dt = session.arrow().from_arrow_schema(&schema)?;
    let converter = ExpressionConverter::new(session.clone());

    // Wrapping `a + 1` (default DataFusion BinaryExpr) lowers to WrappingIntMath, never DataFusionExprFn.
    let wrap_add: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::new(PhysicalColumn::new("a", 0)),
        Operator::Plus,
        Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(1)))),
    ));
    let vx_wrap = converter
        .try_convert(&wrap_add, &schema)?
        .ok_or("expected wrapping add")?;
    assert!(!super::expr_contains_opaque(&vx_wrap));

    // Checked `a + 1` (`fail_on_overflow = true`) lowers to Vortex checked Numeric and errors on overflow.
    let checked_add: Arc<dyn PhysicalExpr> = Arc::new(
        PhysicalBinaryExpr::new(
            Arc::new(PhysicalColumn::new("a", 0)),
            Operator::Plus,
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(1)))),
        )
        .with_fail_on_overflow(true),
    );
    let vx_checked = converter
        .try_convert(&checked_add, &schema)?
        .ok_or("expected checked add")?;
    assert!(!super::expr_contains_opaque(&vx_checked));

    // Unsigned wrapping `b - 1` wraps 0u8 -> 255u8.
    let wrap_sub: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::new(PhysicalColumn::new("b", 1)),
        Operator::Minus,
        Arc::new(PhysicalLiteral::new(ScalarValue::UInt8(Some(1)))),
    ));
    let vx_sub = converter
        .try_convert(&wrap_sub, &schema)?
        .ok_or("expected wrapping sub")?;

    // Build a batch with a Dict-encoded `a` containing `i64::MAX` and `None`, plus `u8` `[0, 5, 255]`.
    let dict_vals = PrimitiveArray::from_option_iter([Some(i64::MAX), Some(10_i64), None]);
    let dict_codes = PrimitiveArray::new(Buffer::from_iter([0_u32, 1, 2]), Validity::NonNullable);
    let a_col = DictArray::try_new(dict_codes.into_array(), dict_vals.into_array())?.into_array();
    let b_col =
        PrimitiveArray::new(Buffer::from_iter([0_u8, 5, 255]), Validity::NonNullable).into_array();
    let s_col =
        VarBinViewArray::from_iter_nullable_str([Some("13-1"), Some("30-9"), None]).into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["a", "b", "s"]),
        vec![a_col, b_col, s_col],
        3,
        Validity::NonNullable,
    )?
    .into_array();

    let mut ctx = session.create_execution_ctx();
    let out_wrap = batch.clone().apply_bound(&vx_wrap.bind(&root_dt)?)?;
    // Dict + Constant stays Dict-encoded!
    let prim_wrap = out_wrap.execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(prim_wrap.as_slice::<i64>()[0], i64::MIN);
    assert_eq!(prim_wrap.as_slice::<i64>()[1], 11);
    assert!(!prim_wrap.validity()?.execute_mask(3, &mut ctx)?.value(2));

    // Checked add must error on i64::MAX + 1.
    let checked_err = batch
        .clone()
        .apply_bound(&vx_checked.bind(&root_dt)?)?
        .execute::<PrimitiveArray>(&mut ctx);
    assert!(
        checked_err.is_err(),
        "checked add must fail on i64::MAX + 1"
    );

    let prim_sub = batch
        .apply_bound(&vx_sub.bind(&root_dt)?)?
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(prim_sub.as_slice::<u8>(), &[255, 4, 254]);
    Ok(())
}

#[test]
fn substr_prefix_and_lossless_cast_and_multikey_topk_prefix_bound()
-> Result<(), Box<dyn std::error::Error>> {
    let session = crate::default_scandal_session();
    let schema = Arc::new(Schema::new(vec![
        Field::new("phone", DataType::Utf8View, true),
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let root_dt = session.arrow().from_arrow_schema(&schema)?;

    // 1. TPC-H Q22 shape: `substr(phone, 1, 2) IN ('13', '29', '30', '31')`
    let substr_call: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "substr",
        substr(),
        vec![
            Arc::new(PhysicalColumn::new("phone", 0)),
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(1)))),
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(2)))),
        ],
        Arc::new(Field::new("sub", DataType::Utf8View, true)),
        Arc::new(datafusion::common::config::ConfigOptions::default()),
    ));
    let in_list = datafusion::physical_expr::expressions::in_list(
        substr_call,
        vec![
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8View(Some(
                "13".into(),
            )))),
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8View(Some(
                "29".into(),
            )))),
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8View(Some(
                "30".into(),
            )))),
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8View(Some(
                "31".into(),
            )))),
        ],
        &false,
        &schema,
    )?;
    let TranslatedFilter::Exact(pred) =
        translate_physical_expr(&in_list, &[0, 1, 2], &schema, &session)
    else {
        return Err("expected Exact prefix test for substr IN list".into());
    };
    let phones = VarBinViewArray::from_iter_nullable_str([
        Some("13-555"),
        Some("14-555"),
        Some("29-111"),
        Some("30-222"),
        Some("31-333"),
        Some("32-444"),
        Some("1"),
        None,
    ])
    .into_array();
    let dummy_a = vortex_array::arrays::PrimitiveArray::from_iter(0_i64..8).into_array();
    let dummy_b = vortex_array::arrays::PrimitiveArray::from_iter(0_i64..8).into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["phone", "a", "b"]),
        vec![phones, dummy_a, dummy_b],
        8,
        Validity::NonNullable,
    )?
    .into_array();
    let mut ctx = session.create_execution_ctx();
    let mask = batch
        .apply_bound(&pred.bind(&root_dt)?)?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    let got: Vec<bool> = (0..8).map(|i| mask.value(i)).collect();
    assert_eq!(
        got,
        vec![true, false, true, true, true, false, false, false]
    );

    let conditions = Conditions::compile(&root_dt, Some(&pred.bind(&root_dt)?), &[])?;
    let zones = [("13", "13-9"), ("14", "28"), ("32", "33")].map(|(a, b)| Zone {
        min: Some(a.into()),
        upper: Some(InclusiveUpper(b.into())),
        null_count: Some(0),
        ..Zone::default()
    });
    let table = ZoneTable::from_zones(
        DType::Utf8(Nullability::Nullable),
        [2, 4, 6].into(),
        &zones,
        &mut ctx,
    )?;
    let proof = conditions.iter().next().unwrap().prove(
        0..6,
        &[(&FieldOrdinal(0).into(), &table)],
        &mut ctx,
    )?;
    for row in 0..6 {
        assert_eq!(proof.permits(row, true), row < 2);
        assert_eq!(proof.permits(row, false), row >= 2);
    }

    // 2. Lossless `CAST(phone AS Utf8) = '13-555'` unwraps cast into direct column comparison.
    let cast_eq: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::new(CastExpr::new(
            Arc::new(PhysicalColumn::new("phone", 0)),
            DataType::Utf8,
            None,
        )),
        Operator::Eq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(
            "13-555".into(),
        )))),
    ));
    let TranslatedFilter::Exact(cast_pred) =
        translate_physical_expr(&cast_eq, &[0, 1, 2], &schema, &session)
    else {
        return Err("expected Exact pushdown for lossless Utf8View->Utf8 cast".into());
    };
    let clauses = MembershipClause::extract_all(&cast_pred.bind(&root_dt)?);
    assert_eq!(clauses.len(), 1);
    assert_eq!(clauses[0].column, FieldOrdinal(0));

    // Only the leading key has zones. A tie still needs the other key.
    let col_a: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("a", 1));
    let col_b: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("b", 2));
    let topk_or: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        Arc::new(PhysicalBinaryExpr::new(
            Arc::clone(&col_a),
            Operator::Gt,
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(500)))),
        )),
        Operator::Or,
        Arc::new(PhysicalBinaryExpr::new(
            Arc::new(PhysicalBinaryExpr::new(
                Arc::clone(&col_a),
                Operator::Eq,
                Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(500)))),
            )),
            Operator::And,
            Arc::new(PhysicalBinaryExpr::new(
                Arc::clone(&col_b),
                Operator::Lt,
                Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(10)))),
            )),
        )),
    ));
    let dyn_expr: Arc<dyn PhysicalExpr> =
        Arc::new(DynamicFilterPhysicalExpr::new(vec![col_a, col_b], topk_or));
    let dyn_pred =
        convert_dynamic_filter_to_vortex(&dyn_expr, &[0, 1, 2], &schema, &schema, &session)
            .ok_or("expected dynamic filter")?;
    let bound_dyn = dyn_pred.bind(&root_dt)?;
    let conditions = Conditions::compile(&root_dt, None, &[Advice::new(bound_dyn)?])?;
    let leading = conditions.iter().next().unwrap();
    let table = ZoneTable::from_zones(
        DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
        [2, 4, 6].into(),
        &[499_i64, 500, 501].map(|v| Zone {
            min: Some(v.into()),
            upper: Some(InclusiveUpper(v.into())),
            null_count: Some(0),
            ..Zone::default()
        }),
        &mut ctx,
    )?;
    let proof = leading.prove(0..6, &[(&FieldOrdinal(1).into(), &table)], &mut ctx)?;
    for row in 0..6 {
        assert_eq!(proof.permits(row, true), row >= 2);
        assert_eq!(proof.permits(row, false), row < 4);
    }
    Ok(())
}

#[test]
fn substr_prefix_edge_cases_and_safe_cast_gating() -> Result<(), Box<dyn std::error::Error>> {
    let session = crate::default_scandal_session();
    let schema = Schema::new(vec![
        Field::new("s", DataType::Utf8View, true),
        Field::new("i64_col", DataType::Int64, true),
        Field::new("i16_col", DataType::Int16, true),
    ]);
    let root_dt = session.arrow().from_arrow_schema(&schema)?;

    let mk_substr_eq = |start: i64, len: i64, needle: &str| -> Arc<dyn PhysicalExpr> {
        let call: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "substr",
            substr(),
            vec![
                Arc::new(PhysicalColumn::new("s", 0)),
                Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(start)))),
                Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(len)))),
            ],
            Arc::new(Field::new("sub", DataType::Utf8View, true)),
            Arc::new(datafusion::common::config::ConfigOptions::default()),
        ));
        Arc::new(PhysicalBinaryExpr::new(
            call,
            Operator::Eq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8View(Some(
                needle.to_owned(),
            )))),
        ))
    };

    // 1. k = 0 and start != 1 are rejected (Unsupported).
    assert_eq!(
        translate_physical_expr(&mk_substr_eq(1, 0, ""), &[0, 1, 2], &schema, &session),
        TranslatedFilter::Unsupported
    );
    assert_eq!(
        translate_physical_expr(&mk_substr_eq(2, 2, "ab"), &[0, 1, 2], &schema, &session),
        TranslatedFilter::Unsupported
    );

    // 2. Multi-byte UTF-8 ("éa"), surrogate boundary (\u{D7FF} -> \u{E000}), max char (\u{10FFFF}),
    //    and shorter needles ("" and "a" for k=3) evaluate with exact parity.
    let samples = [
        Some("éa-ok"),
        Some("éb-no"),
        Some("\u{D7FF}tail"),
        Some("\u{E000}tail"),
        Some("\u{10FFFF}tail"),
        Some(""),
        Some("a"),
        Some("ab"),
        None,
    ];
    let s_arr = VarBinViewArray::from_iter_nullable_str(samples).into_array();
    let dummy_i64 =
        vortex_array::arrays::PrimitiveArray::from_option_iter([Some(0_i64); 9]).into_array();
    let dummy_i16 =
        vortex_array::arrays::PrimitiveArray::from_option_iter([Some(0_i16); 9]).into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["s", "i64_col", "i16_col"]),
        vec![s_arr, dummy_i64, dummy_i16],
        9,
        Validity::NonNullable,
    )?
    .into_array();
    let mut ctx = session.create_execution_ctx();

    let eval_pred = |expr: &Arc<dyn PhysicalExpr>,
                     ctx: &mut vortex_array::ExecutionCtx|
     -> Result<Vec<bool>, Box<dyn std::error::Error>> {
        let TranslatedFilter::Exact(pred) =
            translate_physical_expr(expr, &[0, 1, 2], &schema, &session)
        else {
            return Err(format!("expected Exact translation for {expr}").into());
        };
        let mask = batch
            .clone()
            .apply_bound(&pred.bind(&root_dt)?)?
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)?;
        Ok((0..9).map(|i| mask.value(i)).collect())
    };

    assert_eq!(
        eval_pred(&mk_substr_eq(1, 2, "éa"), &mut ctx)?,
        vec![true, false, false, false, false, false, false, false, false]
    );
    assert_eq!(
        eval_pred(&mk_substr_eq(1, 1, "\u{D7FF}"), &mut ctx)?,
        vec![false, false, true, false, false, false, false, false, false]
    );
    assert_eq!(
        eval_pred(&mk_substr_eq(1, 1, "\u{10FFFF}"), &mut ctx)?,
        vec![false, false, false, false, true, false, false, false, false]
    );
    assert_eq!(
        eval_pred(&mk_substr_eq(1, 3, ""), &mut ctx)?,
        vec![false, false, false, false, false, true, false, false, false]
    );
    assert_eq!(
        eval_pred(&mk_substr_eq(1, 3, "a"), &mut ctx)?,
        vec![false, false, false, false, false, false, true, false, false]
    );

    // 3. Safe narrowing CastExpr (`Int64 -> Int8`, safe: true) is declined by ExpressionConverter::basic,
    //    while lossless widening (`Int16 -> Int64`, safe: true) is accepted natively.
    let converter = ExpressionConverter::new(session.clone());
    let safe_opts = arrow_cast::CastOptions {
        safe: true,
        ..Default::default()
    };
    let narrow_safe: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        Arc::new(PhysicalColumn::new("i64_col", 1)),
        DataType::Int8,
        Some(safe_opts.clone()),
    ));
    assert!(
        converter.try_convert(&narrow_safe, &schema)?.is_none(),
        "safe narrowing int cast must not lower to checked Vortex Cast"
    );
    let widen_safe: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        Arc::new(PhysicalColumn::new("i16_col", 2)),
        DataType::Int64,
        Some(safe_opts),
    ));
    assert!(
        converter.try_convert(&widen_safe, &schema)?.is_some(),
        "lossless widening int cast should lower natively"
    );
    Ok(())
}

#[test]
fn utf8_prefix_in_single_pass_handles_ascii_multibyte_short_nulls_and_dict()
-> Result<(), Box<dyn std::error::Error>> {
    let session = VortexSession::empty();
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let root_dt = DType::struct_(
        [("s", DType::Utf8(Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let substr_udf = datafusion::functions::unicode::substr();

    let mk_substr_in =
        |k: i64, needles: &[&str]| -> Result<Arc<dyn PhysicalExpr>, Box<dyn std::error::Error>> {
            let s_col: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("s", 0));
            let substr_call: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                "substr",
                Arc::clone(&substr_udf),
                vec![
                    s_col,
                    Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(1)))),
                    Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(k)))),
                ],
                Arc::new(Field::new("r", DataType::Utf8, true)),
                Arc::new(datafusion::config::ConfigOptions::default()),
            ));
            let list: Vec<Arc<dyn PhysicalExpr>> = needles
                .iter()
                .map(|&n| {
                    Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(n.to_owned()))))
                        as Arc<dyn PhysicalExpr>
                })
                .collect();
            Ok(in_list(substr_call, list, &false, schema.as_ref())?)
        };

    let mut ctx = session.create_execution_ctx();

    // 1. TPC-H Q22 shape: 7 ASCII 2-byte prefixes (inline BinaryView::prefix() fast path).
    let q22_needles = ["13", "31", "23", "29", "30", "18", "17"];
    let q22_expr = mk_substr_in(2, &q22_needles)?;
    let TranslatedFilter::Exact(pred) = translate_physical_expr(&q22_expr, &[0], &schema, &session)
    else {
        return Err("expected Exact translation for Q22 prefix IN-list".into());
    };
    let rendered = format!("{}", pred.expr());
    assert!(
        rendered.contains("scandal.utf8_prefix_in"),
        "expected native Utf8PrefixIn kernel for 7 prefixes, got {rendered}"
    );
    let bound = pred.bind(&root_dt)?;

    // Mix short inline (<=12B), long out-of-line (>12B), 1-char, empty, and NULL strings.
    let phone_samples = [
        Some("13-123-456-7890"), // long out-of-line, match
        Some("10-999-888-7777"), // below envelope, no
        Some("31-000"),          // inline, match
        Some("32-000-000-0000"), // above envelope, no
        Some("23-555-666-7777"), // long out-of-line, match
        Some("24-555-666-7777"), // inside envelope, not in set, no
        Some("1"),               // shorter than k=2, no
        Some(""),                // empty, no
        None,                    // NULL -> NULL (false in filter)
    ];
    let expected_q22 = vec![true, false, true, false, true, false, false, false, false];
    let phone_arr = VarBinViewArray::from_iter_nullable_str(phone_samples).into_array();
    let phone_batch = StructArray::try_new(
        FieldNames::from(["s"]),
        vec![phone_arr.clone()],
        phone_samples.len(),
        Validity::NonNullable,
    )?
    .into_array();
    let out_mask = phone_batch
        .apply_bound(&bound)?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert_eq!(
        (0..phone_samples.len())
            .map(|i| out_mask.value(i))
            .collect::<Vec<_>>(),
        expected_q22
    );

    // DictArray stays dictionary-encoded when evaluating Utf8PrefixIn directly.
    let dict_codes =
        vortex_array::arrays::PrimitiveArray::from_iter([0u32, 1, 2, 3, 4, 5, 6, 7, 8])
            .into_array();
    let dict_arr = DictArray::try_new(dict_codes, phone_arr)?.into_array();
    let direct_opts = scandal_vortex_kernels::expr::Utf8PrefixInOptions::new(2, &q22_needles, &[]);
    let direct_expr = vortex_expr::ScalarFnExprExt::new_expr(
        &scandal_vortex_kernels::expr::Utf8PrefixIn,
        direct_opts,
        [vortex_expr::root()],
    );
    let direct_bound = direct_expr.bind(dict_arr.dtype())?;
    let dict_out = dict_arr
        .apply_bound(&direct_bound)?
        .execute::<vortex_array::ArrayRef>(&mut ctx)?;
    assert!(
        dict_out.is::<Dict>(),
        "Utf8PrefixIn on DictArray must preserve Dict encoding"
    );
    let dict_mask = dict_out
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert_eq!(
        (0..phone_samples.len())
            .map(|i| dict_mask.value(i))
            .collect::<Vec<_>>(),
        expected_q22
    );

    // ConstantArray fast path (non-null match, non-null miss, and null).
    for (scalar, expected) in [
        (
            Scalar::utf8("29-999-000", vortex_array::dtype::Nullability::Nullable),
            Some(true),
        ),
        (
            Scalar::utf8("99-999-000", vortex_array::dtype::Nullability::Nullable),
            Some(false),
        ),
        (
            Scalar::null(DType::Utf8(vortex_array::dtype::Nullability::Nullable)),
            None,
        ),
    ] {
        let const_arr = ConstantArray::new(scalar, 4).into_array();
        let res = const_arr
            .apply_bound(&direct_bound)?
            .execute::<BoolArray>(&mut ctx)?;
        assert_eq!(res.len(), 4);
        assert_eq!(res.execute_scalar(0, &mut ctx)?.as_bool().value(), expected);
    }

    // 2. ASCII prefix_len > 4 (`k = 5`, bytes-slice path).
    let long_expr = mk_substr_in(5, &["alpha", "bravo", "charl", "hi"])?;
    let TranslatedFilter::Exact(long_pred) =
        translate_physical_expr(&long_expr, &[0], &schema, &session)
    else {
        return Err("expected Exact translation for k=5 ASCII prefix IN-list".into());
    };
    let long_samples = [
        Some("alpha-long-payload-12345"),
        Some("bravo"),
        Some("charlie-extra"),
        Some("hi"),
        Some("hi-there"),
        Some("delta-long-payload"),
        None,
    ];
    let long_batch = StructArray::try_new(
        FieldNames::from(["s"]),
        vec![VarBinViewArray::from_iter_nullable_str(long_samples).into_array()],
        long_samples.len(),
        Validity::NonNullable,
    )?
    .into_array();
    let long_mask = long_batch
        .apply_bound(&long_pred.bind(&root_dt)?)?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert_eq!(
        (0..long_samples.len())
            .map(|i| long_mask.value(i))
            .collect::<Vec<_>>(),
        vec![true, true, true, true, false, false, false]
    );

    // 3. Multi-byte UTF-8 prefixes + shorter exact_eq + empty string + NULL.
    let utf8_expr = mk_substr_in(2, &["éa", "日本", "zz", "a", ""])?;
    let TranslatedFilter::Exact(utf8_pred) =
        translate_physical_expr(&utf8_expr, &[0], &schema, &session)
    else {
        return Err("expected Exact translation for multi-byte UTF-8 prefix IN-list".into());
    };
    let utf8_samples = [
        Some("éa-suffix-out-of-line-bytes"),
        Some("éb-no"),
        Some("日本語テスト"),
        Some("日"),
        Some("a"),
        Some("ab"),
        Some(""),
        Some("zz-tail"),
        None,
    ];
    let utf8_batch = StructArray::try_new(
        FieldNames::from(["s"]),
        vec![VarBinViewArray::from_iter_nullable_str(utf8_samples).into_array()],
        utf8_samples.len(),
        Validity::NonNullable,
    )?
    .into_array();
    let utf8_mask = utf8_batch
        .apply_bound(&utf8_pred.bind(&root_dt)?)?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert_eq!(
        (0..utf8_samples.len())
            .map(|i| utf8_mask.value(i))
            .collect::<Vec<_>>(),
        vec![true, false, true, false, true, false, true, true, false]
    );
    Ok(())
}

#[test]
fn left_prefix_matches_unicode() -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
    let session = crate::new_scandal_session();
    let left_fn = Arc::new(ScalarFunctionExpr::new(
        "left",
        datafusion::functions::unicode::left(),
        vec![
            Arc::new(PhysicalColumn::new("s", 0)),
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(2)))),
        ],
        Arc::new(Field::new("r", DataType::Utf8View, true)),
        Default::default(),
    ));
    let eq_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        left_fn,
        Operator::Eq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(
            "ab".to_owned(),
        )))),
    ));
    let TranslatedFilter::Exact(pred) = translate_physical_expr(&eq_expr, &[0], &schema, &session)
    else {
        return Err("expected Exact translation for LEFT(s, 2) = 'ab'".into());
    };
    let root_dt = session.arrow().from_arrow_schema(&schema)?;
    assert!(pred.bind(&root_dt).is_ok());

    // Multibyte UTF-8 LEFT(s, 2) = '日本'
    let mb_fn = Arc::new(ScalarFunctionExpr::new(
        "left",
        datafusion::functions::unicode::left(),
        vec![
            Arc::new(PhysicalColumn::new("s", 0)),
            Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(2)))),
        ],
        Arc::new(Field::new("r", DataType::Utf8View, true)),
        Default::default(),
    ));
    let mb_eq: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        mb_fn,
        Operator::Eq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some(
            "日本".to_owned(),
        )))),
    ));
    assert!(matches!(
        translate_physical_expr(&mb_eq, &[0], &schema, &session),
        TranslatedFilter::Exact(_)
    ));

    // LEFT(s, 0) and LEFT(s, -1) must stay Unsupported.
    for bad_k in [0_i64, -1_i64] {
        let bad_fn = Arc::new(ScalarFunctionExpr::new(
            "left",
            datafusion::functions::unicode::left(),
            vec![
                Arc::new(PhysicalColumn::new("s", 0)),
                Arc::new(PhysicalLiteral::new(ScalarValue::Int64(Some(bad_k)))),
            ],
            Arc::new(Field::new("r", DataType::Utf8View, true)),
            Default::default(),
        ));
        let bad_eq: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
            bad_fn,
            Operator::Eq,
            Arc::new(PhysicalLiteral::new(ScalarValue::Utf8(Some("".to_owned())))),
        ));
        assert_eq!(
            translate_physical_expr(&bad_eq, &[0], &schema, &session),
            TranslatedFilter::Unsupported
        );
    }
    Ok(())
}

#[test]
fn decimal32_decimal64_and_not_eq_cast_comparison() -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("d32", DataType::Decimal32(6, 2), true),
        Field::new("d64", DataType::Decimal64(12, 2), true),
    ]));
    let session = crate::new_scandal_session();
    let root_dt = session.arrow().from_arrow_schema(&schema)?;

    // CAST(d32 AS Float64) != 1.25 -> Exact(d32 != 1.25)
    let cast_d32: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        Arc::new(PhysicalColumn::new("d32", 0)),
        DataType::Float64,
        None,
    ));
    let neq_d32: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        cast_d32,
        Operator::NotEq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Float64(Some(1.25)))),
    ));
    let TranslatedFilter::Exact(pred_d32) =
        translate_physical_expr(&neq_d32, &[0, 1], &schema, &session)
    else {
        return Err("expected Exact translation for CAST(d32 AS Float64) != 1.25".into());
    };
    assert!(pred_d32.bind(&root_dt).is_ok());

    // CAST(d64 AS Decimal128(20, 4)) != 2.5000 -> Exact(d64 != 2.50)
    let cast_d64: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        Arc::new(PhysicalColumn::new("d64", 1)),
        DataType::Decimal128(20, 4),
        None,
    ));
    let neq_d64: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        cast_d64,
        Operator::NotEq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Decimal128(
            Some(25_000),
            20,
            4,
        ))),
    ));
    let TranslatedFilter::Exact(pred_d64) =
        translate_physical_expr(&neq_d64, &[0, 1], &schema, &session)
    else {
        return Err("expected Exact translation for CAST(d64 AS Decimal128) != 2.5000".into());
    };
    assert!(pred_d64.bind(&root_dt).is_ok());

    // Float32 inequality uses the rounded value.
    let cast_d32_f32: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
        Arc::new(PhysicalColumn::new("d32", 0)),
        DataType::Float32,
        None,
    ));
    let neq_d32_f32: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
        cast_d32_f32,
        Operator::NotEq,
        Arc::new(PhysicalLiteral::new(ScalarValue::Float32(Some(
            1.000_000_2_f32,
        )))),
    ));
    assert!(translate_physical_expr(&neq_d32_f32, &[0, 1], &schema, &session).is_exact());
    Ok(())
}

mod stability;
