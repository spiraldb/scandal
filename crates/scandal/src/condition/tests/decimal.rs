use super::*;
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::DecimalDType;
use vortex_array::scalar::DecimalValue;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_functions::between::{BetweenOptions, StrictComparison};

fn decimal(n: i64, ty: DecimalDType) -> Scalar {
    Scalar::try_decimal(DecimalValue::I64(n), ty, Nullability::NonNullable).unwrap()
}

#[test]
fn decimal_thresholds_match_every_stored_value() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    for (p, s) in [(1, 0), (2, -1), (2, 1), (2, 2)] {
        let from = DecimalDType::try_new(p, s)?;
        let ty = DType::Decimal(from, Nullability::Nullable);
        let root = DType::struct_([("d", ty.clone())], Nullability::NonNullable);
        let max = 10_i64.pow(u32::from(p)) - 1;
        let values: Vec<_> = (-max..=max).map(Some).chain([None]).collect();
        let array = DecimalArray::from_option_iter(values.iter().copied(), from).into_array();
        let rows = StructArray::try_new(
            FieldNames::from(["d"]),
            vec![array],
            values.len(),
            Validity::NonNullable,
        )?
        .into_array();
        for extra in [0, 1, 3] {
            let wide = DecimalDType::try_new(p + extra + 1, s + i8::try_from(extra)?)?;
            let factor = 10_i64.pow(extra.into());
            let limit = (max + 1) * factor;
            for n in [
                -limit - 1,
                -limit,
                -factor - 1,
                -factor,
                -1,
                0,
                1,
                factor,
                factor + 1,
                limit - 1,
                limit,
            ] {
                for op in OPS {
                    let test = compare_with_mode(
                        op.swap(),
                        CompareMode::TOTAL_ORDER,
                        lit(decimal(n, wide)),
                        cast(col("d"), DType::Decimal(wide, Nullability::Nullable)),
                    );
                    let expr = not(or(test, eq(col("d"), lit(decimal(0, from))))).bind(&root)?;
                    let conditions = Conditions::compile(&root, Some(&expr), &[])?;
                    let compiled = conditions.get(ConditionId(0));
                    assert!(!compiled.expr().contains::<Cast>()?);
                    let hits = compiled.filter(&rows, &mut ctx)?;
                    for (i, v) in values.iter().enumerate() {
                        let want = v.is_some_and(|k| k != 0 && !op.to_predicate()(k * factor, n));
                        assert_eq!(hits.value(i), want, "{expr}, row {v:?}");
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn overflowing_decimal_cast_cannot_be_pruned() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let from = DecimalDType::new(3, 1);
    let to = DecimalDType::new(3, 2);
    let ty = DType::Decimal(from, Nullability::NonNullable);
    let root = DType::struct_([("d", ty.clone())], Nullability::NonNullable);
    let test = eq(
        cast(col("d"), DType::Decimal(to, Nullability::NonNullable)),
        lit(decimal(0, to)),
    )
    .bind(&root)?;
    let conditions = Conditions::compile(&root, Some(&test), &[])?;
    let c = conditions.get(ConditionId(0));
    let zone = Zone {
        min: Some(decimal(999, from)),
        upper: Some(InclusiveUpper(decimal(999, from))),
        ..Zone::default()
    };
    let zones = ZoneTable::from_zones(ty, [1].into(), &[zone], &mut ctx)?;
    assert!(
        c.prove(0..1, &[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?
            .reject
            .is_empty()
    );
    let array = DecimalArray::from_iter([999_i16], from).into_array();
    let rows = StructArray::try_new(
        FieldNames::from(["d"]),
        vec![array],
        1,
        Validity::NonNullable,
    )?
    .into_array();
    assert!(c.filter(&rows, &mut ctx).is_err());
    Ok(())
}

#[test]
fn decimal_float_zones_agree_with_row_comparisons() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    for (p, s) in [(2, -1), (3, 2), (16, 3)] {
        let from = DecimalDType::try_new(p, s)?;
        let ty = DType::Decimal(from, Nullability::NonNullable);
        let root = DType::struct_([("d", ty.clone())], Nullability::NonNullable);
        let values = [-99_i64, -1, 0, 1, 99];
        let array = DecimalArray::from_iter(values, from).into_array();
        let rows = StructArray::try_new(
            FieldNames::from(["d"]),
            vec![array],
            values.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let zones = values.map(|v| Zone {
            min: Some(decimal(v, from)),
            upper: Some(InclusiveUpper(decimal(v, from))),
            null_count: Some(0),
            ..Zone::default()
        });
        let table = ZoneTable::from_zones(ty, [1, 2, 3, 4, 5].into(), &zones, &mut ctx)?;
        for order in [
            FloatOrder::TotalOrder,
            FloatOrder::Ieee754,
            FloatOrder::ZerosEqual,
            FloatOrder::Canonical,
        ] {
            for op in OPS {
                for n in [-0.01, -0.0, 0.0, 0.001, 0.01, f64::NAN, f64::INFINITY] {
                    let expr = compare_with_mode(
                        op,
                        CompareMode::new(order),
                        cast(
                            col("d"),
                            DType::Primitive(PType::F64, Nullability::NonNullable),
                        ),
                        lit(n),
                    )
                    .bind(&root)?;
                    let tests = Conditions::compile(&root, Some(&expr), &[])?;
                    let test = tests.get(ConditionId(0));
                    let hits = test.filter(&rows, &mut ctx)?;
                    let proof = test.prove(0..5, &[(&FieldOrdinal(0).into(), &table)], &mut ctx)?;
                    for row in 0..5 {
                        assert!(
                            proof.permits(row, hits.value(row as usize)),
                            "{expr} {order:?} {row}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn decimal_between_uses_both_stored_endpoints() -> VortexResult<()> {
    let from = DecimalDType::new(4, 2);
    let to = DecimalDType::new(6, 3);
    let ty = DType::Decimal(from, Nullability::NonNullable);
    let root = DType::struct_([("d", ty.clone())], Nullability::NonNullable);
    let test = Between
        .new_expr(
            BetweenOptions {
                lower_strict: StrictComparison::Strict,
                upper_strict: StrictComparison::NonStrict,
            },
            [
                cast(col("d"), DType::Decimal(to, Nullability::NonNullable)),
                lit(decimal(-10, to)),
                lit(decimal(15, to)),
            ],
        )
        .bind(&root)?;
    let tests = Conditions::compile(&root, Some(&test), &[])?;
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let zones = [-1, 0, 1, 2].map(|n| Zone {
        min: Some(decimal(n, from)),
        upper: Some(InclusiveUpper(decimal(n, from))),
        null_count: Some(0),
        ..Zone::default()
    });
    let table = ZoneTable::from_zones(ty, [1, 2, 3, 4].into(), &zones, &mut ctx)?;
    let proof =
        tests
            .get(ConditionId(0))
            .prove(0..4, &[(&FieldOrdinal(0).into(), &table)], &mut ctx)?;
    for row in 0..4 {
        assert_eq!(proof.permits(row, true), (1..3).contains(&row));
        assert_eq!(proof.permits(row, false), !(1..3).contains(&row));
    }
    Ok(())
}
