use super::*;
use crate::condition::{Conditions, InclusiveUpper, Zone, ZoneTable};
use crate::session::new_scan_session;
use scandal_vortex_kernels::expr::Utf8PrefixInOptions;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{
    Nullability::{NonNullable, Nullable},
    PType,
};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, FloatOrder};
use vortex_error::VortexResult;
use vortex_expr::{and, col, lit, lt, not, or};
use vortex_functions::expr::{in_list_of_with_mode, is_null, like};

#[test]
fn decisive_regions_fix_both_populations() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(new_scan_session());
    let prefix = like(col("x"), lit("a\u{10ffff}%"));
    let strings = Zone {
        min: Some("a\u{10ffff}".into()),
        upper: Some(InclusiveUpper("a\u{10ffff}z".into())),
        null_count: Some(0),
        distinct_count: Some(4),
        ..Zone::default()
    };
    let ints = Zone {
        min: Some(12i64.into()),
        null_count: Some(0),
        distinct_count: Some(4),
        ..Zone::default()
    };
    let smaller = lt(col("x"), lit(12_i64));
    for (dtype, zone, filter, passes) in [
        (DType::Utf8(Nullable), strings.clone(), prefix.clone(), true),
        (DType::Utf8(Nullable), strings, not(prefix), false),
        (
            DType::Primitive(PType::I64, Nullable),
            ints.clone(),
            smaller.clone(),
            false,
        ),
        (
            DType::Primitive(PType::I64, Nullable),
            ints,
            not(smaller),
            true,
        ),
    ] {
        let root = DType::struct_([("x", dtype.clone())], NonNullable);
        let table = ZoneTable::from_zones(dtype.clone(), [8].into(), &[zone], &mut ctx)?;
        let condition = Conditions::compile(&root, Some(&filter.bind(&root)?), &[])?;
        let ordinal = FieldOrdinal(0);
        let decision =
            condition
                .iter()
                .next()
                .unwrap()
                .prove(0..8, &[(&ordinal.into(), &table)], &mut ctx)?;
        let facts = table.column_facts(&dtype, &mut ctx);
        let scan = Cardinality::Exact(8).estimate(&root, [&filter], |_| facts.clone());
        assert!(decision.permits(0, passes));
        assert!(!decision.permits(0, !passes));
        assert_eq!(scan.cardinality().rows(), if passes { 8 } else { 0 });
        assert_eq!(
            scan.distinct(ordinal, &facts, None).unwrap().rows(),
            if passes { 4 } else { 0 }
        );
    }
    Ok(())
}

#[test]
fn null_in_a_list_changes_misses_without_enlarging_the_hit_set() -> VortexResult<()> {
    let ty = DType::Primitive(PType::I64, Nullable);
    let root = DType::struct_([("x", ty.clone())], NonNullable);
    let filter = in_list_of_with_mode(
        col("x"),
        ty.clone(),
        vec![1i64.into(), Scalar::null(ty)],
        CompareMode::TOTAL_ORDER,
    )?;
    let facts = ColumnFacts::zone(
        Zone {
            min: Some(1i64.into()),
            upper: Some(InclusiveUpper(4i64.into())),
            null_count: Some(2),
            distinct_count: Some(4),
            ..Zone::default()
        },
        10,
    );
    for (expr, n) in [(filter.clone(), 2), (not(filter), 0)] {
        let estimate = Cardinality::Exact(10).estimate(&root, [&expr], |_| facts.clone());
        assert_eq!(estimate.cardinality().rows(), n);
        assert_eq!(
            estimate
                .distinct(FieldOrdinal(0), &facts, None)
                .unwrap()
                .rows(),
            n / 2
        );
    }
    Ok(())
}

#[test]
fn non_ordered_keys_and_malformed_prefixes_cannot_prove_absence() -> VortexResult<()> {
    let ty = DType::Primitive(PType::F64, NonNullable);
    let root = DType::struct_([("x", ty.clone())], NonNullable);
    let filter = in_list_of_with_mode(
        col("x"),
        ty,
        vec![f64::NAN.into()],
        CompareMode::new(FloatOrder::Canonical),
    )?;
    let estimate = Cardinality::Exact(10).filtered(&root, [&filter], |_| ColumnFacts::default());
    assert!(estimate.rows() > 0);
    let d = Domain::point("az".into());
    for malformed in [
        Utf8PrefixInOptions::new(1, &["ab"], &[]),
        Utf8PrefixInOptions::new(1, &["a"], &["ab"]),
    ] {
        assert_eq!(d.prefixes(&malformed).decision(), None);
    }
    Ok(())
}

#[test]
fn null_proofs_follow_all_passing_branches() {
    let int = DType::Primitive(PType::I64, Nullable);
    let root = DType::struct_([("x", int.clone()), ("y", int)], NonNullable);
    let xy = lt(col("x"), col("y"));
    let x = lt(col("x"), lit(2_i64));
    let y = lt(col("y"), lit(2_i64));
    for (filter, required) in [
        (xy.clone(), [true, true]),
        (or(x.clone(), xy), [true, false]),
        (or(x.clone(), y.clone()), [false, false]),
        (not(and(x.clone(), y.clone())), [false, false]),
        (not(or(x.clone(), y)), [true, true]),
        (or(x.clone(), is_null(col("x"))), [false, false]),
        (and(x, is_null(col("y"))), [true, false]),
        (not(is_null(col("y"))), [false, true]),
    ] {
        let scan = Cardinality::Estimate(0).estimate(&root, [&filter], |_| ColumnFacts::default());
        assert_eq!(
            [0, 1].map(|i| scan.rejects_null(FieldOrdinal(i))),
            required,
            "{filter}"
        );
    }
}
