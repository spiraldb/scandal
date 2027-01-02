use crate::condition::{ConditionId, Conditions};
use crate::session::new_scan_session;
use scandal_vortex_kernels::ContainsAny;
use scandal_vortex_kernels::recipes;
use vortex_array::arrays::{
    ConstantArray, DictArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::{col, lit, or};
use vortex_functions::expr::{ilike, like, not_like};

#[test]
fn contains_any_matches_unfused_like() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(new_scan_session());
    let values = VarBinViewArray::from_iter_nullable_str([
        None,
        Some(""),
        Some("Xfoo\nbar"),
        Some("FOO"),
        Some("a%b"),
        Some("a_b"),
        Some(r"a\b"),
        Some("🦀é"),
        Some("ababa"),
        Some("axb"),
    ])
    .into_array();
    let codes = PrimitiveArray::from_option_iter(
        (0..u32::try_from(values.len())?)
            .map(Some)
            .chain([None, Some(2)]),
    );
    let dict = DictArray::try_new(codes.into_array(), values.clone())?.into_array();
    let null = Scalar::null(DType::Utf8(Nullability::Nullable));
    for input in [
        values,
        dict,
        ConstantArray::new(null, 3).into_array(),
        ConstantArray::new(Scalar::from("foo"), 3).into_array(),
    ] {
        let rows = StructArray::try_from_iter([("s", input)])?.into_array();
        for patterns in [
            ["%foo%", "%é%", "%aba%"],
            [r"%a\%b%", r"%a\_b%", r"%a\\b%"],
            ["%aba%", "%bab%", "%aba%"],
            ["%%", "%foo%", "%bar%"],
        ] {
            let [a, b, c] = patterns.map(|pattern| like(col("s"), lit(pattern)));
            let original = or(a, or(b, c)).bind(rows.dtype())?;
            let conditions = Conditions::compile(rows.dtype(), Some(&original), &[])?;
            let condition = conditions.get(ConditionId(0));
            assert!(condition.matches_index(&original));
            assert!(condition.expr().is::<ContainsAny>());
            let expected = recipes::apply(&rows, &original, &mut ctx)?;
            let actual = recipes::apply(&rows, condition.expr(), &mut ctx)?;
            assert_eq!(expected.dtype(), actual.dtype());
            for row in 0..rows.len() {
                assert_eq!(
                    actual.execute_scalar(row, &mut ctx)?,
                    expected.execute_scalar(row, &mut ctx)?,
                    "patterns {patterns:?}, row {row}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn contains_any_requires_same_field_and_literal_infixes() -> VortexResult<()> {
    let strings = VarBinViewArray::from_iter_nullable_str([Some("foo")]).into_array();
    let rows = StructArray::try_from_iter([("s", strings.clone()), ("t", strings)])?;
    for other in [
        like(col("t"), lit("%bar%")),
        like(col("s"), col("t")),
        like(
            col("s"),
            lit(Scalar::null(DType::Utf8(Nullability::Nullable))),
        ),
        like(col("s"), lit("%a_b%")),
        like(col("s"), lit("%a%b%")),
        like(col("s"), lit(r"%a\%")),
        like(col("s"), lit("prefix%")),
        ilike(col("s"), lit("%bar%")),
        not_like(col("s"), lit("%bar%")),
    ] {
        let original = or(like(col("s"), lit("%foo%")), other).bind(rows.dtype())?;
        let conditions = Conditions::compile(rows.dtype(), Some(&original), &[])?;
        assert_eq!(conditions.get(ConditionId(0)).expr(), &original);
    }
    Ok(())
}
