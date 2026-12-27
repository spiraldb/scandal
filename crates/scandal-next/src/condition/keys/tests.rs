use std::cell::Cell;
use std::sync::Arc;

use scandal::FieldOrdinal;
use vortex_array::arrays::{ChunkedArray, DictArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::Nullability::{NonNullable, Nullable};
use vortex_array::scalar::Scalar;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_expr::{col, lit, not};
use vortex_functions::expr::in_list;
use vortex_sequence::Sequence;

use super::{Domain, Keys};
use crate::condition::{Conditions, InclusiveUpper, Zone, ZoneTable};
use crate::plan::{FloatOrder, SortDirection, SortKey};
use crate::tests::work::ZONES;

#[test]
fn gallop_skips_zones_without_losing_ties() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    for descending in [false, true] {
        let mut values: Vec<_> = (0..4096_i32).map(|i| i / 3).collect();
        if descending {
            values.reverse();
        }
        let column = PrimitiveArray::from_iter(values.iter().copied()).into_array();
        let rows = StructArray::try_from_iter([("x", column.clone())])?.into_array();
        let keys = [0_i32, 1, 708, 708, 1300, 1500];
        let list = Scalar::list(
            Arc::new(column.dtype().clone()),
            keys.map(Scalar::from).to_vec(),
            NonNullable,
        );
        let expr = in_list(col("x"), lit(list));
        let zones: Vec<_> = values
            .iter()
            .map(|&v| Zone {
                min: Some(Scalar::from(v)),
                upper: Some(InclusiveUpper(Scalar::from(v))),
                ..Default::default()
            })
            .collect();
        let n = rows.len() as u64;
        let table =
            ZoneTable::from_zones(column.dtype().clone(), (1..=n).collect(), &zones, &mut ctx)?;
        for test in [expr.clone(), not(expr)] {
            let bound = test.bind(rows.dtype())?;
            let tests = Conditions::compile(rows.dtype(), Some(&bound), &[], &session)?;
            let c = tests.iter().next().unwrap();
            let mut search = c.search().unwrap();
            search.declare(
                c,
                0..n,
                SortKey {
                    field: FieldOrdinal(0),
                    direction: if descending {
                        SortDirection::Descending
                    } else {
                        SortDirection::Ascending
                    },
                    nulls: None,
                    comparator: FloatOrder::TotalOrder,
                },
            );
            // The split crosses a tie. Both the expression on the original
            // chunks and a materialized intersection must keep both sides.
            let chunks = ChunkedArray::try_new(
                vec![column.slice(0..2)?, column.slice(2..column.len())?],
                column.dtype().clone(),
            )?
            .into_array();
            let input = StructArray::try_from_iter([("x", chunks.clone())])?.into_array();
            let expected = c.filter(&rows, &mut ctx)?;
            let time = Cell::new(0);
            let now = || time.replace(time.get() + 1);
            for _ in 0..3 {
                let mask = search.filter(&(0..n), &chunks, &mut ctx, &now, |_, ctx| {
                    c.filter(&input, ctx)
                })?;
                assert_eq!(mask, expected);
            }
            let before = ZONES.get();
            let proof = search.zones(c, 0..n, &table, &mut ctx)?.unwrap();
            assert!(ZONES.get() - before < rows.len() / 10);
            for (i, v) in values.iter().enumerate() {
                let row = i as u64;
                assert_eq!(proof.accept.contains(row), expected.value(i));
                assert_eq!(proof.reject.contains(row), !expected.value(i));
                assert_eq!(!search.window(&(row..row + 1)).is_empty(), keys.contains(v));
            }
            assert_eq!(
                search.decoded(&(0..n), &column, &mut ctx, &|| 0)?.unwrap(),
                expected
            );
        }
    }
    Ok(())
}

#[test]
fn byte_dictionary_order_is_checked_on_rows() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let values = VarBinViewArray::from_iter_str(["z", "a", "g"]).into_array();
    let keys = ["a", "b", "d", "z", "é"].map(Scalar::from).to_vec();
    let list = Scalar::list(values.dtype().clone(), keys, NonNullable);
    let expr = in_list(col("x"), lit(list));
    for (sorted, codes) in [(true, [1u32, 1, 2, 0]), (false, [0, 1, 0, 2])] {
        let codes = PrimitiveArray::from_iter(codes).into_array();
        let column = DictArray::try_new(codes, values.clone())?.into_array();
        let rows = StructArray::try_from_iter([("x", column.clone())])?.into_array();
        let bound = expr.clone().bind(rows.dtype())?;
        let tests = Conditions::compile(rows.dtype(), Some(&bound), &[], &session)?;
        let condition = tests.iter().next().unwrap();
        let found = condition
            .search()
            .unwrap()
            .decoded(&(0..4), &column, &mut ctx, &|| 0)?;
        assert_eq!(found.is_some(), sorted);
        if let Some(mask) = found {
            assert_eq!(mask, condition.filter(&rows, &mut ctx)?);
        }
    }
    Ok(())
}

#[test]
fn bytewise_order_and_sql_nulls() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let column = VarBinViewArray::from_iter_nullable_str([
        None,
        Some(""),
        Some("a"),
        Some("a"),
        Some("a\0"),
        Some("ab"),
        Some("é"),
    ])
    .into_array();
    let rows = StructArray::try_from_iter([("x", column.clone())])?.into_array();
    let dtype = column.dtype().clone();
    // Split a tie across pages, and isolate the null in its own page.
    let chunks = ChunkedArray::try_new(
        vec![
            column.slice(0..1)?,
            column.slice(1..3)?,
            column.slice(3..column.len())?,
        ],
        dtype.clone(),
    )?
    .into_array();
    // A page without order falls back independently of its neighbours.
    let mixed = ChunkedArray::try_new(
        vec![
            column.slice(0..3)?,
            VarBinViewArray::from_iter_nullable_str([
                Some("é"),
                Some("a"),
                Some("ab"),
                Some("a\0"),
            ])
            .into_array(),
        ],
        dtype.clone(),
    )?
    .into_array();
    for null in [false, true] {
        let mut keys = vec![
            Scalar::from("é").cast(&dtype)?,
            Scalar::from("a").cast(&dtype)?,
        ];
        if null {
            keys.push(Scalar::null(dtype.with_nullability(Nullable)));
        }
        let expr = in_list(
            col("x"),
            lit(Scalar::list(Arc::new(dtype.clone()), keys, NonNullable)),
        );
        for test in [expr.clone(), not(expr)] {
            let bound = test.bind(rows.dtype())?;
            let tests = Conditions::compile(rows.dtype(), Some(&bound), &[], &session)?;
            let c = tests.iter().next().unwrap();
            let expected = c.filter(&rows, &mut ctx)?;
            for input in [&column, &chunks] {
                assert_eq!(
                    c.search().unwrap().filter(
                        &(0..rows.len() as u64),
                        input,
                        &mut ctx,
                        &|| 0,
                        |_, _| panic!("sorted page")
                    )?,
                    expected
                );
            }
            let batch = StructArray::try_from_iter([("x", mixed.clone())])?.into_array();
            let expected = c.filter(&batch, &mut ctx)?;
            let mask = c.search().unwrap().filter(
                &(0..mixed.len() as u64),
                &mixed,
                &mut ctx,
                &|| 0,
                |page, ctx| {
                    assert_eq!(page.len(), 4);
                    let input = StructArray::try_from_iter([("x", page.clone())])?.into_array();
                    c.filter(&input, ctx)
                },
            )?;
            assert_eq!(mask, expected);
        }
    }
    Ok(())
}

#[test]
fn equal_prefix_does_not_settle_a_struct_key() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let x = StructArray::try_from_iter([
        (
            "prefix",
            PrimitiveArray::from_iter([3_i32, 3, 3, 4]).into_array(),
        ),
        (
            "suffix",
            VarBinViewArray::from_iter_nullable_str([None, Some("a"), Some("ab"), Some("a")])
                .into_array(),
        ),
    ])?
    .into_array();
    let rows = StructArray::try_from_iter([("x", x.clone())])?.into_array();
    let points: Vec<_> = (0..x.len())
        .map(|i| x.execute_scalar(i, &mut ctx))
        .collect::<VortexResult<_>>()?;
    let list = Scalar::list(
        Arc::new(x.dtype().clone()),
        vec![points[2].clone(), points[0].clone(), points[2].clone()],
        NonNullable,
    );
    let expr = in_list(col("x"), lit(list)).bind(rows.dtype())?;
    let keys = Keys::new(&expr).unwrap();
    let tests = Conditions::compile(rows.dtype(), Some(&expr), &[], &session)?;
    let expected = tests.iter().next().unwrap().filter(&rows, &mut ctx)?;
    for (i, x) in points.into_iter().enumerate() {
        assert_eq!(
            keys.truth(&Domain::point(x)).decision(),
            Some(expected.value(i))
        );
    }
    Ok(())
}

#[test]
fn sequence_positions_match_materialized_rows() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    for (base, step) in [(i64::MAX, -3), (i64::MIN, 3), (-5, 0), (5, -2)] {
        let seq = Sequence::try_new_typed(base, step, Nullable, 17)?.into_array();
        let values =
            PrimitiveArray::from_option_iter((0..17).map(|i| Some(base + step * i))).into_array();
        let rows = StructArray::try_from_iter([("x", values)])?.into_array();
        let dtype = seq.dtype().clone();
        for null in [false, true] {
            let mut keys = [i64::MIN, i64::MAX, base, base + step * 16, 0, -1, 1]
                .map(|v| Scalar::primitive(v, Nullable))
                .to_vec();
            if null {
                keys.push(Scalar::null(dtype.clone()));
            }
            let expr = in_list(
                col("x"),
                lit(Scalar::list(Arc::new(dtype.clone()), keys, NonNullable)),
            );
            for test in [expr.clone(), not(expr)] {
                let bound = test.bind(rows.dtype())?;
                let tests = Conditions::compile(rows.dtype(), Some(&bound), &[], &session)?;
                let c = tests.iter().next().unwrap();
                let expected = c.filter(&rows, &mut ctx)?;
                let actual = c.search().unwrap().filter(
                    &(0..17),
                    &seq,
                    &mut ctx,
                    &|| panic!("sequence materialized"),
                    |_, _| panic!("ordinary membership"),
                )?;
                assert_eq!(actual, expected);
            }
        }
    }
    Ok(())
}
