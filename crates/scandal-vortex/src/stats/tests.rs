#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Fixtures specify which bounds and counts must be available."
)]

use std::num::NonZeroUsize;

use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::all_nan::AllNan;
use vortex_array::aggregate_fn::fns::all_non_nan::AllNonNan;
use vortex_array::aggregate_fn::fns::all_non_null::AllNonNull;
use vortex_array::aggregate_fn::fns::all_null::AllNull;
use vortex_array::aggregate_fn::fns::bounded_max::{
    BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN, BoundedMax, BoundedMaxOptions,
};
use vortex_array::aggregate_fn::fns::bounded_min::{BoundedMin, BoundedMinOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::{EmptyOptions, NumericalAggregateOpts};
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_layout::layouts::file_stats::{AggregateStat, AggregateStats};
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use super::{extract::zone_stats_from_aggregate_stats, zone_table::decode};
#[test]
fn extract_zone_stats_decodes_bounded_min_and_bounded_max_struct() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let max_bytes = NonZeroUsize::new(8).expect("non-zero");
    let bmin_fn = BoundedMin.bind(BoundedMinOptions { max_bytes });
    let bmax_fn = BoundedMax.bind(BoundedMaxOptions { max_bytes });
    let nc_fn = NullCount.bind(EmptyOptions);

    let bmin_col = VarBinArray::from_iter(
        [Some("alpha"), Some("mu"), None],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let bmax_bound = VarBinArray::from_iter(
        [Some("delta"), Some("invalid"), Some("hidden")],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let bmax_unknown = BoolArray::from_iter([false, true, false]).into_array();
    let bmax_col = StructArray::try_new(
        [BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN].into(),
        vec![bmax_bound, bmax_unknown],
        3,
        Validity::Array(BoolArray::from_iter([true, true, false]).into_array()),
    )?
    .into_array();
    let nc_col = PrimitiveArray::from_iter([0_u64, 1_u64, 4_u64]).into_array();

    let st = StructArray::from_fields(&[
        (bmin_fn.to_string().as_str(), bmin_col),
        (bmax_fn.to_string().as_str(), bmax_col),
        (nc_fn.to_string().as_str(), nc_col),
    ])?;

    let col_dt = DType::Utf8(Nullability::Nullable);
    let legacy = decode(&st, 4, 12, col_dt.clone(), &[], &mut ctx)?;
    assert!(legacy.claim(0, &mut ctx)?.min.is_some());
    let other = BoundedMin.bind(BoundedMinOptions {
        max_bytes: NonZeroUsize::new(4).unwrap(),
    });
    let mismatch = decode(&st, 4, 12, col_dt.clone(), &[other], &mut ctx)?;
    for zone in 0..3 {
        assert!(mismatch.claim(zone, &mut ctx)?.min.is_none());
    }
    let table = decode(&st, 4, 12, col_dt, &[bmin_fn, bmax_fn, nc_fn], &mut ctx)?;
    let first = table.claim(0, &mut ctx)?;
    assert_eq!(
        first.min,
        Some(Scalar::utf8("alpha", Nullability::Nullable))
    );
    assert_eq!(
        first.upper.unwrap().0,
        Scalar::utf8("delta", Nullability::Nullable)
    );
    assert!(!first.min_exact && !first.max_exact);
    let second = table.claim(1, &mut ctx)?;
    assert_eq!(second.min, Some(Scalar::utf8("mu", Nullability::Nullable)));
    assert!(second.upper.is_none());
    assert!(table.claim(2, &mut ctx)?.upper.is_none());
    Ok(())
}

#[test]
fn zone_stats_from_aggregate_stats_sets_zero_nan_count_for_non_floats() {
    let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let min_fn = Min.bind(NumericalAggregateOpts::default());
    let max_fn = Max.bind(NumericalAggregateOpts::default());
    let nc_fn = NullCount.bind(EmptyOptions);

    let agg_stats = AggregateStats::new(vec![
        AggregateStat::from_value(
            min_fn,
            Precision::Exact(Scalar::primitive(42_i64, Nullability::Nullable)),
        ),
        AggregateStat::from_value(
            max_fn,
            Precision::Exact(Scalar::primitive(42_i64, Nullability::Nullable)),
        ),
        AggregateStat::from_value(
            nc_fn,
            Precision::Exact(Scalar::primitive(0_u64, Nullability::Nullable)),
        ),
    ]);

    let zs = zone_stats_from_aggregate_stats(&agg_stats, &col_dt, 1).expect("zone stats");
    assert_eq!(zs.nan_count, Some(0));

    assert_eq!(zs.min, zs.upper.map(|u| u.0));
    assert_eq!(zs.null_count, Some(0));
}

#[test]
fn only_exact_true_flags_supply_file_and_zone_counts() -> VortexResult<()> {
    let mut ctx = scandal::session::new_scan_session().create_execution_ctx();
    let dtype = DType::Primitive(PType::F64, Nullability::Nullable);
    for (flag, stat, count) in [
        (AllNull.bind(EmptyOptions), Stat::NullCount, 3),
        (AllNonNull.bind(EmptyOptions), Stat::NullCount, 0),
        (AllNan.bind(EmptyOptions), Stat::NaNCount, 3),
        (AllNonNan.bind(EmptyOptions), Stat::NaNCount, 0),
    ] {
        let counts = |n| {
            if stat == Stat::NullCount {
                (n, None)
            } else {
                (None, n)
            }
        };
        for (value, expected) in [
            (Precision::Exact(Scalar::from(true)), Some(count)),
            (Precision::Exact(Scalar::from(false)), None),
            (Precision::Inexact(Scalar::from(true)), None),
            (Precision::Absent, None),
        ] {
            let stats = AggregateStats::new(vec![AggregateStat::from_value(flag.clone(), value)]);
            let z = zone_stats_from_aggregate_stats(&stats, &dtype, 3).unwrap();
            assert_eq!((z.null_count, z.nan_count), counts(expected), "{flag}");
        }
        // A count may be present for only some zones. The last zone is short.
        let table = StructArray::from_fields(&[
            (
                flag.to_string().as_str(),
                BoolArray::from_iter([Some(false), None, Some(false), Some(true)]).into_array(),
            ),
            (
                stat.name(),
                PrimitiveArray::from_option_iter([None, None, Some(2_u64), None]).into_array(),
            ),
        ])?;
        let zones = decode(
            &table,
            4,
            15,
            dtype.clone(),
            std::slice::from_ref(&flag),
            &mut ctx,
        )?;
        for (i, expected) in [None, None, Some(2), Some(count)].into_iter().enumerate() {
            let z = zones.claim(i, &mut ctx)?;
            assert_eq!(
                (z.null_count, z.nan_count),
                counts(expected),
                "{flag} zone {i}"
            );
        }
    }
    Ok(())
}

#[test]
fn scalar_and_columnar_bounds_sanitize_nan_and_signed_zero() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let table = StructArray::from_fields(&[
        (
            Stat::Min.name(),
            PrimitiveArray::from_iter([0.0_f64, f64::NAN, 3.5]).into_array(),
        ),
        (
            Stat::Max.name(),
            PrimitiveArray::from_iter([-0.0_f64, f64::NAN, 5.5]).into_array(),
        ),
        (
            Stat::NaNCount.name(),
            PrimitiveArray::from_iter([0_u64, 4, 0]).into_array(),
        ),
    ])?;
    let table = decode(
        &table,
        4,
        9,
        DType::Primitive(PType::F64, Nullability::NonNullable),
        &[],
        &mut ctx,
    )?;
    let first = table.claim(0, &mut ctx)?;
    assert_eq!(
        f64::try_from(&first.min.unwrap())?.to_bits(),
        (-0.0_f64).to_bits()
    );
    assert_eq!(f64::try_from(&first.upper.unwrap().0)?.to_bits(), 0);
    let second = table.claim(1, &mut ctx)?;
    assert!(second.min.is_none() && second.upper.is_none());
    Ok(())
}

#[test]
fn equal_legacy_prefixes_require_both_precision_flags() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let dtype = DType::Utf8(Nullability::Nullable);
    let values =
        VarBinArray::from_iter([Some("α"), Some("β"), Some("γ")], dtype.clone()).into_array();
    let table = StructArray::from_fields(&[
        (Stat::Min.name(), values.clone()),
        (Stat::Max.name(), values),
        (
            MIN_IS_TRUNCATED,
            BoolArray::from_iter([false, true, false]).into_array(),
        ),
        (
            MAX_IS_TRUNCATED,
            BoolArray::from_iter([false, false, true]).into_array(),
        ),
    ])?;
    let upper_only = StructArray::from_fields(&[
        (
            Stat::Max.name(),
            VarBinArray::from_iter([Some("α"), Some("β")], dtype.clone()).into_array(),
        ),
        (
            MAX_IS_TRUNCATED,
            BoolArray::from_iter([false, true]).into_array(),
        ),
    ])?;
    let upper_only = decode(&upper_only, 4, 8, dtype.clone(), &[], &mut ctx)?;
    assert!(upper_only.claim(0, &mut ctx)?.max_exact);
    assert!(upper_only.claim(1, &mut ctx)?.upper.is_none());
    let table = decode(&table, 4, 12, dtype, &[], &mut ctx)?;
    for i in 0..3 {
        let zone = table.claim(i, &mut ctx)?;
        assert_eq!(zone.min_exact && zone.max_exact, i == 0);
        assert_eq!(zone.upper.is_some(), i == 0);
    }
    Ok(())
}

#[test]
fn sum_only_zone_maps_preserve_nan_policy() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = session.create_execution_ctx();
    let include = Sum.bind(NumericalAggregateOpts::include_nans());
    for (name, aggregates, skips) in [
        (Stat::Sum.name().to_string(), vec![], true),
        (include.to_string(), vec![include], false),
    ] {
        let values = PrimitiveArray::from_option_iter([Some(3.5_f64), None]).into_array();
        let stats = StructArray::from_fields(&[(name.as_str(), values)])?;
        let dtype = DType::Primitive(PType::F64, Nullability::Nullable);
        let zones = decode(&stats, 4, 7, dtype, &aggregates, &mut ctx)?;
        let first = zones.claim(0, &mut ctx)?;
        assert_eq!(first.sum_skips_nans, skips);
        assert_eq!(first.sum.unwrap().as_primitive().as_::<f64>(), Some(3.5));
        assert!(zones.claim(1, &mut ctx)?.sum.is_none());
    }
    Ok(())
}
