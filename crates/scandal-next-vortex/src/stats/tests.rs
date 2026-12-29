#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Fixtures specify which bounds and counts must be available."
)]

use std::num::NonZeroUsize;
use std::sync::Arc;

use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::bounded_max::{
    BOUNDED_MAX_BOUND, BOUNDED_MAX_UNKNOWN, BoundedMax, BoundedMaxOptions,
};
use vortex_array::aggregate_fn::fns::bounded_min::{BoundedMin, BoundedMinOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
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

use super::{VortexZoneTable, extract::zone_stats_from_aggregate_stats};
#[test]
fn extract_zone_stats_decodes_bounded_min_and_bounded_max_struct() -> VortexResult<()> {
    let session = scandal_next::session::new_scan_session();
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
    let legacy = VortexZoneTable::new(&st, 4, 12, col_dt.clone(), Arc::from([]));

    assert!(legacy.proof_column(Stat::Min, &mut ctx)?.is_some());
    // With declarations even a correctly named field needs matching options.
    let other = BoundedMin.bind(BoundedMinOptions {
        max_bytes: NonZeroUsize::new(4).unwrap(),
    });
    let mismatch = VortexZoneTable::new(&st, 4, 12, col_dt.clone(), Arc::from([other]));

    let unknown = mismatch.proof_column(Stat::Min, &mut ctx)?.unwrap();
    for zone in 0..3 {
        assert!(unknown.execute_scalar(zone, &mut ctx)?.is_null());
    }
    let table = VortexZoneTable::new(&st, 4, 12, col_dt, Arc::from([bmin_fn, bmax_fn, nc_fn]));

    let min = table.proof_column(Stat::Min, &mut ctx)?.unwrap();
    let max = table.proof_column(Stat::Max, &mut ctx)?.unwrap();
    assert_eq!(
        min.execute_scalar(0, &mut ctx)?,
        Scalar::utf8("alpha", Nullability::Nullable)
    );
    assert_eq!(
        max.execute_scalar(0, &mut ctx)?,
        Scalar::utf8("delta", Nullability::Nullable)
    );
    assert_eq!(
        min.execute_scalar(1, &mut ctx)?,
        Scalar::utf8("mu", Nullability::Nullable)
    );
    assert!(max.execute_scalar(1, &mut ctx)?.is_null());
    assert!(max.execute_scalar(2, &mut ctx)?.is_null());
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

    let zs = zone_stats_from_aggregate_stats(&agg_stats, &col_dt).expect("zone stats");
    assert_eq!(zs.nan_count, Some(0));

    assert_eq!(zs.min, zs.max);
    assert_eq!(zs.null_count, Some(0));
}

#[test]
fn scalar_and_columnar_bounds_sanitize_nan_and_signed_zero() -> VortexResult<()> {
    let session = scandal_next::session::new_scan_session();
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
    let table = VortexZoneTable::new(
        &table,
        4,
        9,
        DType::Primitive(PType::F64, Nullability::NonNullable),
        Arc::from([]),
    );
    for (stat, expected) in [(Stat::Min, -0.0_f64), (Stat::Max, 0.0_f64)] {
        let column = table.proof_column(stat, &mut ctx)?.unwrap();
        let zero = f64::try_from(&column.execute_scalar(0, &mut ctx)?)?;
        assert_eq!(zero.to_bits(), expected.to_bits());
        assert!(column.execute_scalar(1, &mut ctx)?.is_null());
    }

    Ok(())
}

#[test]
fn equal_legacy_prefixes_require_both_precision_flags() -> VortexResult<()> {
    let session = scandal_next::session::new_scan_session();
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
    let table = VortexZoneTable::new(&table, 4, 12, dtype, Arc::from([]));

    let min = table.exact_min_bits(&mut ctx)?;
    let max = table.exact_max_bits(&mut ctx)?;
    for i in 0..3 {
        assert_eq!(min.value(i) && max.value(i), i == 0);
    }
    Ok(())
}
