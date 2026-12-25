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
use vortex_buffer::buffer;
use vortex_error::VortexResult;
use vortex_expr::stats::rewrite::BoundExpressionPruneExt;
use vortex_expr::{gt, lit, root};
use vortex_layout::layouts::file_stats::{AggregateStat, AggregateStats};
use vortex_layout::layouts::zoned::zone_map::ZoneMap;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use scandal::compile::EvidenceEvaluator;
#[cfg(any(feature = "probe", feature = "merge"))]
use scandal::plan::MetadataRequest;
#[cfg(any(feature = "probe", feature = "merge"))]
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};

use super::extract::zone_stats_from_aggregate_stats;
use crate::format::VortexZoneTable;

#[test]
fn extract_zone_stats_decodes_bounded_min_and_bounded_max_struct() -> VortexResult<()> {
    let session = crate::tests::make_vortex_session();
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
    assert!(legacy.stats(&mut ctx)?[0].as_ref().unwrap().min.is_some());
    // With declarations even a correctly named field needs matching options.
    let other = BoundedMin.bind(BoundedMinOptions {
        max_bytes: NonZeroUsize::new(4).unwrap(),
    });
    let mismatch = VortexZoneTable::new(&st, 4, 12, col_dt.clone(), Arc::from([other]));
    let unknown = mismatch.stats(&mut ctx)?;
    let first = unknown[0].as_ref().unwrap();
    assert!(first.min.is_none() && first.max.is_none());
    let table = VortexZoneTable::new(&st, 4, 12, col_dt, Arc::from([bmin_fn, bmax_fn, nc_fn]));
    let facts = table.stats(&mut ctx)?;
    let zones: Vec<_> = facts.iter().flatten().collect();
    assert_eq!(zones.len(), 3);

    // Zone 0: valid BoundedMin ("alpha") and BoundedMax ("delta", unknown = false), inexact.
    assert_eq!(
        zones[0].min,
        Some(Scalar::utf8("alpha", Nullability::Nullable))
    );
    assert_eq!(
        zones[0].max,
        Some(Scalar::utf8("delta", Nullability::Nullable))
    );
    assert_eq!(zones[0].null_count, Some(0));
    assert_eq!(zones[0].nan_count, Some(0));
    assert!(!zones[0].is_exact);

    // Zone 1: BoundedMax has `unknown = true` -> max suppressed to `None`, min preserved.
    assert_eq!(
        zones[1].min,
        Some(Scalar::utf8("mu", Nullability::Nullable))
    );
    assert_eq!(zones[1].max, None);
    assert_eq!(zones[1].null_count, Some(1));
    assert_eq!(zones[1].nan_count, Some(0));
    assert!(!zones[1].is_exact);

    // Zone 2: all-null zone -> both min and max are `None`.
    assert_eq!(zones[2].min, None);
    assert_eq!(zones[2].max, None);
    assert_eq!(zones[2].null_count, Some(4));
    assert_eq!(zones[2].nan_count, Some(0));
    assert!(!zones[2].is_exact);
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
    assert!(
        zs.is_exact_constant(),
        "non-float constant file stats must satisfy is_exact_constant()"
    );
}

#[test]
fn upstream_zone_map_prunes_bounded_max_and_short_trailing_zone() -> VortexResult<()> {
    let session = crate::tests::make_vortex_session();
    EvidenceEvaluator::ensure_rules_registered(&session);
    let col_dt = DType::Primitive(PType::I64, Nullability::Nullable);
    let min_fn = Min.bind(NumericalAggregateOpts::default());
    let max_fn = Max.bind(NumericalAggregateOpts::default());
    let nc_fn = NullCount.bind(EmptyOptions);

    let st = StructArray::from_fields(&[
        (
            min_fn.to_string().as_str(),
            PrimitiveArray::from_option_iter([Some(1_i64), Some(50), None]).into_array(),
        ),
        (
            max_fn.to_string().as_str(),
            PrimitiveArray::from_option_iter([Some(10_i64), Some(90), None]).into_array(),
        ),
        (
            nc_fn.to_string().as_str(),
            PrimitiveArray::new(buffer![0_u64, 0, 2], Validity::AllValid).into_array(),
        ),
    ])?;

    let zm = ZoneMap::try_new(
        col_dt.clone(),
        st,
        Arc::from([min_fn, max_fn, nc_fn]),
        4,
        10,
    )?;
    let pred = gt(root(), lit(25_i64)).bind(&col_dt)?;
    let falsify = pred.falsify(&session)?.expect("falsifier for root > 25");
    let mask = zm.prune(&falsify, &session)?;
    // Zone 0 (`max = 10 <= 25`) and Zone 2 (`2` rows, `null_count = 2` -> `max = null` / `all_null`)
    // falsify cleanly via `ZoneMap::prune` (`row_count` short-trailing-zone aware!).
    assert!(mask.value(0));
    assert!(!mask.value(1));
    Ok(())
}

#[test]
fn scalar_and_columnar_bounds_sanitize_nan_and_signed_zero() -> VortexResult<()> {
    let session = crate::tests::make_vortex_session();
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
    let facts = table.stats(&mut ctx)?;
    for (stat, expected) in [(Stat::Min, -0.0_f64), (Stat::Max, 0.0_f64)] {
        let column = table
            .proof_column(&stat.aggregate_fn().unwrap(), &mut ctx)?
            .unwrap();
        let zero = f64::try_from(&column.execute_scalar(0, &mut ctx)?)?;
        assert_eq!(zero.to_bits(), expected.to_bits());
        assert!(column.execute_scalar(1, &mut ctx)?.is_null());
    }
    assert!(!facts[0].as_ref().unwrap().is_exact);
    assert!(facts[1].as_ref().unwrap().max.is_none());
    assert!(facts[2].as_ref().unwrap().is_exact);
    Ok(())
}

#[test]
fn equal_legacy_prefixes_require_both_precision_flags() -> VortexResult<()> {
    let session = crate::tests::make_vortex_session();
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
    let facts = table.stats(&mut ctx)?;
    let upper = table
        .proof_column(&Stat::Max.aggregate_fn().unwrap(), &mut ctx)?
        .unwrap();
    for (i, fact) in facts.iter().enumerate() {
        let fact = fact.as_ref().unwrap();
        assert_eq!(fact.is_exact, i == 0);
        assert_eq!(
            fact.upper_bound().is_some(),
            !upper.execute_scalar(i, &mut ctx)?.is_null()
        );
    }
    Ok(())
}

#[cfg(any(feature = "probe", feature = "merge"))]
#[test]
fn zone_table_strict_sorted_distinguishes_non_strict_nulls_and_multi_row_all_null()
-> VortexResult<()> {
    let session = crate::tests::make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let non_strict_fn = IsSorted.bind(IsSortedOptions { strict: false });
    let strict_fn = IsSorted.bind(IsSortedOptions { strict: true });

    // Zones (zone_len = 4, total_rows = 17):
    // 0: non-strict only, 0 nulls         -> sorted=true,  strict=null
    // 1: strict partial,  0 nulls         -> sorted=true,  strict=true
    // 2: strict partial,  mixed nulls (1) -> sorted=null,  strict=null
    // 3: strict partial,  all-null (4)    -> sorted=true,  strict=null (multi-row all-null!)
    // 4: strict partial,  unknown null    -> sorted=null,  strict=null
    let non_strict_col = StructArray::from_fields(&[(
        "is_sorted",
        BoolArray::from_iter([true, false, false, false, false]).into_array(),
    )])?
    .into_array();
    let strict_partial_col = StructArray::from_fields(&[(
        "is_sorted",
        BoolArray::from_iter([false, true, true, true, true]).into_array(),
    )])?
    .into_array();
    let null_count_col = PrimitiveArray::new(
        buffer![0_u64, 0, 1, 4, 0],
        Validity::Array(BoolArray::from_iter([true, true, true, true, false]).into_array()),
    )
    .into_array();

    let raw = StructArray::from_fields(&[
        (non_strict_fn.to_string().as_str(), non_strict_col),
        (strict_fn.to_string().as_str(), strict_partial_col),
        (Stat::NullCount.name(), null_count_col),
    ])?;
    let table = VortexZoneTable::new(
        &raw,
        4,
        17,
        dtype.clone(),
        Arc::from([non_strict_fn.clone(), strict_fn.clone()]),
    );
    let input = root().bind(&dtype)?;
    let mut ask = |strict: bool| -> VortexResult<Vec<Option<bool>>> {
        let req = MetadataRequest::Exact(scandal::plan::AggRequest::expr(
            input.clone(),
            IsSorted.bind(IsSortedOptions { strict }),
        ));
        let col = table.answer(&req, &mut ctx)?.expect("is_sorted answer");
        (0..5)
            .map(|z| {
                let sc = col.execute_scalar(z, &mut ctx)?;
                Ok(if sc.is_null() {
                    None
                } else {
                    sc.as_bool_opt().and_then(|b| b.value())
                })
            })
            .collect()
    };

    assert_eq!(
        ask(false)?,
        vec![Some(true), Some(true), None, Some(true), None]
    );
    assert_eq!(ask(true)?, vec![None, Some(true), None, None, None]);

    // Legacy `is_strict_sorted` bool column also satisfies both strict and non-strict.
    let legacy_raw = StructArray::from_fields(&[
        (
            Stat::IsStrictSorted.name(),
            BoolArray::from_iter([true, false]).into_array(),
        ),
        (
            Stat::NullCount.name(),
            PrimitiveArray::from_iter([0_u64, 0_u64]).into_array(),
        ),
    ])?;
    let legacy_table = VortexZoneTable::new(&legacy_raw, 4, 8, dtype.clone(), Arc::from([]));
    for strict in [false, true] {
        let req = MetadataRequest::Exact(scandal::plan::AggRequest::expr(
            input.clone(),
            IsSorted.bind(IsSortedOptions { strict }),
        ));
        let col = legacy_table
            .answer(&req, &mut ctx)?
            .expect("legacy is_sorted answer");
        assert_eq!(
            col.execute_scalar(0, &mut ctx)?
                .as_bool_opt()
                .and_then(|b| b.value()),
            Some(true)
        );
        assert!(col.execute_scalar(1, &mut ctx)?.is_null());
    }
    Ok(())
}

#[test]
fn different_legacy_prefixes_do_not_certify_a_maximum() -> VortexResult<()> {
    let session = crate::tests::make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let dtype = DType::Utf8(Nullability::Nullable);
    let table = StructArray::from_fields(&[
        (Stat::Min.name(), VarBinArray::from_iter([Some("a")], dtype.clone()).into_array()),
        (Stat::Max.name(), VarBinArray::from_iter([Some("z")], dtype.clone()).into_array()),
        (MAX_IS_TRUNCATED, BoolArray::from_iter([true]).into_array()),
    ])?;
    let table = VortexZoneTable::new(&table, 2, 2, dtype, Arc::from([]));
    let upper = table.proof_column(&Stat::Max.aggregate_fn().unwrap(), &mut ctx)?.unwrap();
    assert!(upper.execute_scalar(0, &mut ctx)?.is_null());
    assert!(table.stat_at(0, &mut ctx)?.upper_bound().is_none());
    Ok(())
}

#[test]
fn different_legacy_prefixes_in_file_statistics() {
    let stats = AggregateStats::new(vec![
        AggregateStat::from_value(Stat::Min.aggregate_fn().unwrap(), Precision::Inexact("a".into())),
        AggregateStat::from_value(Stat::Max.aggregate_fn().unwrap(), Precision::Inexact("z".into())),
    ]);
    let zone = zone_stats_from_aggregate_stats(&stats, &DType::Utf8(Nullability::Nullable)).unwrap();
    assert!(zone.max.is_none());
}
