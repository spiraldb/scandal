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
use vortex_array::stats::Precision;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::buffer;
use vortex_error::VortexResult;
use vortex_expr::stats::rewrite::BoundExpressionPruneExt;
use vortex_expr::{gt, lit, root};
use vortex_layout::layouts::file_stats::{AggregateStat, AggregateStats};
use vortex_layout::layouts::zoned::zone_map::ZoneMap;

use scandal::compile::EvidenceEvaluator;

use super::extract::{extract_zone_stats_from_struct, zone_stats_from_aggregate_stats};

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
        [Some("delta"), None, None],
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
    let agg_fns = [bmin_fn, bmax_fn, nc_fn];
    let zones = extract_zone_stats_from_struct(&st, &col_dt, &agg_fns, &mut ctx)?;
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
