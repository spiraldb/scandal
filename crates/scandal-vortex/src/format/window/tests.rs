use std::sync::Arc;

use scandal::compile::ZoneStats;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, FieldId, NumericalAggregateOpts, ZoneBounds, ZoneSelection,
};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::{VortexWindowZoneStats, VortexZoneStatEntry};

#[test]
fn sparse_window_aggregates_keep_physical_ordinals_across_interleaved_requests() -> VortexResult<()>
{
    const ZONES: usize = 4097;
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = DType::struct_(
        [
            ("a", dtype.clone()),
            ("b", dtype.clone()),
            ("missing", dtype),
        ],
        Nullability::NonNullable,
    );
    let column = |hi: i64| -> Arc<[VortexZoneStatEntry]> {
        let min = Some(Scalar::from(1_i64));
        let max = Some(Scalar::from(hi));
        let entry = VortexZoneStatEntry {
            min: min.clone(),
            max: max.clone(),
            sum: Some(Scalar::from(1 + hi)),
            null_count: Some(0),
            has_nan: false,
            zone_stats: ZoneStats {
                min,
                max,
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            },
            is_sorted: false,
        };
        let mut entries = vec![entry; ZONES + 1];
        let last = &mut entries[ZONES];
        last.max = Some(Scalar::from(hi + 10));
        last.zone_stats.max = last.max.clone();
        last.sum = Some(Scalar::from(hi + 11));
        entries.into()
    };
    let window = VortexWindowZoneStats {
        projected: Default::default(),
        bounds: ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 2 * ZONES as u64,
        },
        zone_offset: 1,
        struct_dtype: root.clone(),
        cols: Arc::new(
            [(FieldId(0), column(7)), (FieldId(1), column(9))]
                .into_iter()
                .collect(),
        ),
    };
    let max = |id| {
        AggRequest::top_field(
            &root,
            FieldId(id),
            Max.bind(NumericalAggregateOpts::default()),
        )
    };
    let sum = SumV2.bind(NumericalAggregateOpts::default());
    let requests = [
        max(0)?,
        AggRequest::row_count(),
        max(1)?,
        max(2)?,
        AggRequest::top_field(&root, FieldId(0), sum)?,
    ];
    let live: ZoneSelection = (0..ZONES).map(|z| z == 2 || z == ZONES - 1).collect();
    let batch = window.aggregates(&requests, &live);
    assert_eq!(batch.len(), requests.len());
    assert_eq!(batch[1][0], Some(Scalar::from(2_u64)));
    assert_ne!(batch[0][0], batch[2][0]);
    assert!(batch[3].iter().all(Option::is_none));
    assert_eq!(
        batch[4][0],
        Some(SumV2::partial_from_sum(Scalar::from(8_i64), false)?)
    );
    assert_eq!(batch[0][1], Some(Scalar::from(17_i64).into_nullable()));
    assert_eq!(
        batch[4][1],
        Some(SumV2::partial_from_sum(Scalar::from(18_i64), false)?)
    );
    for (req, result) in requests.iter().zip(batch) {
        let dense = window.aggregate(req, &ZoneSelection::all(ZONES));
        assert_eq!(dense.len(), ZONES);
        assert_eq!(result, [dense[2].clone(), dense[ZONES - 1].clone()]);
    }
    assert!(window.projected.read().is_empty());
    Ok(())
}
