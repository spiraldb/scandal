//! [`DuckDbFormat`] against DuckDB-written files: plans match the bridge path row for row,
//! pruning drops `RowGroup`s, and statistics answers match brute force over the scanned rows.

use scandal::format::{ScanRequirements, ZoneGrain};
use scandal::plan::{
    self, AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, CompareOperator,
    FieldPath, MetadataRequest, NumericalAggregateOpts, ValueBound, bound,
};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use crate::DuckDbSession;

mod discovery;
mod fixture;
mod offload;

use fixture::{COLUMNS, Fixture, ROWS, build_request, col};
/// Which ids a filter keeps.
type KeepId = fn(i64) -> bool;

/// Ids a table holds after its deletes.
fn live(table: &str, id: i64) -> bool {
    table == "plain" || !(id % 7 == 0 || (130_000..131_000).contains(&id))
}

#[test]
fn plans_return_the_bridge_rows_filtered_and_unfiltered() -> VortexResult<()> {
    let fixture = Fixture::new()?;
    let dt = fixture.open("plain")?.dtype().clone();
    let filters: [(Option<BoundExpression>, KeepId); 3] = [
        (None, |_| true),
        (
            Some(bound::gt_eq(col(&dt, "id"), bound::lit(250_000_i64))),
            |id| id >= 250_000,
        ),
        (
            Some(bound::lt(col(&dt, "v"), bound::lit(390_000_i64))),
            |id| id % 5 != 0 && id * 3 < 390_000,
        ),
    ];
    for table in ["plain", "deleted"] {
        for (filter, keep) in &filters {
            let host_request = build_request(&dt, filter.clone())?;
            let (plan, _) = fixture.plan(
                table,
                &host_request.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
            )?;
            let got = fixture.scan(plan, host_request.clone())?;
            let bridge = fixture.scan(fixture.bridge_plan(table)?, host_request)?;
            assert_eq!(got, bridge, "{table} with {filter:?}");
            // Both plans share the decoder. Check payloads and validity against the writer SQL.
            let mut rows = got.into_iter();
            for id in (0..ROWS).filter(|&id| live(table, id) && keep(id)) {
                let expected = [
                    Some(id),
                    (id % 5 != 0).then_some(id * 3),
                    (id < 245_760).then_some(id),
                ];
                assert_eq!(rows.next(), Some(expected), "{table} with {filter:?}");
            }
            assert_eq!(rows.next(), None, "{table} with {filter:?}");
        }
    }
    Ok(())
}

#[test]
fn open_time_pruning_skips_row_groups() -> VortexResult<()> {
    let fixture = Fixture::new()?;
    let metadata = fixture.open("deleted")?;
    let dt = metadata.dtype().clone();
    let zones = metadata
        .zone_aggregates(
            &[agg(&dt, "id", Min.bind(NumericalAggregateOpts::default()))?],
            ZoneGrain::Finest,
        )
        .ok_or_else(|| vortex_err!("no zones"))?;
    assert!(zones.zone_count() >= 3, "fixture needs several row groups");
    let last_zone_rows = *zones
        .zone_row_counts
        .last()
        .ok_or_else(|| vortex_err!("no zones"))?;

    let base_request = build_request(
        &dt,
        Some(bound::gt_eq(col(&dt, "id"), bound::lit(250_000_i64))),
    )?;
    let request =
        base_request.for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let (plan, dynamic) = fixture.plan("deleted", &request)?;
    assert_eq!(
        plan.row_domain().estimated_rows(),
        last_zone_rows,
        "only the last row group survives"
    );
    assert_eq!(dynamic, 0, "static conjuncts prune statically");

    // The same conjunct arriving as a dynamic filter counts every zone it prunes.
    let filter = plan::dynamic(
        CompareOperator::Gte,
        || Scalar::from(250_000_i64).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        plan::col("id"),
    )
    .bind(&dt)?;
    let dynamic_request = build_request(&dt, Some(filter))?
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let (plan, dynamic) = fixture.plan("deleted", &dynamic_request)?;
    assert_eq!(plan.row_domain().estimated_rows(), last_zone_rows);
    assert_eq!(dynamic, u64::try_from(zones.zone_count() - 1).unwrap_or(0));

    // Row addresses cover the whole table, so nothing is pruned.
    let addressed = base_request.with_requirements(ScanRequirements {
        row_address: true,
        ..ScanRequirements::default()
    });
    let addressed = addressed.for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let (plan, _) = fixture.plan("deleted", &addressed)?;
    assert_eq!(
        plan.row_domain().estimated_rows(),
        zones.zone_row_counts.iter().sum::<u64>()
    );
    Ok(())
}

fn agg(dtype: &DType, column: &str, func: AggregateFnRef) -> VortexResult<MetadataRequest> {
    AggRequest::column(dtype, &FieldPath::from_name(column), func).map(MetadataRequest::Exact)
}

/// The statistics requests checked against brute force, with how each folds a zone's values.
fn stat_requests(dtype: &DType, column: &str) -> VortexResult<Vec<(MetadataRequest, Stat)>> {
    Ok(vec![
        (
            agg(dtype, column, Min.bind(NumericalAggregateOpts::default()))?,
            Stat::Min,
        ),
        (
            agg(dtype, column, Max.bind(NumericalAggregateOpts::default()))?,
            Stat::Max,
        ),
        (
            agg(dtype, column, NullCount.bind(AggregateEmptyOptions))?,
            Stat::NullCount,
        ),
        (
            agg(dtype, column, Count.bind(NumericalAggregateOpts::default()))?,
            Stat::Count,
        ),
        (
            MetadataRequest::Bound(ValueBound {
                input: col(dtype, column),
                upper: false,
            }),
            Stat::Lower,
        ),
        (
            MetadataRequest::Bound(ValueBound {
                input: col(dtype, column),
                upper: true,
            }),
            Stat::Upper,
        ),
    ])
}

#[derive(Clone, Copy, Debug)]
enum Stat {
    Min,
    Max,
    NullCount,
    Count,
    Lower,
    Upper,
}

impl Stat {
    /// Checks a metadata answer (`None`: unanswered) against the brute-force `values`: answers
    /// must equal brute force and bounds must hold. Bounds are always answered; without deletes
    /// the extrema are too, and so is the null count of a zone with no nulls or only nulls
    /// (`BaseStatistics` keep only whether a zone has nulls).
    fn check(self, answer: Option<&Scalar>, values: &[Option<i64>], exact: bool, what: &str) {
        let min = values.iter().flatten().min().copied();
        let max = values.iter().flatten().max().copied();
        let nulls = values.iter().filter(|v| v.is_none()).count();
        let as_i64 = |s: &Scalar| s.as_primitive().as_::<i64>();
        let Some(answer) = answer else {
            let required = match self {
                Self::Min | Self::Max => exact,
                Self::NullCount | Self::Count => exact && (nulls == 0 || nulls == values.len()),
                Self::Lower | Self::Upper => true,
            };
            assert!(!required, "{what}: {self:?} unanswered");
            return;
        };
        match self {
            Self::Min => assert_eq!(as_i64(answer), min, "{what}: min"),
            Self::Max => assert_eq!(as_i64(answer), max, "{what}: max"),
            Self::NullCount => {
                assert_eq!(
                    answer.as_primitive().as_::<u64>(),
                    u64::try_from(nulls).ok(),
                    "{what}"
                );
            }
            Self::Count => assert_eq!(
                answer.as_primitive().as_::<u64>(),
                u64::try_from(values.len() - nulls).ok(),
                "{what}: count"
            ),
            Self::Lower => {
                if let (Some(bound), Some(min)) = (as_i64(answer), min) {
                    assert!(bound <= min, "{what}: lower bound {bound} above {min}");
                }
            }
            Self::Upper => {
                if let (Some(bound), Some(max)) = (as_i64(answer), max) {
                    assert!(bound >= max, "{what}: upper bound {bound} below {max}");
                }
            }
        }
    }
}

#[test]
fn summarize_and_zone_aggregates_match_brute_force() -> VortexResult<()> {
    let fixture = Fixture::new()?;
    let dt = fixture.open("plain")?.dtype().clone();
    let session = DuckDbSession::new();
    let mut ctx = session.create_execution_ctx();
    for table in ["plain", "deleted"] {
        let metadata = fixture.open(table)?;
        let rows = fixture.scan(fixture.bridge_plan(table)?, build_request(&dt, None)?)?;
        let exact = table == "plain";
        assert_eq!(
            metadata
                .exact_summary(&AggRequest::row_count())
                .and_then(|s| s.as_primitive().as_::<u64>()),
            u64::try_from(rows.len()).ok()
        );
        // Plans address every physical row, so `row_domain()` includes deleted tuples too.
        assert_eq!(metadata.row_domain().estimated_rows(), ROWS.unsigned_abs());
        assert_eq!(
            exact,
            u64::try_from(rows.len()).ok() == Some(metadata.row_domain().estimated_rows())
        );
        for (c, column) in COLUMNS.iter().enumerate() {
            let values: Vec<Option<i64>> = rows.iter().map(|row| row[c]).collect();
            let requests = stat_requests(&dt, column)?;
            for (request, stat) in &requests {
                let what = format!("{table}.{column} summary");
                stat.check(
                    (match request {
                        MetadataRequest::Exact(req) => metadata.exact_summary(req),
                        MetadataRequest::Bound(req) => metadata.value_bound(req),
                    })
                    .as_ref(),
                    &values,
                    exact,
                    &what,
                );
            }
            let only: Vec<MetadataRequest> = requests.iter().map(|(r, _)| r.clone()).collect();
            let zones = metadata
                .zone_aggregates(&only, ZoneGrain::Finest)
                .ok_or_else(|| vortex_err!("{table}.{column}: no zone answers"))?;
            // Zones address physical rows, deleted ones included: a row's `id` is its position.
            assert_eq!(
                zones.zone_row_counts.iter().sum::<u64>(),
                ROWS.unsigned_abs()
            );
            for (zone, range) in zones.row_ranges().enumerate() {
                let zone_values: Vec<Option<i64>> = rows
                    .iter()
                    .filter(|row| row[0].is_some_and(|id| range.contains(&id.unsigned_abs())))
                    .map(|row| row[c])
                    .collect();
                let zone_values = zone_values.as_slice();
                for (i, (_, stat)) in requests.iter().enumerate() {
                    let answer = zones.column(i)?.execute_scalar(zone, &mut ctx)?;
                    // A null extremum or bound is a proven answer only over an all-null zone.
                    let all_null = zone_values.iter().all(Option::is_none);
                    let answer = (!answer.is_null()
                        || (all_null
                            && matches!(stat, Stat::Min | Stat::Max | Stat::Lower | Stat::Upper)))
                    .then_some(answer);
                    let what = format!("{table}.{column} zone {zone}");
                    stat.check(answer.as_ref(), zone_values, exact, &what);
                }
            }
        }
    }
    Ok(())
}
