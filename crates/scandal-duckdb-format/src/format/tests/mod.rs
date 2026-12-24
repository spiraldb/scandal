//! [`DuckDbFormat`] against DuckDB-written files: plans match the bridge path row for row,
//! pruning drops `RowGroup`s, and statistics answers match brute force over the scanned rows.

use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, FieldPath,
    MetadataRequest, NumericalAggregateOpts, Plan, ValueBound, bound,
};
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::DuckDbSession;

mod demand;
mod discovery;
mod fixture;
mod latency;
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
            agg(dtype, column, NanCount.bind(AggregateEmptyOptions))?,
            Stat::NanCount,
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
    NanCount,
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
                Self::NanCount | Self::Lower | Self::Upper => true,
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
            Self::NanCount => {
                assert_eq!(answer.as_primitive().as_::<u64>(), Some(0), "{what}: nan");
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
fn summarize_matches_brute_force() -> VortexResult<()> {
    let fixture = Fixture::new()?;
    let dt = fixture.open("plain")?.dtype().clone();
    let session = DuckDbSession::new();
    let _ctx = session.create_execution_ctx();
    for table in ["plain", "deleted"] {
        let metadata = fixture.open(table)?;
        // Only demanded scans can populate the exact segment summaries.
        let rows = fixture.scan(
            Arc::new(Plan::Lazy(Arc::clone(&metadata))),
            build_request(&dt, None)?,
        )?;
        let exact = table == "plain";
        assert_eq!(metadata.proves_all_rows_visible(), exact);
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
                    metadata.metadata_query(request, None).as_ref(),
                    &values,
                    exact,
                    &what,
                );
            }
        }
    }
    Ok(())
}

#[test]
fn duckdb_file_cache_identity_and_corrupt_leaf_reads_error() -> VortexResult<()> {
    use scandal::format::FileFormat as _;
    use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
    use scandal::plan::{IoContext, LeafNode, ReadBuffers, RowSet};

    // 1. DuckDbFile::cache_identity() is None when unpinned and distinct across tables and revisions.
    let dir = tempfile::tempdir().map_err(|e| vortex_error::vortex_err!("tempdir: {e}"))?;
    let path = dir.path().join("cache_id.duckdb");
    fixture::run_duckdb(
        &path,
        "SET threads TO 1; CREATE TABLE t1 AS SELECT i FROM range(64) t(i); \
         CREATE TABLE t2 AS SELECT i FROM range(64) t(i); CHECKPOINT;",
    )?;
    let bytes = bytes::Bytes::from(
        std::fs::read(&path).map_err(|e| vortex_error::vortex_err!("read: {e}"))?,
    );
    let len = Some(bytes.len() as u64);

    let open_with =
        |identity: ObjectIdentity, table: &str| -> VortexResult<Arc<dyn scandal::plan::LazyNode>> {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
            let spec = ObjectSpec::new(identity, 16, None, len);
            let obj = scheduler.register(spec.clone());
            let driver = scandal::host::MemoryObjectDriver::new();
            driver.insert(obj, bytes.clone());
            let f = fixture::Fixture {
                scheduler,
                driver,
                object: obj,
                delay: Default::default(),
                waves: Default::default(),
            };
            let fmt = crate::DuckDbFormat::table(table);
            let scope = f.scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            Ok(f.block_on(fmt.open(&spec, &mut io))?.into_node())
        };

    let unpinned = open_with(ObjectIdentity::named("cache_id.duckdb"), "t1")?;
    assert!(unpinned.cache_identity().is_none());

    let t1_v1 = open_with(ObjectIdentity::immutable("cache_id.duckdb", "v1"), "t1")?;
    let t2_v1 = open_with(ObjectIdentity::immutable("cache_id.duckdb", "v1"), "t2")?;
    let t1_v2 = open_with(ObjectIdentity::immutable("cache_id.duckdb", "v2"), "t1")?;
    let fp_t1_v1 = t1_v1
        .cache_identity()
        .ok_or_else(|| vortex_error::vortex_err!("missing t1_v1 cache_identity"))?
        .fingerprint_bytes();
    let fp_t2_v1 = t2_v1
        .cache_identity()
        .ok_or_else(|| vortex_error::vortex_err!("missing t2_v1 cache_identity"))?
        .fingerprint_bytes();
    let fp_t1_v2 = t1_v2
        .cache_identity()
        .ok_or_else(|| vortex_error::vortex_err!("missing t1_v2 cache_identity"))?
        .fingerprint_bytes();
    assert_ne!(
        fp_t1_v1, fp_t2_v1,
        "distinct tables in the same .duckdb file must have distinct cache identities"
    );
    assert_ne!(
        fp_t1_v1, fp_t1_v2,
        "distinct file revisions must have distinct cache identities"
    );

    // 2. DuckDbColumnLeaf::reads propagates block-offset overflow errors instead of swallowing them.
    let db = crate::DuckDbDatabase::from_bytes(scandal::io::ObjectId(0), &bytes)?;
    let table = db
        .catalog()
        .table("t1")
        .ok_or_else(|| vortex_error::vortex_err!("missing t1"))?;
    let mut segs = (*table
        .load_column_segments(db.metadata_store(), 0, 0)
        .map_err(|e| vortex_error::vortex_err!("{e:?}"))?)
    .clone();
    segs.data[0].block.block_id = i64::MAX;
    let leaf = crate::DuckDbColumnLeaf::new(
        scandal::io::ObjectId(0),
        db.catalog().header.clone(),
        table.columns[0].clone(),
        table.row_groups[0].tuple_count,
        Arc::new(segs),
    );
    let mut out = Vec::new();
    let Err(err) = leaf.reads(&RowSet::from_range(0..4), &ReadBuffers::empty(), &mut out) else {
        vortex_error::vortex_bail!("overflowing DuckDB block_id must return Err from reads()");
    };
    assert!(err.to_string().contains("overflow"));
    assert!(out.is_empty());
    Ok(())
}
