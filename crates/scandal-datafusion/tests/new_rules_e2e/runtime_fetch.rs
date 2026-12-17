//! A join may reject the first probe row only after that row consumes its fetch slot.

use std::error::Error;
use std::fs;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::common::JoinType;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, col, lit};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    HashJoinExec, HashJoinExecBuilder, HashTableLookupExpr, PartitionMode,
};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionConfig;
use scandal_datafusion::{ScandalExec, ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use tempfile::TempDir;

use super::{collect_nodes_of_type, configured_ctx, format_batches_canonical, write_parquet_bytes};

#[tokio::test]
async fn runtime_bloom_respects_fused_probe_fetch() -> Result<(), Box<dyn Error>> {
    // One partition and one row group make the first probe key deterministic. Pushing
    // the build key through fetch would replace the nonmatch (1) with the match (2).
    run_case(150).await?;
    run_case(0).await
}

async fn run_case(distinct_keys: usize) -> Result<(), Box<dyn Error>> {
    let mut config = SessionConfig::new().with_target_partitions(1);
    config
        .options_mut()
        .optimizer
        .hash_join_inlist_pushdown_max_distinct_values = distinct_keys;
    let ctx = configured_ctx(config);
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let batch = RecordBatch::try_from_iter([("k", keys)])?;
    let dir = TempDir::new()?;
    let path = dir.path().join("probe.parquet");
    fs::write(&path, write_parquet_bytes(&batch, 2, &["k"])?)?;
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        &path,
        ScandalTableConfig::default(),
    )
    .await?;
    ctx.register_table("probe", Arc::new(provider))?;
    ctx.register_batch("reference_keys", batch)?;

    let query = ctx
        .sql("SELECT k FROM probe")
        .await?
        .create_physical_plan()
        .await?;
    let scans = collect_nodes_of_type::<ScandalExec>(&query);
    let [scan] = scans.as_slice() else {
        return Err("expected a single Scandal scan".into());
    };
    let scan = Arc::clone(scan) as Arc<dyn ExecutionPlan>;
    let filter = FilterExec::try_new(lit(true), Arc::clone(&scan))?;
    let coalesce = CoalescePartitionsExec::new(Arc::clone(&scan));
    let probes: [Arc<dyn ExecutionPlan>; 3] = [scan, Arc::new(filter), Arc::new(coalesce)];

    for fetch in [Some(1), None] {
        let limit = if fetch.is_some() { "LIMIT 1" } else { "" };
        let oracle = ctx
            .sql(&format!(
                "SELECT d.id, p.k FROM (SELECT 2 AS id) d
                 JOIN (SELECT k FROM reference_keys ORDER BY k {limit}) p ON d.id = p.k"
            ))
            .await?
            .collect()
            .await?;
        let expected = format_batches_canonical(&oracle)?;
        assert_eq!(expected.is_empty(), fetch.is_some());

        for probe in &probes {
            for pushdown in [false, true] {
                // Build a fresh join for each execution so no build state is shared.
                let build = ctx
                    .sql("SELECT 2 AS id")
                    .await?
                    .create_physical_plan()
                    .await?;
                let on = vec![(col("id", &build.schema())?, col("k", &probe.schema())?)];
                let right = probe.with_fetch(fetch).ok_or("cannot set probe fetch")?;
                assert_eq!(right.fetch(), fetch);
                let join = HashJoinExecBuilder::new(build, right, on, JoinType::Inner)
                    .with_partition_mode(PartitionMode::CollectLeft)
                    .build()?;
                let mut plan: Arc<dyn ExecutionPlan> = Arc::new(join);
                if pushdown {
                    // Preserve the hand-built shape while applying the registered
                    // fetch barriers and native dynamic filter pass in order.
                    let state = ctx.state();
                    for rule in state.physical_optimizers() {
                        if matches!(
                            rule.name(),
                            "scandal_restore_fetch"
                                | "FilterPushdown(Post)"
                                | "scandal_runtime_bloom_filter_pushdown"
                        ) {
                            plan = rule.optimize(plan, state.config_options())?;
                        }
                    }
                }
                let scans = collect_nodes_of_type::<ScandalExec>(&plan);
                let rows = collect(plan, ctx.task_ctx()).await?;
                let case = format!("{} fetch={fetch:?} pushdown={pushdown}", probe.name());
                assert_eq!(format_batches_canonical(&rows)?, expected, "{case}");
                assert_eq!(scans.len(), 1);
                assert_eq!(
                    scans[0].runtime_bloom().is_some(),
                    pushdown && fetch.is_none(),
                    "{case}"
                );
            }
        }
    }
    Ok(())
}

fn has_pruning_bitmap(expr: &dyn PhysicalExpr) -> bool {
    expr.downcast_ref::<HashTableLookupExpr>()
        .is_some_and(|lookup| lookup.pruning_bitmap().is_some())
        || expr
            .children()
            .into_iter()
            .any(|child| has_pruning_bitmap(child.as_ref()))
}

#[tokio::test]
async fn sparse_hash_lookup_prunes_interior_zones() -> Result<(), Box<dyn Error>> {
    const GROUP_ROWS: usize = 1024;
    const GROUPS: usize = 32;
    let mut config = SessionConfig::new().with_target_partitions(1);
    config
        .options_mut()
        .optimizer
        .hash_join_inlist_pushdown_max_distinct_values = 0;
    let ctx = configured_ctx(config);
    let dir = TempDir::new()?;
    let path = dir.path().join("sorted.parquet");
    let end = i64::try_from(GROUP_ROWS * GROUPS)? / 2;
    let batch = |keys: Int64Array| RecordBatch::try_from_iter([("k", Arc::new(keys) as ArrayRef)]);
    let probe = batch(Int64Array::from_iter_values(-end..end))?;
    // No Parquet Bloom filters. The build bounds span every probe row group.
    fs::write(&path, write_parquet_bytes(&probe, GROUP_ROWS, &[])?)?;
    let provider = ScandalTableProvider::try_from_local_path(
        ScandalFormat::Parquet,
        &path,
        ScandalTableConfig::new().with_target_morsel_rows(GROUP_ROWS as u64),
    )
    .await?;
    ctx.register_table("probe", Arc::new(provider))?;
    let keys = vec![-end, 1 - end, end - 2, end - 1];
    ctx.register_batch("needles", batch(Int64Array::from(keys.clone()))?)?;
    let plan = ctx
        .sql("SELECT p.k FROM needles n JOIN probe p ON n.k = p.k ORDER BY p.k")
        .await?
        .create_physical_plan()
        .await?;
    let joins = collect_nodes_of_type::<HashJoinExec>(&plan);
    let scans = collect_nodes_of_type::<ScandalExec>(&plan);
    assert_eq!(joins.len(), 1);
    assert_eq!(scans.len(), 1);
    assert!(!scans[0].dynamic_filters().is_empty());
    assert!(scans[0].runtime_bloom().is_none());

    let rows = collect(plan, ctx.task_ctx()).await?;
    let expected: Vec<_> = keys.iter().map(ToString::to_string).collect();
    assert_eq!(format_batches_canonical(&rows)?, expected);
    let filter = joins[0]
        .dynamic_expressions_produced()
        .pop()
        .ok_or("no join filter")?;
    let dynamic = filter
        .downcast_ref::<DynamicFilterPhysicalExpr>()
        .ok_or("expected dynamic filter")?;
    assert!(has_pruning_bitmap(dynamic.current()?.as_ref()));
    let pruned = scans[0].telemetry().scan.dynamic_zones_pruned;
    assert!(
        pruned >= (GROUPS - 2) as u64,
        "pruned only {pruned} interior zones"
    );
    Ok(())
}
