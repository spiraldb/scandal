use std::error::Error;
use std::sync::Arc;

use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int64Type;
use datafusion::catalog::TableProvider;
use datafusion::common::stats::Precision;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use scandal::RowDomain;
use scandal::plan::Plan;
use scandal_datafusion_adapter::{
    ScandalExec, ScandalStorage, ScandalTable, ScandalTableConfig, ScandalTableFunction,
    ScandalTableProvider,
};
use scandal_tokio::ScanRuntimeBuilder;

use super::{OneSample, Sample, SampleReader, function, schema};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

async fn value(ctx: &SessionContext, query: &str) -> TestResult<i64> {
    let df = ctx.sql(query).await?;
    let batches = df.collect().await?;
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    let [value] = values.as_slice() else {
        return Err(format!("expected one value for {query}, got {values:?}").into());
    };
    Ok(*value)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_arguments_isolate_metadata_for_the_same_objects() -> TestResult {
    let ctx = SessionContext::new();
    let store = Arc::new(InMemory::new());
    for (path, id) in [("s/a.sample", 1), ("s/b.dat", 2), ("s/skip.txt", 3)] {
        store.put(&path.into(), vec![id].into()).await?;
    }
    ctx.register_object_store(ObjectStoreUrl::parse("memory://app")?.as_ref(), store);
    let config = ScandalTableConfig::new().with_runtime(
        ScanRuntimeBuilder::new()
            .with_block_cache(1 << 20, 4096)
            .build(),
    );
    function(config.clone()).register(&ctx);
    ScandalTableFunction::new("alias", Arc::new(SampleReader(70)))
        .with_config(config)
        .with_extensions(["sample"])
        .register(&ctx);

    for offset in [10, 20, 10] {
        let sql = format!("SELECT val FROM samples('memory://app/s/', {offset}) WHERE id > 1");
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let mut node = &plan;
        while node.children().len() == 1 {
            node = node.children()[0];
        }
        let scan = node
            .downcast_ref::<ScandalExec>()
            .ok_or("expected ScandalExec")?;
        assert_eq!(scan.storage().num_files(), 2);
        assert_eq!(scan.pushed_predicates().len(), 1);
        // The physical scan may retain the filter input alongside the result.
        assert!(scan.projection().contains(&1));
        assert!(!scan.projection().contains(&2));
        assert_eq!(value(&ctx, &sql).await?, offset + 2);
    }
    assert_eq!(
        value(&ctx, "SELECT val FROM alias('memory://app/s/skip.txt')").await?,
        73
    );
    assert!(
        ctx.sql("SELECT val FROM samples('memory://app/s/', 'bad')")
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn direct_and_restartable_roots_do_not_invent_rows_or_files() -> TestResult {
    let ctx = SessionContext::new();
    ctx.register_udtf("one_sample", Arc::new(OneSample));
    assert_eq!(
        value(&ctx, "SELECT val FROM one_sample(9) WHERE id = 9").await?,
        42
    );
    let sample = Sample::new(7, 8, RowDomain::Estimated(0))?;
    let root = Arc::new(Plan::Lazy(Arc::new(sample.clone())));
    let config = ScandalTableConfig::default();
    let direct = ScandalTableProvider::try_from_plan(Arc::clone(&root), schema(), config.clone())?;
    assert_eq!(direct.storage().num_files(), 0);
    assert_eq!(
        direct.statistics().ok_or("unknown statistics")?.num_rows,
        Precision::Absent
    );
    ctx.register_table("direct", Arc::new(direct))?;
    assert_eq!(value(&ctx, "SELECT count(*) FROM direct").await?, 1);
    let reusable = ScandalTableProvider::try_from_reusable_plan(
        root,
        ScandalStorage::empty(),
        schema(),
        config.clone(),
    )?;
    ctx.register_table("reusable", Arc::new(reusable))?;
    assert_eq!(
        value(&ctx, "SELECT val FROM reusable WHERE id = 7").await?,
        8
    );
    assert_eq!(value(&ctx, "SELECT count(*) FROM reusable").await?, 1);

    let physical = sample.plan();
    assert!(
        ScandalTableProvider::try_from_reusable_plan(
            Arc::clone(&physical),
            ScandalStorage::empty(),
            schema(),
            config.clone()
        )
        .is_err()
    );
    assert!(
        ScandalTableProvider::try_from_plan(
            Arc::clone(&physical),
            Arc::new(schema().project(&[1, 0, 2])?),
            config.clone()
        )
        .is_err()
    );
    let direct = ScandalTableProvider::try_from_plan(physical, schema(), config)?;
    ctx.register_table("same_plan", Arc::new(direct.clone()))?;
    ctx.register_table("physical", Arc::new(direct))?;
    assert_eq!(value(&ctx, "SELECT id FROM physical").await?, 7);
    assert!(
        value(&ctx, "SELECT id FROM same_plan")
            .await
            .is_err_and(|e| e.to_string().contains("direct plan already started"))
    );
    Ok(())
}

#[tokio::test]
async fn direct_claim_survives_provider_reconstruction_and_optimizer_clones() -> TestResult {
    let ctx = SessionContext::new();
    let bound = Sample::new(42, 7, RowDomain::Exact(1))?.plan();
    assert!(ScandalTable::from_metadata(Arc::clone(&bound)).is_err());
    let table = ScandalTable::new(bound);
    let config = ScandalTableConfig::default();

    let root = ScandalTableProvider::try_from_root(
        table.clone(),
        ScandalStorage::empty(),
        schema(),
        config.clone(),
    )?;
    let legacy = ScandalTableProvider::try_from_table(
        table.clone(),
        ScandalStorage::empty(),
        schema(),
        1,
        0,
        config.clone(),
    )?;
    let exec = Arc::new(ScandalExec::try_new(
        table,
        ScandalStorage::empty(),
        schema(),
        vec![0],
        vec![],
        None,
        2,
        1,
        0,
        config.clone(),
        config.session(),
    )?);
    // Neither constructing several physical alternatives nor resetting
    // before the first start should claim the input.
    let rewritten = Arc::new(exec.clone_clean_for_probe());
    let plan = rewritten.reset_state()?;
    let rows = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

    for retry in [
        exec as Arc<dyn ExecutionPlan>,
        root.scan(&ctx.state(), Some(&[0]), &[], None).await?,
        legacy.scan(&ctx.state(), Some(&[1]), &[], None).await?,
    ] {
        let result = collect(retry, ctx.task_ctx()).await;
        assert!(result.is_err_and(|err| err.to_string().contains("direct plan already started")));
    }
    Ok(())
}
