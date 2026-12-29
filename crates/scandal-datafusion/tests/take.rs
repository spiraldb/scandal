#![cfg(test)]

use std::fs::File;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_array::{Int64Array, RecordBatch};
use datafusion::common::{Result, exec_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, execution_plan::SchedulingType};
use parquet::arrow::ArrowWriter;
use scandal::plan::Directory;
use scandal_datafusion::{ScandalTable, Take, TakeBatch};

async fn announced(take: &mut Take) -> Result<TakeBatch> {
    take.next_batch()
        .await?
        .ok_or_else(|| exec_datafusion_err!("missing announced batch"))
}

#[tokio::test]
async fn independent_epochs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let paths = [0, 1].map(|i| dir.path().join(format!("{i}.parquet")));
    for (i, path) in paths.iter().enumerate() {
        let values =
            Int64Array::from_iter((0..100).map(|x| (x != 4).then_some(i as i64 * 100 + x)));
        let rows = RecordBatch::try_from_iter([("x", Arc::new(values) as arrow_array::ArrayRef)])?;
        let mut writer = ArrowWriter::try_new(File::create(path)?, rows.schema(), None)?;
        writer.write(&rows)?;
        writer.close()?;
    }
    let table = ScandalTable::open(paths, scandal_formats::defaults()).await?;
    let task = TaskContext::default();
    let (table, task) = (&table, &task);
    let epoch = |i: u64| async move {
        let mut take = table.take(vec![0], task).await?;
        take.announce(1, Arc::from([i, i]))?;
        take.announce(
            2,
            Arc::from([
                Directory::STRIDE + 7,
                u64::MAX,
                i,
                Directory::STRIDE + 100,
                i,
            ]),
        )?;
        take.cancel(1);
        take.announce(7, Arc::from([2]))?;
        let TakeBatch {
            id,
            batch: rows,
            missing,
        } = announced(&mut take).await?;
        assert_eq!(id, 2);
        assert_eq!(missing, [1, 3]);
        assert_eq!(
            rows.column(0).as_ref(),
            &Int64Array::from(vec![
                Some(107),
                (i != 4).then_some(i as i64),
                (i != 4).then_some(i as i64)
            ])
        );
        take.cancel(7);
        take.announce(3, Arc::from([4, 4]))?;
        take.end();
        if i != 0 {
            let TakeBatch {
                id,
                batch: nulls,
                missing,
            } = announced(&mut take).await?;
            assert_eq!(id, 3);
            assert!(missing.is_empty());
            assert_eq!(
                nulls.column(0).as_ref(),
                &Int64Array::from(vec![None, None])
            );
            assert!(take.next_batch().await?.is_none());
        }
        Ok::<_, datafusion::common::DataFusionError>(())
    };
    futures::try_join!(epoch(0), epoch(4))?;

    // Stop after one poll, even when the warmed table delivers immediately.
    let task = TaskContext::default().with_runtime(
        datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_limit(1, 1.0)
            .build_arc()?,
    );
    let mut paused = table.take(vec![0], &task).await?;
    paused.announce(0, Arc::from([7; 64]))?;
    let first = futures::poll!(std::pin::pin!(paused.next_batch()));
    let mut next = table.take(vec![0], &task).await?;
    next.announce(0, Arc::from([8; 64]))?;
    let out = tokio::time::timeout(std::time::Duration::from_secs(5), next.next_batch())
        .await
        .map_err(|_| exec_datafusion_err!("second take stalled"))??
        .ok_or_else(|| exec_datafusion_err!("missing announced batch"))?;
    assert_eq!(out.batch.num_rows(), 64);
    drop(out);
    let first = match first {
        std::task::Poll::Ready(batch) => batch?,
        std::task::Poll::Pending => paused.next_batch().await?,
    };
    let first = first.ok_or_else(|| exec_datafusion_err!("missing first batch"))?;
    assert_eq!(first.batch.num_rows(), 64);
    let limit = paused.max_batch_rows();
    paused.announce(1, vec![7; limit].into())?;
    assert_eq!(announced(&mut paused).await?.batch.num_rows(), limit);
    assert!(paused.announce(2, vec![7; limit + 1].into()).is_err());
    assert!(paused.next_batch().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn sql_positions() -> Result<()> {
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionContext;
    use scandal_datafusion::register_rules;
    let ctx = SessionContext::new_with_state(
        register_rules(SessionStateBuilder::new().with_default_features()).build(),
    );
    let dir = tempfile::tempdir()?;
    let paths = [0, 1].map(|i| dir.path().join(format!("{i}.parquet")));
    for (i, p) in paths.iter().enumerate() {
        let x = Int64Array::from_iter_values((0..4).map(|v| v + i as i64 * 4));
        let b = RecordBatch::try_from_iter([("x", Arc::new(x) as arrow_array::ArrayRef)])?;
        let mut w = ArrowWriter::try_new(File::create(p)?, b.schema(), None)?;
        w.write(&b)?;
        w.close()?;
    }
    let table = ScandalTable::open(paths.clone(), scandal_formats::defaults())
        .await?
        .with_position("p")
        .await?;
    let mut client = table.take(vec![1, 0], &ctx.task_ctx()).await?;
    client.announce(0, Arc::from([1, 99, 1]))?;
    let TakeBatch { batch, missing, .. } = announced(&mut client).await?;
    assert_eq!(missing, [1]);
    assert_eq!(
        batch.column(0).as_ref(),
        &arrow_array::UInt64Array::from(vec![1, 1])
    );
    client.announce(1, Arc::from([1]))?;
    ctx.register_table("t", Arc::new(table))?;
    let high = Directory::STRIDE + 2;
    let positions = arrow_array::UInt64Array::from(vec![
        Some(high),
        Some(1),
        Some(high),
        None,
        Some(4),
        Some(u64::MAX),
    ]);
    ctx.register_batch(
        "scores",
        RecordBatch::try_from_iter([
            ("addr", Arc::new(positions) as arrow_array::ArrayRef),
            (
                "score",
                Arc::new(Int64Array::from_iter_values(0..6)) as arrow_array::ArrayRef,
            ),
        ])?,
    )?;
    for (sql, expected) in [
        (
            format!("select x from t where p in (1,1,99,{high}) order by x"),
            vec![1, 6],
        ),
        (
            "select cast(p as bigint) from t where x=6".into(),
            vec![high as i64],
        ),
        ("select x from t where p=2".into(), vec![2]),
        ("select count(*) from t where p in (2,3,4)".into(), vec![2]),
        ("select x from t order by p desc limit 1".into(), vec![7]),
        (
            "select x*10+score from scores join t on p=addr order by score".into(),
            vec![60, 11, 62],
        ),
        (
            "select score from t join scores on p=addr order by score".into(),
            vec![0, 1, 2],
        ),
        (
            "select score from scores left join t on p=addr order by score".into(),
            vec![0, 1, 2, 3, 4, 5],
        ),
    ] {
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let display = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        assert_eq!(
            display.contains("PositionGather"),
            sql.contains(" join ") && !sql.contains("left"),
            "{sql}"
        );
        fn gather(plan: &Arc<dyn ExecutionPlan>) -> Option<&dyn ExecutionPlan> {
            if plan.name() == "PositionGather" {
                return Some(plan.as_ref());
            }
            plan.children().into_iter().find_map(gather)
        }
        let out = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        if let Some(node) = gather(&plan) {
            assert_eq!(
                (
                    node.maintains_input_order(),
                    node.properties().scheduling_type,
                    node.metrics().and_then(|m| m.output_rows())
                ),
                (
                    vec![true],
                    SchedulingType::Cooperative,
                    Some(expected.len())
                ),
                "{display}"
            );
        }
        let got: Vec<_> = out
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(got, expected, "{sql}");
    }
    let replacement = paths[1].with_extension("new");
    std::fs::write(&replacement, b"replaced")?;
    std::fs::rename(replacement, &paths[1])?;
    client.end();
    assert!(client.next_batch().await?.is_some());
    assert!(client.next_batch().await.is_err());
    assert!(client.next_batch().await?.is_none());
    assert!(
        ctx.sql("select * from t where p=1")
            .await?
            .collect()
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn iceberg_keeps_physical_lanes() -> Result<()> {
    let ctx = datafusion::prelude::SessionContext::new();
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../scandal-iceberg/tests/data/address"
    );
    let table = ScandalTable::open_table(
        &ctx.state(),
        root,
        "iceberg",
        &Default::default(),
        scandal_formats::defaults(),
    )
    .await?
    .with_position("pos")
    .await?;
    ctx.register_table("snap", Arc::new(table.clone()))?;
    let out = ctx
        .sql("select pos from snap where x=14")
        .await?
        .collect()
        .await?;
    let positions: Vec<u64> = out
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<UInt64Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(positions.len(), 1);
    let live = positions[0];
    let mut take = table.take(vec![0], &ctx.task_ctx()).await?;
    take.announce(1, Arc::from([live, live - 1, live, u64::MAX]))?;
    take.end();
    let TakeBatch { batch, missing, .. } = announced(&mut take).await?;
    assert_eq!(missing, [1, 3]);
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![14, 14]));
    Ok(())
}

#[tokio::test]
async fn saved_revision_includes_file_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let files = [0, 1].map(|i| dir.path().join(format!("{i}.parquet")));
    for path in &files {
        let b = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
        )])?;
        let mut w = ArrowWriter::try_new(File::create(path)?, b.schema(), None)?;
        w.write(&b)?;
        w.close()?;
    }
    // The local validator refuses identities within the filesystem clock tick.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let token = ScandalTable::open(files.clone(), scandal_formats::defaults())
        .await?
        .position_revision()
        .await?;
    ScandalTable::open(files.clone(), scandal_formats::defaults())
        .await?
        .at_revision(&token)
        .await?;
    assert!(
        ScandalTable::open(files.into_iter().rev(), scandal_formats::defaults())
            .await?
            .at_revision(&token)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn remote_revision_checks_already_pinned_files() -> Result<()> {
    use datafusion::datasource::listing::ListingTableUrl;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    let ctx = datafusion::prelude::SessionContext::new();
    let store = Arc::new(InMemory::new());
    ctx.register_object_store(
        ListingTableUrl::parse("test://tables/")?.get_url(),
        Arc::<InMemory>::clone(&store),
    );
    let batch = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
    )])?;
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    writer.write(&batch)?;
    let path = Path::from("f.parquet");
    store.put(&path, writer.into_inner()?.into()).await?;
    let table = ScandalTable::open_in(
        &ctx.state(),
        ["test://tables/f.parquet"],
        scandal_formats::defaults(),
    )
    .await?;
    let token = table.position_revision().await?;
    store.put(&path, vec![1].into()).await?;
    assert!(table.at_revision(&token).await.is_err());
    assert!(table.take(vec![], &ctx.task_ctx()).await.is_err());
    Ok(())
}
