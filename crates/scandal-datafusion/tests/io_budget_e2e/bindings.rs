//! A small read budget alone cannot detect eager registration of every file.

use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Int64Array;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
#[cfg(feature = "iceberg")]
use scandal_datafusion::{IcebergDataFormat, IcebergPartitionEntry};
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
};
use scandal_tokio::ScanRuntimeBuilder;
use tokio::time::timeout;

use super::{CountingObjectStore, Io, batch, make_scandal_ctx, write_parquet_bytes};

type TestResult = Result<(), Box<dyn Error>>;

enum Source {
    Lazy,
    #[cfg(feature = "iceberg")]
    Iceberg,
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_limit_reuses_demand_bound_routes() -> TestResult {
    check_routes(Source::Lazy).await
}

#[cfg(feature = "iceberg")]
#[tokio::test(flavor = "multi_thread")]
async fn iceberg_limit_reuses_demand_bound_routes() -> TestResult {
    check_routes(Source::Iceberg).await
}

async fn check_routes(source: Source) -> TestResult {
    let runtime = ScanRuntimeBuilder::new().build();
    let store = Arc::new(CountingObjectStore::new());
    let input = batch()?;
    let data = input.slice(0, 128);
    let hit = write_parquet_bytes(&data, data.num_rows())?;
    let miss = write_parquet_bytes(&input.slice(128, 128), data.num_rows())?;
    let mut files = Vec::new();
    for i in 0..256 {
        let path = Path::from(format!("{i:04}.parquet"));
        let bytes = if i == 0 { &hit } else { &miss };
        store.put(&path, bytes.clone().into()).await?;
        files.push(
            ScandalObjectEntry::with_size(path, bytes.len() as u64).with_immutable_token("fixed"),
        );
    }
    let config = ScandalTableConfig::new()
        .with_runtime(Arc::clone(&runtime))
        .with_lazy_footer_concurrency(1);
    let objects: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let provider = match source {
        Source::Lazy => ScandalTableProvider::try_from_lazy_files(
            ScandalFormat::Parquet,
            data.schema(),
            objects,
            files,
            config,
        )?,
        #[cfg(feature = "iceberg")]
        Source::Iceberg => {
            let partitions = files.into_iter().map(|file| {
                IcebergPartitionEntry::new(IcebergDataFormat::Parquet, file, data.num_rows() as u64)
            });
            ScandalTableProvider::try_from_iceberg_partitions(
                objects,
                partitions,
                config.with_arrow_schema(data.schema()),
            )
            .await?
        }
    };
    let first = provider
        .storage()
        .object_specs()
        .next()
        .ok_or("missing first file")?;
    let ctx = make_scandal_ctx(1);
    ctx.register_table("events", Arc::new(provider))?;
    assert_eq!(runtime.io_router().registered_count(), 0);
    assert_eq!(store.snapshot(), Io::default());

    // Drop each stream at the first match without polling it to completion.
    // Allow some lookahead even with a single footer slot.
    let mut first_route = None;
    for key in [42, 73] {
        let sql = format!("SELECT a FROM events WHERE k = {key} LIMIT 1");
        let mut stream = ctx.sql(&sql).await?.execute_stream().await?;
        let row = timeout(Duration::from_secs(10), stream.try_next())
            .await??
            .ok_or("missing LIMIT result")?;
        assert_eq!(row.num_rows(), 1);
        let values = row
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64")?;
        assert_eq!(values.iter().next(), Some(Some(3 * key + 7)));
        drop(stream);

        let live = runtime.io_router().registered_count();
        assert!((1..=8).contains(&live), "{live} live routes");
        // Registration deduplicates live identities. Check the route still
        // exists before looking up its ID so the test cannot reinstall it.
        assert!(
            runtime
                .scheduler()
                .latency_profile_by_identity(&first.identity)
                .is_some()
        );
        let route = runtime.scheduler().register(first.clone());
        assert_eq!(*first_route.get_or_insert(route), route);
    }

    drop(ctx);
    timeout(Duration::from_secs(10), async {
        while runtime.io_router().registered_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}
