//! A small read budget alone cannot detect eager registration of every file.

use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Int64Array;
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal_datafusion::{
    DataFusionMemoryAccountant, ScandalFormat, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider,
};
#[cfg(feature = "iceberg")]
use scandal_datafusion::{IcebergDataFormat, IcebergPartitionEntry};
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eager_discovery_binds_the_delivered_revision_before_payload() -> TestResult {
    let input = batch()?;
    let bytes = write_parquet_bytes(&input, super::GROUP_ROWS)?;
    let store = Arc::new(CountingObjectStore::new());
    let path = Path::from("table.parquet");
    let original = store.put(&path, bytes.clone().into()).await?;
    let runtime = ScanRuntimeBuilder::new()
        .with_memory_budget_bytes(1 << 20)
        .with_block_cache(1 << 16, 4096)
        .build();
    let provider = ScandalTableProvider::try_from_object_store(
        ScandalFormat::Parquet,
        Arc::<CountingObjectStore>::clone(&store),
        [ScandalObjectEntry::new(path.clone())],
        ScandalTableConfig::new().with_runtime(Arc::clone(&runtime)),
    )
    .await?;
    let opened = store.snapshot();
    assert_eq!((opened.heads, opened.gets), (0, 1));
    assert_eq!(runtime.block_cache_resident_bytes(), 0);
    let spec = provider
        .storage()
        .object_specs()
        .next()
        .ok_or("missing object")?;
    assert_eq!(spec.object_len_bytes, Some(bytes.len() as u64));
    assert_eq!(
        spec.identity.revision.validators().and_then(|v| v.etag()),
        original.e_tag.as_deref()
    );
    assert_eq!(runtime.io_router().registered_count(), 1);

    // New ETag at the same length. The cached footer must not grant
    // permission to read payload bytes for this different revision.
    store.put(&path, bytes.into()).await?;
    let ctx = make_scandal_ctx(1);
    ctx.register_table("events", Arc::new(provider))?;
    let error = ctx
        .sql("SELECT a FROM events WHERE k = 42")
        .await?
        .collect()
        .await
        .err()
        .ok_or("replacement bytes reached the query")?;
    assert!(
        error.to_string().contains("precondition failure"),
        "{error}"
    );
    drop(ctx);
    assert_eq!(runtime.io_router().registered_count(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eager_aliases_share_final_routes_and_isolate_objects_without_validators() -> TestResult {
    let store = Arc::new(CountingObjectStore {
        omit_validators: true,
        ..CountingObjectStore::new()
    });
    let input = batch()?.slice(0, 64);
    let bytes = super::write_vortex_bytes(&super::make_vortex_writer_session(), &input, 64)?;
    let path = Path::from("short.vortex");
    store.put(&path, bytes.clone().into()).await?;
    let runtime = ScanRuntimeBuilder::new()
        .with_memory_budget_bytes(1 << 19)
        .build();
    let open = || {
        ScandalTableProvider::try_from_object_store(
            ScandalFormat::Vortex,
            Arc::<CountingObjectStore>::clone(&store),
            [
                ScandalObjectEntry::new(path.clone()),
                ScandalObjectEntry::with_size(path.clone(), bytes.len() as u64),
            ],
            ScandalTableConfig::new()
                .with_runtime(Arc::clone(&runtime))
                .with_lazy_footer_concurrency(1),
        )
    };
    let first = timeout(Duration::from_secs(5), open()).await??;
    let second = timeout(Duration::from_secs(5), open()).await??;
    let specs = first.storage().object_specs().collect::<Vec<_>>();
    assert_eq!(specs[0].identity, specs[1].identity);
    assert!(!specs[0].identity.revision.is_pinned());
    assert_ne!(
        specs[0].identity,
        second
            .storage()
            .object_specs()
            .next()
            .ok_or("missing object")?
            .identity
    );
    assert_eq!(runtime.io_router().registered_count(), 2);
    assert_eq!(store.snapshot(), super::io(0, 4, 4 * bytes.len() as u64));
    drop((first, second));
    assert_eq!(runtime.io_router().registered_count(), 0);
    assert_eq!(runtime.budget().total_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn short_footer_fits_an_exact_host_reservation() -> TestResult {
    let input = batch()?.slice(0, 8);
    let store = Arc::new(CountingObjectStore::new());
    let path = Path::from("tiny.parquet");
    let bytes = write_parquet_bytes(&input, 8)?;
    let size = bytes.len();
    store.put(&path, bytes.into()).await?;
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(size));
    let accountant = DataFusionMemoryAccountant::new(&pool, "footer");
    let runtime = ScanRuntimeBuilder::new()
        .with_accountant(Arc::<DataFusionMemoryAccountant>::clone(&accountant))
        .build();
    let provider = timeout(
        Duration::from_secs(5),
        ScandalTableProvider::try_from_object_store(
            ScandalFormat::Parquet,
            Arc::<CountingObjectStore>::clone(&store),
            [ScandalObjectEntry::with_size(path, size as u64)],
            ScandalTableConfig::new().with_runtime(Arc::clone(&runtime)),
        ),
    )
    .await??;
    assert_eq!(store.snapshot(), super::io(0, 1, size as u64));
    assert_eq!(accountant.peak_bytes(), size);
    drop(provider);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[cfg(feature = "iceberg")]
mod iceberg {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use object_store::{ObjectStoreExt, path::Path};

    use scandal::compile::ZoneStats;
    use scandal::plan::FieldOrdinal;
    use vortex_array::scalar::Scalar;

    use super::super::{make_vortex_writer_session, write_vortex_bytes};
    use super::{
        CountingObjectStore, IcebergDataFormat, IcebergPartitionEntry, Io, ScandalObjectEntry,
        ScandalTableConfig, ScandalTableProvider, TestResult, batch, make_scandal_ctx,
        write_parquet_bytes,
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn iceberg_pinned_lengths_follow_manifest_pruning() -> TestResult {
        let data = batch()?.slice(0, 128);
        for format in [IcebergDataFormat::Parquet, IcebergDataFormat::Vortex] {
            let store = Arc::new(CountingObjectStore::new());
            let bytes = match format {
                IcebergDataFormat::Parquet => write_parquet_bytes(&data, 128)?,
                IcebergDataFormat::Vortex => {
                    write_vortex_bytes(&make_vortex_writer_session(), &data, 128)?
                }
            };
            // Only the survivor exists. Its entire payload fits in the footer suffix.
            let len = bytes.len() as u64;
            store.put(&Path::from("kept"), bytes.into()).await?;
            let entry = |name: &str| {
                IcebergPartitionEntry::new(
                    format,
                    ScandalObjectEntry::new(name).with_immutable_token("fixed"),
                    128,
                )
            };
            let excluded = entry("missing").with_column_bounds(
                FieldOrdinal(0),
                ZoneStats {
                    min: Some(Scalar::from(128_i64)),
                    max: Some(Scalar::from(255_i64)),
                    is_exact: true,
                    null_count: Some(0),
                    nan_count: Some(0),
                },
            );
            let provider = ScandalTableProvider::try_from_iceberg_partitions(
                Arc::<CountingObjectStore>::clone(&store),
                [excluded, entry("kept")],
                ScandalTableConfig::new().with_arrow_schema(data.schema()),
            )
            .await?;
            assert_eq!(store.snapshot(), Io::default());
            let ctx = make_scandal_ctx(1);
            ctx.register_table("events", Arc::new(provider))?;
            let rows = ctx
                .sql("SELECT a FROM events WHERE k = 42")
                .await?
                .collect()
                .await?;
            assert_eq!(rows, [data.slice(42, 1).project(&[1])?]);
            assert_eq!(store.snapshot(), super::super::io(0, 1, len), "{format:?}");
            assert_eq!(store.suffixes.load(Ordering::Acquire), 1, "{format:?}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn iceberg_unpinned_revision_is_captured_before_discovery() -> TestResult {
        let store = Arc::new(CountingObjectStore::new());
        let data = batch()?.slice(0, 128);
        let path = Path::from("unpinned");
        let bytes = write_parquet_bytes(&data, 128)?;
        store.put(&path, bytes.clone().into()).await?;
        let entry = IcebergPartitionEntry::new(
            IcebergDataFormat::Parquet,
            ScandalObjectEntry::new(path.clone()),
            128,
        );
        let provider = ScandalTableProvider::try_from_iceberg_partitions(
            Arc::<CountingObjectStore>::clone(&store),
            [entry],
            ScandalTableConfig::new().with_arrow_schema(data.schema()),
        )
        .await?;
        assert_eq!(store.snapshot(), super::super::io(1, 0, 0));

        // Only the ETag changes. Even the first footer read must reject the replacement.
        store.put(&path, bytes.into()).await?;
        let ctx = make_scandal_ctx(1);
        ctx.register_table("events", Arc::new(provider))?;
        let error = ctx
            .sql("SELECT a FROM events WHERE k = 42")
            .await?
            .collect()
            .await
            .err()
            .ok_or("read a replacement object")?;
        assert!(
            error.to_string().contains("precondition failure"),
            "{error}"
        );
        Ok(())
    }
}
