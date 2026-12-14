//! Shared runtime reads must stay bound to the provider's original storage.

#![allow(clippy::tests_outside_test_module, clippy::unwrap_used)]

use std::fs;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
};
use scandal_tokio::ScanRuntimeBuilder;
use vortex::VortexSessionDefault;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn file(format: ScandalFormat, start: i64) -> Bytes {
    let ids = Int64Array::from_iter_values(start..start + 3);
    let batch = RecordBatch::try_new(schema(), vec![Arc::new(ids)]).unwrap();
    if format == ScandalFormat::Parquet {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        return bytes.into();
    }

    let session = VortexSession::default();
    let field = Field::new_struct("root", schema().fields().clone(), false);
    let array: ArrayRef = Arc::new(StructArray::from(batch));
    let data = session.arrow().from_arrow_array(array, &field).unwrap();
    block_on(|handle| async move {
        let mut bytes = ByteBufferMut::empty();
        session
            .with_handle(handle)
            .write_options()
            .disable_editions()
            .write(&mut bytes, data.to_array_stream())
            .await
            .unwrap();
        Bytes::copy_from_slice(bytes.freeze().as_slice())
    })
}

fn context(provider: ScandalTableProvider) -> SessionContext {
    let state = register_scandal_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(provider)).unwrap();
    ctx
}

async fn values(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_local_scans_keep_the_open_file_after_path_replacement() {
    let runtime = ScanRuntimeBuilder::new().build();
    for format in [ScandalFormat::Parquet, ScandalFormat::Vortex] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        let replacement = dir.path().join("replacement");
        let original = file(format, 10);
        fs::write(&path, &original).unwrap();
        let provider = ScandalTableProvider::try_from_lazy_local_paths(
            format,
            schema(),
            [(path.clone(), original.len() as u64)],
            ScandalTableConfig::new().with_runtime(Arc::clone(&runtime)),
        )
        .unwrap();
        // Rename replaces the directory entry without modifying the opened file.
        fs::write(&replacement, file(format, 20)).unwrap();
        fs::rename(replacement, path).unwrap();

        let ctx = context(provider);
        assert_eq!(
            values(&ctx, "SELECT id FROM t ORDER BY id").await,
            [10, 11, 12]
        );
        assert_eq!(values(&ctx, "SELECT SUM(id) FROM t").await, [33]);
        drop(ctx);
        assert_eq!(runtime.io_router().registered_count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn warm_cache_distinguishes_matching_first_puts_in_separate_stores() {
    let runtime = ScanRuntimeBuilder::new()
        .with_block_cache(1 << 20, 4096)
        .build();
    let path = Path::from("data.parquet");
    let make_table = async |start| {
        let store = Arc::new(InMemory::new());
        let bytes = file(ScandalFormat::Parquet, start);
        let size = bytes.len() as u64;
        let tag = store.put(&path, bytes.into()).await.unwrap().e_tag.unwrap();
        let entry =
            ScandalObjectEntry::with_size(path.clone(), size).with_immutable_token(tag.clone());
        let provider = ScandalTableProvider::try_from_lazy_files(
            ScandalFormat::Parquet,
            schema(),
            store,
            vec![entry],
            ScandalTableConfig::new().with_runtime(Arc::clone(&runtime)),
        )
        .unwrap();
        (context(provider), (size, tag))
    };
    let (first, first_meta) = make_table(10).await;
    let sql = "SELECT id FROM t ORDER BY id";
    assert_eq!(values(&first, sql).await, [10, 11, 12]);
    assert!(runtime.block_cache_resident_bytes() > 0);

    let (second, second_meta) = make_table(20).await;
    assert_eq!(first_meta, second_meta);
    assert_eq!(values(&second, sql).await, [20, 21, 22]);
    assert_eq!(values(&first, sql).await, [10, 11, 12]);
    drop((first, second));
    assert_eq!(runtime.io_router().registered_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_snapshot_rejects_replacement_even_when_the_new_revision_is_cached() {
    let path = Path::from("snapshot.parquet");
    let store = Arc::new(InMemory::new());
    let original = file(ScandalFormat::Parquet, 10);
    let replacement = file(ScandalFormat::Parquet, 20);
    assert_eq!(original.len(), replacement.len());
    store.put(&path, original.into()).await.unwrap();
    let old = store.head(&path).await.unwrap();
    let runtime = ScanRuntimeBuilder::new()
        .with_block_cache(1 << 20, 4096)
        .build();
    let shared = ScandalTableConfig::new().with_runtime(Arc::clone(&runtime));
    let table = |entry: ScandalObjectEntry, config| {
        context(
            ScandalTableProvider::try_from_lazy_files(
                ScandalFormat::Parquet,
                schema(),
                Arc::<InMemory>::clone(&store),
                [entry],
                config,
            )
            .unwrap(),
        )
    };
    let direct = table((&old).into(), ScandalTableConfig::new());
    let cached = table((&old).into(), shared.clone());
    store.put(&path, replacement.into()).await.unwrap();
    let current = store.head(&path).await.unwrap();
    let latest = table((&current).into(), shared.clone());
    let sql = "SELECT id FROM t ORDER BY id";
    assert_eq!(values(&latest, sql).await, [20, 21, 22]);
    assert!(runtime.block_cache_resident_bytes() > 0);

    // A contradictory length must fail on a direct GET and before a
    // second table can borrow a cached block or replace the live route.
    let mut truncated = current.clone();
    truncated.size -= 1;
    for config in [ScandalTableConfig::new(), shared.clone()] {
        let ctx = table((&truncated).into(), config);
        let error = ctx.sql(sql).await.unwrap().collect().await.unwrap_err();
        assert!(error.to_string().contains("conflicting length"), "{error}");
    }
    assert_eq!(values(&latest, sql).await, [20, 21, 22]);

    for ctx in [direct, cached] {
        let error = ctx.sql(sql).await.unwrap().collect().await.unwrap_err();
        assert!(
            error.to_string().contains("precondition failure"),
            "{error}"
        );
    }

    // InMemory ignores version selectors. A matching ETag and a warm
    // block for that ETag alone must not bypass the version check.
    for etag in [None, current.e_tag.clone()] {
        let mut unsupported = current.clone();
        unsupported.e_tag = etag;
        unsupported.version = Some("missing".to_string());
        let ctx = table(unsupported.into(), shared.clone());
        let error = ctx.sql(sql).await.unwrap().collect().await.unwrap_err();
        assert!(
            error.to_string().contains("object revision changed"),
            "{error}"
        );
    }
    assert_eq!(values(&latest, sql).await, [20, 21, 22]);
}

#[tokio::test]
async fn eager_open_rejects_stale_length_before_binding_suffix_revision() {
    let store = Arc::new(InMemory::new());
    let path = Path::from("resized.parquet");
    let data = file(ScandalFormat::Parquet, 10);
    let stale = ScandalObjectEntry::with_size(path.clone(), data.len() as u64 + 1);
    store.put(&path, data.into()).await.unwrap();
    let error = ScandalTableProvider::try_from_object_store(
        ScandalFormat::Parquet,
        store,
        [stale],
        ScandalTableConfig::new(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("object size changed"), "{error}");
}

#[tokio::test]
async fn unversioned_tables_do_not_inherit_an_older_snapshots_live_routes() {
    let runtime = ScanRuntimeBuilder::new()
        .with_block_cache(1 << 20, 4096)
        .build();
    let store = Arc::new(InMemory::new());
    let path = Path::from("unversioned");
    for format in [ScandalFormat::Parquet, ScandalFormat::Vortex] {
        let install = async |start| {
            let bytes = file(format, start);
            let entry = ScandalObjectEntry::with_size(path.clone(), bytes.len() as u64);
            store.put(&path, bytes.into()).await.unwrap();
            context(
                ScandalTableProvider::try_from_lazy_files(
                    format,
                    schema(),
                    Arc::<InMemory>::clone(&store),
                    [entry],
                    ScandalTableConfig::new().with_runtime(Arc::clone(&runtime)),
                )
                .unwrap(),
            )
        };
        let sql = "SELECT id FROM t ORDER BY id";
        let older = install(10).await;
        assert_eq!(values(&older, sql).await, [10, 11, 12]);
        // The old provider stays alive, but its input is no longer queried.
        let current = install(20).await;
        assert_eq!(values(&current, sql).await, [20, 21, 22]);
        assert_eq!(runtime.io_router().registered_count(), 2);
        drop((older, current));
        assert_eq!(runtime.io_router().registered_count(), 0);
    }
}
