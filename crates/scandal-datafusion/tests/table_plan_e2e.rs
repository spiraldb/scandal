//! A provider scans whatever table plan it holds: a lazy directory of files whose type differs
//! from the declared schema, a lazy directory read through a shared `ScanRuntime`, and one node
//! (an Iceberg table) spanning several objects.

#![allow(
    clippy::tests_outside_test_module,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation
)]

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
};
use scandal_tokio::ScanRuntimeBuilder;

const ROWS: i64 = 1_000;

fn schema(nullable: bool) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "id",
        DataType::Int64,
        nullable,
    )]))
}

/// A Parquet file of ids `start..start + ROWS` in four row groups, declared non-null.
fn parquet_file(start: i64) -> Bytes {
    let batch = RecordBatch::try_new(
        schema(false),
        vec![Arc::new(Int64Array::from_iter_values(start..start + ROWS))],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(250))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(buf)
}

/// Two files, ids `0..1000` and `1000..2000`, in an in-memory store.
async fn store() -> (Arc<dyn ObjectStore>, Vec<ScandalObjectEntry>) {
    let store = Arc::new(InMemory::new());
    let mut entries = Vec::new();
    for (i, start) in [0, ROWS].into_iter().enumerate() {
        let path = ObjectPath::from(format!("t/{i}.parquet"));
        let bytes = parquet_file(start);
        let len = bytes.len() as u64;
        store.put(&path, bytes.into()).await.unwrap();
        entries.push(ScandalObjectEntry::with_size(path, len));
    }
    (store, entries)
}

async fn count_and_sum(provider: ScandalTableProvider) -> (i64, i64) {
    let ctx = SessionContext::new_with_state(
        register_scandal_rules(
            datafusion::execution::SessionStateBuilder::new().with_default_features(),
        )
        .build(),
    );
    ctx.register_table("t", Arc::new(provider)).unwrap();
    let batches = ctx
        .sql("SELECT COUNT(*), SUM(id) FROM t WHERE id >= 1500")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let column = |i: usize| {
        batches[0]
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 result")
            .value(0)
    };
    (column(0), column(1))
}

const EXPECTED: (i64, i64) = (500, (1500 + 1999) * 500 / 2);

/// A lazy table declared nullable over non-null files: each file opens with its own type, and
/// the scan rebinds to it rather than rejecting the file.
#[tokio::test]
async fn lazy_files_may_differ_from_the_declared_type() {
    let (store, entries) = store().await;
    let provider = ScandalTableProvider::try_from_lazy_files(
        ScandalFormat::Parquet,
        schema(true),
        store,
        entries,
        ScandalTableConfig::new(),
    )
    .unwrap();
    assert_eq!(count_and_sum(provider).await, EXPECTED);
}

/// A lazy table read through a shared runtime: each unopened file opens under the identity the
/// runtime registered its object with, so its reads reach the store.
#[tokio::test(flavor = "multi_thread")]
async fn lazy_files_open_through_a_shared_runtime() {
    let (store, entries) = store().await;
    let runtime = ScanRuntimeBuilder::new().build();
    let provider = ScandalTableProvider::try_from_lazy_files(
        ScandalFormat::Parquet,
        schema(false),
        store,
        entries,
        ScandalTableConfig::new().with_runtime(runtime),
    )
    .unwrap();
    assert_eq!(count_and_sum(provider).await, EXPECTED);
}

/// One node over both objects: an Iceberg table, which prunes the first file by its manifest.
#[cfg(feature = "iceberg")]
#[tokio::test]
async fn one_node_spans_the_tables_objects() {
    use scandal::compile::ZoneStats;
    use scandal::io::ObjectSpec;
    use scandal::plan::FieldId;
    use scandal_datafusion::{ScandalStorage, ScandalTable};
    use scandal_iceberg::{IcebergDataFile, IcebergManifestEntry, IcebergTable};
    use scandal_parquet::{ParquetFormat, ParquetSession};
    use vortex::VortexSessionDefault as _;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;
    use vortex_arrow::ArrowSessionExt as _;
    use vortex_session::VortexSession;

    let (store, entries) = store().await;
    let dtype = VortexSession::default()
        .arrow()
        .from_arrow_schema(&schema(false))
        .unwrap();
    let format: Arc<dyn scandal::format::FileFormat> =
        Arc::new(ParquetFormat::new(ParquetSession::new()));
    let files = entries
        .iter()
        .zip([0, ROWS])
        .map(|(entry, start)| {
            let bounds = ZoneStats::from_raw_bounds(
                Some(Scalar::from(start)),
                Some(Scalar::from(start + ROWS - 1)),
                Some(0),
                None,
                true,
                &DType::Primitive(PType::I64, Nullability::NonNullable),
            );
            Arc::new(IcebergDataFile::new(
                ObjectSpec::new(entry.object_identity(), 128, None, entry.size),
                IcebergManifestEntry::new(ROWS as u64).with_column_bounds(FieldId(0), bounds),
                dtype.clone(),
                Arc::clone(&format),
            ))
        })
        .collect();
    let table = IcebergTable::new(dtype, files);
    let total_bytes = entries.iter().filter_map(|entry| entry.size).sum();
    let provider = ScandalTableProvider::from_table(
        ScandalTable::from_node(Arc::new(table)),
        ScandalStorage::object_store(store, entries),
        schema(false),
        2 * ROWS as u64,
        total_bytes,
        ScandalTableConfig::new(),
    );
    assert_eq!(count_and_sum(provider).await, EXPECTED);
}
