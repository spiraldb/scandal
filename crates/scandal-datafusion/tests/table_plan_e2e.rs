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
use futures::future::BoxFuture;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal::format::{Directory, ExpansionRequest};
use scandal::plan::{IoContext, LazyNode, Plan};
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalStorage, ScandalTable, ScandalTableConfig,
    ScandalTableProvider, register_scandal_rules,
};
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::ScanRuntimeBuilder;
use vortex::VortexSessionDefault as _;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt as _;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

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

/// This custom node can produce a filtered plan but cannot report where
/// its rows were before pruning. It deliberately only implements `expand`.
#[derive(Debug)]
struct EstimatedTable(Arc<Plan>, DType);

impl LazyNode for EstimatedTable {
    fn metadata_query(
        &self,
        req: &scandal::plan::MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<vortex_array::scalar::Scalar> {
        let scandal::plan::MetadataRequest::Exact(request) = req else {
            return None;
        };
        if max_summaries.is_some() {
            return None;
        }
        self.0.exact_summary(request)
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Estimated(0)
    }

    fn dtype(&self) -> &DType {
        &self.1
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(self.0.expand_files(request, io, 2))
    }
}

#[test]
fn exact_live_count_equal_to_an_estimate_cannot_rule_out_deletes() {
    let dtype = VortexSession::default()
        .arrow()
        .from_arrow_schema(&schema(false))
        .unwrap();
    let empty = Arc::new(Plan::Empty {
        dtype: dtype.clone(),
    });
    assert!(!ScandalTable::new(Arc::clone(&empty)).may_have_deletes());
    let unknown = Arc::new(Plan::Lazy(Arc::new(EstimatedTable(empty, dtype))));
    assert!(ScandalTable::new(Arc::clone(&unknown)).may_have_deletes());
    assert!(ScandalTable::from_metadata(unknown).is_err());
}

#[tokio::test]
async fn filtered_aggregate_over_estimated_custom_table_needs_no_offsets() {
    let (store, entries) = store().await;
    let storage = ScandalStorage::object_store(store, entries);
    let dtype = VortexSession::default()
        .arrow()
        .from_arrow_schema(&schema(false))
        .unwrap();
    let format: Arc<dyn scandal::format::FileFormat> =
        Arc::new(ParquetFormat::new(ParquetSession::new()));
    let mut directory = Directory::new(dtype.clone());
    for object in storage.object_specs() {
        directory = directory.unopened(object, Arc::clone(&format));
    }
    let table = EstimatedTable(directory.into_plan().unwrap(), dtype);
    let total_bytes = storage.total_bytes();
    let provider = ScandalTableProvider::try_from_table(
        ScandalTable::from_node(Arc::new(table)),
        storage,
        schema(false),
        2 * ROWS as u64,
        total_bytes,
        ScandalTableConfig::new(),
    )
    .unwrap();
    assert_eq!(count_and_sum(provider).await, EXPECTED);
}

/// An unchanged output projection cannot validate the declared input.
#[tokio::test]
async fn custom_root_cannot_change_an_unprojected_field() {
    let (store, entries) = store().await;
    let storage = ScandalStorage::object_store(store, entries);
    let session = VortexSession::default();
    let declared = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("extra", DataType::Int64, false),
    ]));
    let mut directory = Directory::new(session.arrow().from_arrow_schema(&schema(false)).unwrap());
    let format: Arc<dyn scandal::format::FileFormat> =
        Arc::new(ParquetFormat::new(ParquetSession::new()));
    for object in storage.object_specs() {
        directory = directory.unopened(object, Arc::clone(&format));
    }
    let table = EstimatedTable(
        directory.into_plan().unwrap(),
        session.arrow().from_arrow_schema(&declared).unwrap(),
    );
    let total_bytes = storage.total_bytes();
    let provider = ScandalTableProvider::try_from_table(
        ScandalTable::from_node(Arc::new(table)),
        storage,
        declared,
        2 * ROWS as u64,
        total_bytes,
        ScandalTableConfig::new(),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider)).unwrap();
    let err = ctx
        .sql("SELECT id FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("expanded root changed"), "{err}");
}

/// Session policies set when a reader is configured must also be visible
/// to execution, without leaking into other providers or masking an override.
#[tokio::test]
async fn lazy_reader_and_execution_share_the_configured_session() {
    let (store, entries) = store().await;
    let config = ScandalTableConfig::new();
    let independent = config.clone();
    config.session().allow_unknown();
    let custom = VortexSession::default();
    let overridden = config.clone().with_vortex_session(custom.clone());
    let open = |config| {
        ScandalTableProvider::try_from_lazy_files(
            ScandalFormat::Parquet,
            schema(false),
            Arc::clone(&store),
            entries.clone(),
            config,
        )
        .unwrap()
    };
    let provider = open(config);
    assert!(provider.vortex_session().allows_unknown());
    assert!(!open(independent).vortex_session().allows_unknown());
    let other = open(overridden);
    assert!(!other.vortex_session().allows_unknown());
    custom.allow_unknown();
    assert!(other.vortex_session().allows_unknown());
    assert_eq!(count_and_sum(provider).await, EXPECTED);
}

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
    use scandal::plan::FieldOrdinal;
    use scandal_iceberg::{IcebergDataFile, IcebergManifestEntry, IcebergTable};
    use vortex_array::dtype::{Nullability, PType};
    use vortex_array::scalar::Scalar;

    let (store, entries) = store().await;
    let dtype = VortexSession::default()
        .arrow()
        .from_arrow_schema(&schema(false))
        .unwrap();
    let format: Arc<dyn scandal::format::FileFormat> =
        Arc::new(ParquetFormat::new(ParquetSession::new()));
    let storage = ScandalStorage::object_store(store, entries);
    let files = storage
        .object_specs()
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
                entry,
                IcebergManifestEntry::new(ROWS as u64).with_column_bounds(FieldOrdinal(0), bounds),
                dtype.clone(),
                Arc::clone(&format),
            ))
        })
        .collect();
    let table = IcebergTable::try_new(dtype, files).unwrap();
    let total_bytes = storage.total_bytes();
    let provider = ScandalTableProvider::try_from_table(
        ScandalTable::from_node(Arc::new(table)),
        storage,
        schema(false),
        2 * ROWS as u64,
        total_bytes,
        ScandalTableConfig::new(),
    )
    .unwrap();
    assert_eq!(count_and_sum(provider).await, EXPECTED);
}
