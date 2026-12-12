//! A lazy directory must behave like one table even when individual file schemas differ.

#![allow(clippy::tests_outside_test_module, clippy::unwrap_used)]

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
};
use vortex::VortexSessionDefault;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const FORMATS: [ScandalFormat; 2] = [ScandalFormat::Parquet, ScandalFormat::Vortex];

async fn encode(format: ScandalFormat, batch: &RecordBatch) -> Bytes {
    if format == ScandalFormat::Parquet {
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        return writer.into_inner().unwrap().into();
    }

    let session = VortexSession::default().with_tokio();
    let root = Field::new_struct("root", batch.schema().fields().clone(), false);
    let array: ArrayRef = Arc::new(StructArray::from(batch.clone()));
    let data = session.arrow().from_arrow_array(array, &root).unwrap();
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .write(&mut bytes, data.to_array_stream())
        .await
        .unwrap();
    Bytes::copy_from_slice(bytes.freeze().as_slice())
}

async fn context(
    format: ScandalFormat,
    schema: SchemaRef,
    files: &[RecordBatch],
    config: ScandalTableConfig,
) -> SessionContext {
    let store = Arc::new(InMemory::new());
    let mut entries = Vec::new();
    for (i, batch) in files.iter().enumerate() {
        let path = Path::from(format!("table/{i}.{}", format.extension()));
        let bytes = encode(format, batch).await;
        entries.push(ScandalObjectEntry::with_size(
            path.clone(),
            bytes.len() as u64,
        ));
        store.put(&path, bytes.into()).await.unwrap();
    }
    let provider =
        ScandalTableProvider::try_from_lazy_files(format, schema, store, entries, config).unwrap();
    let state = register_scandal_rules(SessionStateBuilder::new().with_default_features()).build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(provider)).unwrap();
    ctx
}

fn declared() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("fee", DataType::Int64, true),
    ]))
}

fn legacy() -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "amount",
            Arc::new(Int32Array::from(vec![i32::MIN, -1, i32::MAX])) as ArrayRef,
        ),
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
    ])
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evolved_directory_matches_declared_rows() {
    let current = RecordBatch::try_new(
        declared(),
        vec![
            Arc::new(Int64Array::from(vec![4, 5, 6])),
            Arc::new(Int64Array::from(vec![
                None,
                Some(2_147_483_648),
                Some(-2_147_483_649),
            ])),
            Arc::new(Int64Array::from(vec![Some(9), None, Some(7)])),
        ],
    )
    .unwrap();
    // Materialize the expected rows independently of the engine's schema mapping.
    let original = RecordBatch::try_new(
        declared(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![-2_147_483_648, -1, 2_147_483_647])),
            Arc::new(Int64Array::new_null(3)),
        ],
    )
    .unwrap();
    let oracle = MemTable::try_new(declared(), vec![vec![original, current.clone()]]).unwrap();
    let reference = SessionContext::new();
    reference.register_table("t", Arc::new(oracle)).unwrap();
    let files = [legacy(), current];
    for format in FORMATS {
        let ctx = context(format, declared(), &files, ScandalTableConfig::new()).await;
        for sql in [
            "SELECT id, amount, fee FROM t ORDER BY id",
            "SELECT id, fee FROM t WHERE amount >= 2147483647 ORDER BY id",
            "SELECT id FROM t WHERE amount < -2147483648 ORDER BY id",
            "SELECT id, amount FROM t WHERE fee IS NULL ORDER BY id",
            "SELECT SUM(amount), COUNT(fee), MIN(amount), MAX(amount) FROM t",
            "SELECT SUM(amount), COUNT(*) FROM t WHERE amount < 2147483648",
        ] {
            let expected = reference.sql(sql).await.unwrap().collect().await.unwrap();
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            if sql.starts_with("SELECT SUM") {
                let explain = displayable(plan.as_ref()).indent(false).to_string();
                assert!(
                    explain.contains("ScandalAggExec"),
                    "{format:?} {sql}\n{explain}"
                );
            }
            let actual = collect(plan, ctx.task_ctx()).await.unwrap();
            let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
            let actual = concat_batches(&actual[0].schema(), &actual).unwrap();
            assert_eq!(actual, expected, "{format:?} {sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_fields_and_exact_directories_reject_incompatible_files() {
    // Even an all-valid batch has a nullable physical amount field.
    let physical = Arc::new(Schema::new(vec![Field::new(
        "amount",
        DataType::Int64,
        true,
    )]));
    let files =
        [RecordBatch::try_new(physical, vec![Arc::new(Int64Array::from(vec![2]))]).unwrap()];
    for format in FORMATS {
        for name in ["missing", "amount"] {
            let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
            let ctx = context(format, schema, &files, ScandalTableConfig::new()).await;
            let err = ctx
                .sql("SELECT * FROM t")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap_err();
            assert!(err.to_string().contains(name), "{format:?} {name}: {err}");
        }

        let exact = ScandalTableConfig::new().with_exact_lazy_schema(true);
        let ctx = context(format, declared(), &[legacy()], exact).await;
        let err = ctx
            .sql("SELECT id FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("directory's type"),
            "{format:?}: {err}"
        );
    }
}
