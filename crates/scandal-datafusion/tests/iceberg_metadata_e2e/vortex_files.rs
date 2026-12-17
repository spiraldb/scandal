//! Mixed readers, explicit name mapping and file-local deletion coordinates.
use std::cell::RefCell;
use std::error::Error;
use std::sync::Arc;

use arrow_array::{Int32Array, Int64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use scandal_datafusion::{ScandalTableConfig, ScandalTableProvider, SnapshotSelector};
use scandal_iceberg::PuffinDv;
use scandal_parquet::ParquetFormat;
use scandal_vortex::VortexFormat;
use serde_json::{Value, json};
use vortex::VortexSessionDefault;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

use super::{LIST, MANIFEST, METADATA, avro};

type TestResult<T> = Result<T, Box<dyn Error>>;

async fn vortex_file() -> TestResult<Bytes> {
    let session = VortexSession::default().with_tokio();
    let schema = Arc::new(Schema::new(vec![
        Field::new("old", DataType::Int32, false),
        Field::new("stored_id", DataType::Int64, true),
        Field::new("stored_sequence", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![Some(17), None, None])),
            Arc::new(Int64Array::from(vec![None, None, Some(0)])),
        ],
    )?;
    let root = Field::new_struct("root", batch.schema().fields().clone(), false);
    let data = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch)), &root)?;
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .write(&mut bytes, data.to_array_stream())
        .await?;
    Ok(Bytes::copy_from_slice(bytes.freeze().as_slice()))
}

fn parquet_file() -> TestResult<Vec<u8>> {
    let field =
        Field::new("old", DataType::Int32, false).with_metadata([("PARQUET:field_id", "1")]);
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![7, 8, 9]))],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    Ok(writer.into_inner()?)
}

async fn manifests(store: &dyn ObjectStore, sizes: [usize; 3], blob: usize) -> TestResult<()> {
    let files = [
        ("first", "VORTEX"),
        ("absent", "VORTEX"),
        ("last", "PARQUET"),
    ];
    let data = avro(MANIFEST, files.into_iter().zip(sizes).map(|((name,format),size)| {
        let upper = (name=="absent").then(||vec![json!({"key":1,"value":"\u{0}\u{0}\u{0}\u{0}"})]);
        json!({"status":1,"data_file":{"content":0,"file_format":format,
            "file_path":format!("s3://bucket/{name}.bin"),"record_count":3,"file_size_in_bytes":size,
            "referenced_data_file":null,"content_offset":null,"content_size_in_bytes":null,"upper_bounds":upper}})
    }))?;
    let deletes = avro(
        MANIFEST,
        ["first", "absent"].map(|name| {
            json!({"status":1,"data_file":{
            "content":1,"file_format":"PUFFIN","file_path":format!("s3://bucket/{name}.puffin"),
            "record_count":1,"file_size_in_bytes":blob+8,
            "referenced_data_file":format!("s3://bucket/{name}.bin"),
            "content_offset":4,"content_size_in_bytes":blob,"upper_bounds":null}})
        }),
    )?;
    let list = avro(LIST,[("data",data.len(),0),("deletes",deletes.len(),1)].map(|(name,len,content)|json!({
       "manifest_path":format!("s3://bucket/{name}.avro"),"manifest_length":len,"partition_spec_id":0,
       "content":content,"sequence_number":1,"added_snapshot_id":10,"first_row_id":(content==0).then_some(0)
    })))?;
    store.put(&"list.avro".into(), list.into()).await?;
    store.put(&"data.avro".into(), data.into()).await?;
    store.put(&"deletes.avro".into(), deletes.into()).await?;
    Ok(())
}

#[tokio::test]
async fn mixed_snapshot_resolves_formats_and_ids_before_decoding_survivors() -> TestResult<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let vortex = vortex_file().await?;
    let parquet = parquet_file()?;
    let blob = PuffinDv::encode(&RoaringTreemap::from_iter([1]))?;
    manifests(
        store.as_ref(),
        [vortex.len(), vortex.len(), parquet.len()],
        blob.len(),
    )
    .await?;
    let mut metadata: Value = serde_json::from_str(METADATA)?;
    metadata["next-row-id"] = json!(9);
    metadata["snapshots"][0]["added-rows"] = json!(9);
    store
        .put(&"unmapped.json".into(), metadata.to_string().into())
        .await?;
    metadata["properties"] = json!({"schema.name-mapping.default":json!([
            {"field-id":1,"names":["old"]},
            {"field-id":2147483540,"names":["stored_id"]},
            {"field-id":2147483539,"names":["stored_sequence"]}
        ]).to_string()});
    store
        .put(&"mapped.json".into(), metadata.to_string().into())
        .await?;

    // No data or delete objects exist yet. The absent file must remain unopened.
    let lineage = ScandalTableProvider::try_from_iceberg_metadata_with_lineage(
        Arc::clone(&store),
        "mapped.json",
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await?;
    let formats = RefCell::new(Vec::new());
    let custom = ScandalTableProvider::try_from_iceberg_metadata_with_formats(
        Arc::clone(&store),
        "mapped.json",
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
        |name, schema, session| {
            formats.borrow_mut().push(name.to_owned());
            assert_eq!(schema.field(1).name(), "renamed");
            match name {
                "VORTEX" => Ok(Arc::new(VortexFormat::new(session.clone()))),
                "PARQUET" => Ok(Arc::new(
                    ParquetFormat::new(session.clone()).with_nested_field_ids(Arc::clone(schema)),
                )),
                _ => unreachable!(),
            }
        },
    )
    .await?;
    assert_eq!(formats.into_inner(), ["VORTEX", "PARQUET"]);
    let unmapped = ScandalTableProvider::try_from_iceberg_metadata(
        Arc::clone(&store),
        "unmapped.json",
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await?;
    store.put(&"first.bin".into(), vortex.into()).await?;
    store.put(&"last.bin".into(), parquet.into()).await?;
    let puffin = [b"PFA1".as_slice(), blob.as_slice(), b"PFA1"].concat();
    store.put(&"first.puffin".into(), puffin.into()).await?;
    let ctx = SessionContext::new();
    ctx.register_table("mapped", Arc::new(lineage))?;
    ctx.register_table("custom", Arc::new(custom))?;
    ctx.register_table("unmapped", Arc::new(unmapped))?;
    let result = ctx
        .sql("SELECT renamed FROM unmapped WHERE renamed > 0")
        .await?
        .collect()
        .await;
    assert!(result.is_err_and(|e| e.to_string().contains("name mapping")));
    for (table, extra) in [
        ("mapped", ", _row_id, _last_updated_sequence_number"),
        ("custom", ""),
    ] {
        let batches = ctx
            .sql(&format!(
                "SELECT renamed, old{extra} FROM {table} WHERE renamed > 0 ORDER BY renamed"
            ))
            .await?
            .collect()
            .await?;
        let mut rows = Vec::new();
        for batch in batches {
            assert!(batch.columns().iter().all(|col| col.null_count() == 0));
            let col = |i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected int64")
            };
            for row in 0..batch.num_rows() {
                let k = col(0)?.value(row);
                rows.push(k);
                assert_eq!(col(1)?.value(row), 42);
                if table == "mapped" {
                    assert_eq!(col(2)?.value(row), if k == 1 { 17 } else { k - 1 });
                    assert_eq!(col(3)?.value(row), if k == 3 { 0 } else { 1 });
                }
            }
        }
        assert_eq!(rows, [1, 3, 7, 8, 9]);
    }
    Ok(())
}
