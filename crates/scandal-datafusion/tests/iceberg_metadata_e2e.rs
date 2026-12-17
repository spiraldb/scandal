#![cfg(feature = "iceberg")]
#![allow(clippy::tests_outside_test_module)]

#[path = "iceberg_metadata_e2e/types.rs"]
mod types;
#[path = "iceberg_metadata_e2e/vortex_files.rs"]
mod vortex_files;
use std::error::Error;
use std::sync::Arc;

use apache_avro::{Schema as AvroSchema, Writer, types::Value as AvroValue};
use arrow_array::{Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use scandal_datafusion::{ScandalTableConfig, ScandalTableProvider, SnapshotSelector};
use scandal_iceberg::PuffinDv;
use serde_json::{Value, json};

const METADATA: &str = r#"{
  "format-version":3,"table-uuid":"09a914b4-239d-444f-a35e-8c040957dae8",
  "current-schema-id":2,"next-row-id":6,
  "schemas":[{"type":"struct","schema-id":2,"fields":[
    {"id":2,"name":"old","type":"long","required":true,"initial-default":42},
    {"id":1,"name":"renamed","type":"long","required":true}
  ]}],
  "current-snapshot-id":10,"snapshots":[{"snapshot-id":10,"schema-id":2,
    "sequence-number":1,"manifest-list":"s3://bucket/list.avro","first-row-id":0,"added-rows":6}]
}"#;

const MANIFEST: &str = r#"{"type":"record","name":"entry","fields":[
      {"name":"status","type":"int"},
      {"name":"data_file","type":{"type":"record","name":"file","fields":[
         {"name":"content","type":"int"},{"name":"file_path","type":"string"},
         {"name":"file_format","type":"string"},{"name":"record_count","type":"long"},
         {"name":"file_size_in_bytes","type":"long"},
         {"name":"referenced_data_file","type":["null","string"]},
         {"name":"content_offset","type":["null","long"]},
         {"name":"content_size_in_bytes","type":["null","long"]},
         {"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"bound",
            "fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]}
    ]}}]}"#;

const LIST: &str = r#"{"type":"record","name":"manifest","fields":[
      {"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"},
      {"name":"partition_spec_id","type":"int"},{"name":"content","type":"int"},
      {"name":"sequence_number","type":"long"},{"name":"added_snapshot_id","type":"long"},
      {"name":"first_row_id","type":["null","long"]}]}"#;

fn avro(
    schema: &str,
    rows: impl IntoIterator<Item = Value>,
) -> Result<Vec<u8>, apache_avro::Error> {
    let schema = AvroSchema::parse_str(schema)?;
    let mut writer = Writer::new(&schema, Vec::new())?;
    for row in rows {
        writer.append_value(AvroValue::try_from(row)?.resolve(&schema)?)?;
    }
    writer.into_inner()
}

async fn install_snapshot(
    store: &InMemory,
    data_size: usize,
    dv_size: usize,
    assigned: bool,
) -> Result<(), Box<dyn Error>> {
    let files = ["data", "unavailable"];
    let manifest = avro(MANIFEST,files.map(|name| {
        let upper = (name == "unavailable").then(||vec![json!({"key":1,"value":String::from_utf8_lossy(&0_i32.to_le_bytes())})]);
        json!({"status":1,"data_file":{"content":0,"file_format":"PARQUET",
            "file_path":format!("s3://bucket/{name}.parquet"),"record_count":3,"file_size_in_bytes":data_size,
            "referenced_data_file":null,"content_offset":null,"content_size_in_bytes":null,"upper_bounds":upper}})
    }))?;
    let deletes = avro(
        MANIFEST,
        files.map(|name| {
            json!({"status":1,"data_file":{
            "content":1,"file_format":"PUFFIN","file_path":format!("s3://bucket/{name}.puffin"),
            "record_count":1,"file_size_in_bytes":dv_size+8,
            "referenced_data_file":format!("s3://bucket/{name}.parquet"),
            "content_offset":4,"content_size_in_bytes":dv_size,"upper_bounds":null}})
        }),
    )?;
    let list = avro(LIST, [("manifest",manifest.len(),0),("deletes",deletes.len(),1)].map(|(name,len,content)|json!({
       "manifest_path":format!("s3://bucket/{name}.avro"),"manifest_length":len,"partition_spec_id":0,
       "content":content,"sequence_number":1,"added_snapshot_id":10,"first_row_id":(content==0 && assigned).then_some(0)
    })))?;
    let mut table: Value = serde_json::from_str(METADATA)?;
    if !assigned {
        let old = table["snapshots"][0]
            .as_object_mut()
            .ok_or("missing snapshot")?;
        old.remove("first-row-id");
        old.remove("added-rows");
    }
    store
        .put(&"metadata.json".into(), table.to_string().into())
        .await?;
    store.put(&"list.avro".into(), list.into()).await?;
    store.put(&"manifest.avro".into(), manifest.into()).await?;
    store.put(&"deletes.avro".into(), deletes.into()).await?;
    Ok(())
}

#[tokio::test]
async fn renamed_promoted_and_reused_names_are_resolved_after_registration()
-> Result<(), Box<dyn Error>> {
    let store = Arc::new(InMemory::new());
    let field = Field::new("old", DataType::Int32, false)
        .with_metadata([("PARQUET:field_id".to_owned(), "1".to_owned())]);
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    let data = writer.into_inner()?;
    let blob = PuffinDv::encode(&RoaringTreemap::from_iter([1]))?;
    install_snapshot(&store, data.len(), blob.len(), true).await?;
    let puffin = [b"PFA1".as_slice(), blob.as_slice(), b"PFA1"].concat();

    // Registration cannot depend on even a HEAD of the physical file.
    let provider = ScandalTableProvider::try_from_iceberg_metadata(
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        "metadata.json",
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await?;
    store.put(&"data.parquet".into(), data.into()).await?;
    store.put(&"data.puffin".into(), puffin.into()).await?;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider))?;
    let batches = ctx
        .sql("SELECT sum(renamed), sum(old) FROM t WHERE renamed > 1")
        .await?
        .collect()
        .await?;
    for (i, expected) in [3, 42].into_iter().enumerate() {
        assert_eq!(
            batches[0]
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected int64")?
                .value(0),
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn empty_tables_preserve_schema_and_reject_unknown_references() -> Result<(), Box<dyn Error>>
{
    let store = Arc::new(InMemory::new());
    let mut metadata: Value = serde_json::from_str(METADATA)?;
    metadata["current-snapshot-id"] = Value::Null;
    metadata["snapshots"] = json!([]);
    store
        .put(&"empty.json".into(), metadata.to_string().into())
        .await?;
    let open = |selector| {
        ScandalTableProvider::try_from_iceberg_metadata(
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            "empty.json",
            selector,
            ScandalTableConfig::new(),
        )
    };
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(open(SnapshotSelector::Current).await?))?;
    let rows = ctx
        .sql("SELECT old, renamed FROM t")
        .await?
        .collect()
        .await?;
    assert!(rows.iter().all(|batch| batch.num_rows() == 0));
    assert!(open(SnapshotSelector::Ref("missing")).await.is_err());
    metadata["schemas"][0]["fields"][0]["type"] = json!("unsupported");
    store
        .put(&"empty.json".into(), metadata.to_string().into())
        .await?;
    assert!(open(SnapshotSelector::Current).await.is_err());
    Ok(())
}

#[tokio::test]
async fn lineage_keeps_stored_values_and_physical_positions_across_deletes()
-> Result<(), Box<dyn Error>> {
    for (stored, assigned) in [(false, true), (true, true), (true, false)] {
        let store = Arc::new(InMemory::new());
        let field = |name: &str, id: i32, nullable: bool| {
            Field::new(name, DataType::Int64, nullable)
                .with_metadata([("PARQUET:field_id".to_owned(), id.to_string())])
        };
        let mut fields = vec![field("renamed", 1, false)];
        let mut columns = vec![Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef];
        if stored {
            fields.extend([
                field("stored_id", 2_147_483_540, true),
                field("stored_seq", 2_147_483_539, true),
            ]);
            columns.push(Arc::new(Int64Array::from(vec![Some(17), None, None])));
            columns.push(Arc::new(Int64Array::from(vec![None, None, Some(0)])));
        }
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
        writer.write(&batch.slice(0, 1))?;
        writer.flush()?;
        writer.write(&batch.slice(1, 2))?;
        let data = writer.into_inner()?;
        let blob = PuffinDv::encode(&RoaringTreemap::from_iter([1]))?;
        install_snapshot(&store, data.len(), blob.len(), assigned).await?;
        let puffin = [b"PFA1".as_slice(), blob.as_slice(), b"PFA1"].concat();
        store.put(&"data.parquet".into(), data.into()).await?;
        store.put(&"data.puffin".into(), puffin.into()).await?;
        let provider = ScandalTableProvider::try_from_iceberg_metadata_with_lineage(
            store,
            "metadata.json",
            SnapshotSelector::Current,
            ScandalTableConfig::new(),
        )
        .await?;
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider))?;
        let batches=ctx.sql("SELECT _row_id, _last_updated_sequence_number FROM t WHERE renamed > 0 ORDER BY renamed").await?.collect().await?;
        let mut rows = Vec::new();
        for batch in batches {
            let col = |i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected int64")
            };
            rows.extend(col(0)?.iter().zip(col(1)?.iter()));
        }
        if !assigned {
            assert_eq!(rows, vec![(None, None); 2]);
            continue;
        }
        let filtered=ctx.sql("SELECT renamed FROM t WHERE renamed > 1 AND _row_id = 2 AND _last_updated_sequence_number IN (0,1)").await?.collect().await?;
        assert_eq!(filtered.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(
            rows,
            vec![
                (Some(if stored { 17 } else { 0 }), Some(1)),
                (Some(2), Some(if stored { 0 } else { 1 }))
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn assigned_snapshot_rejects_unassigned_manifest() -> Result<(), Box<dyn Error>> {
    let store = Arc::new(InMemory::new());
    install_snapshot(&store, 10, 20, false).await?;
    store.put(&"metadata.json".into(), METADATA.into()).await?;
    let result = ScandalTableProvider::try_from_iceberg_metadata(
        store,
        "metadata.json",
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await;
    assert!(result.is_err_and(|e| e.to_string().contains("missing first_row_id")));
    Ok(())
}
