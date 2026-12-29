//! Iceberg snapshot resolution, delete vectors and Parquet extension encodings.
#![allow(clippy::tests_outside_test_module)]
use std::error::Error;
use std::sync::Arc;

use apache_avro::{Schema as AvroSchema, Writer, types::Value as AvroValue};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, FixedSizeBinaryArray, Int32Array, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema, extension::Uuid};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
use parquet::variant::{VariantArray, VariantArrayBuilder, VariantBuilderExt};
use roaring::RoaringTreemap;
use scandal_next_datafusion::NextTable;
use scandal_next_iceberg::PuffinDv;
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

fn context(store: Arc<InMemory>) -> Result<SessionContext, Box<dyn Error>> {
    let ctx = SessionContext::new();
    ctx.register_object_store(ListingTableUrl::parse("s3://bucket")?.get_url(), store);
    Ok(ctx)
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
    let ctx = context(Arc::clone(&store))?;
    let state = ctx.state();
    let defaults = Default::default();
    let missing = [("ref".into(), "missing".into())].into();
    let open = |options| {
        NextTable::open_table(
            &state,
            "s3://bucket/empty.json",
            "iceberg",
            options,
            scandal_next_formats::defaults(),
        )
    };
    ctx.register_table("t", Arc::new(open(&defaults).await?))?;
    let rows = ctx
        .sql("SELECT old, renamed FROM t")
        .await?
        .collect()
        .await?;
    assert!(rows.iter().all(|batch| batch.num_rows() == 0));
    assert!(open(&missing).await.is_err());
    metadata["schemas"][0]["fields"][0]["type"] = json!("unsupported");
    store
        .put(&"empty.json".into(), metadata.to_string().into())
        .await?;
    assert!(open(&defaults).await.is_err());
    Ok(())
}

#[tokio::test]
async fn assigned_snapshot_rejects_unassigned_manifest() -> Result<(), Box<dyn Error>> {
    let store = Arc::new(InMemory::new());
    install_snapshot(&store, 10, 20, false).await?;
    store.put(&"metadata.json".into(), METADATA.into()).await?;
    let ctx = context(store)?;
    let table = NextTable::open_table(
        &ctx.state(),
        "s3://bucket/metadata.json",
        "iceberg",
        &Default::default(),
        scandal_next_formats::defaults(),
    )
    .await?;
    ctx.register_table("t", Arc::new(table))?;
    let result = ctx.sql("select * from t").await?.collect().await;
    assert!(result.is_err_and(|e| e.to_string().contains("missing first_row_id")));
    Ok(())
}

const WKB: [u8; 21] = [
    1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

async fn special_types() -> Result<SessionContext, Box<dyn Error>> {
    let mut builder = VariantArrayBuilder::new(3);
    builder.append_value(42_i32);
    builder.append_null();
    builder.append_value("third");
    let variant = builder.build();
    let fields = [
        Field::new("k", DataType::Int32, false),
        Field::new("uuid_col", DataType::FixedSizeBinary(16), false).with_extension_type(Uuid),
        Field::new("fixed_col", DataType::FixedSizeBinary(2), false),
        Field::new("geom", DataType::Binary, false),
        Field::new("geog", DataType::Binary, false),
        variant.field("v").with_nullable(true),
        // The table schema requires NULL even when a file stores values for this ID.
        Field::new("missing", DataType::Int32, true),
    ];
    let mut metadata: Value = serde_json::from_str(METADATA)?;
    let types = [
        "int",
        "uuid",
        "fixed[2]",
        "geometry(srid:4326)",
        "geography(srid:4326, spherical)",
        "variant",
        "unknown",
    ];
    let mut logical = Vec::new();
    let mut physical = Vec::new();
    for (i, (mut field, kind)) in fields.into_iter().zip(types).enumerate() {
        logical.push(
            json!({"id":i+1,"name":field.name(),"type":kind,"required":!field.is_nullable()}),
        );
        field
            .metadata_mut()
            .insert("PARQUET:field_id", (i + 1).to_string());
        physical.push(field);
    }
    logical.push(json!({"id":8,"name":"new_id","type":"uuid","required":true,
        "initial-default":"00112233-4455-6677-8899-aabbccddeeff"}));
    metadata["schemas"][0]["fields"] = logical.into();
    let schema = Arc::new(Schema::new(physical));
    let geometry: ArrayRef = Arc::new(BinaryArray::from(vec![WKB.as_slice(); 3]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(FixedSizeBinaryArray::try_from_iter(
                [[7_u8; 16]; 3].into_iter(),
            )?),
            Arc::new(FixedSizeBinaryArray::try_from_iter(
                [[1_u8, 2]; 3].into_iter(),
            )?),
            Arc::clone(&geometry),
            geometry,
            ArrayRef::from(variant),
            Arc::new(Int32Array::from(vec![91, 92, 93])),
        ],
    )?;
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    writer.write(&batch)?;
    let data = writer.into_inner()?;
    let blob = PuffinDv::encode(&RoaringTreemap::from_iter([1]))?;
    let store = Arc::new(InMemory::new());
    install_snapshot(&store, data.len(), blob.len(), true).await?;
    store
        .put(&"metadata.json".into(), metadata.to_string().into())
        .await?;
    let puffin = [b"PFA1".as_slice(), blob.as_slice(), b"PFA1"].concat();
    store.put(&"data.parquet".into(), data.into()).await?;
    store.put(&"data.puffin".into(), puffin.into()).await?;
    let ctx = context(store)?;
    let provider = NextTable::open_table(
        &ctx.state(),
        "s3://bucket/metadata.json",
        "iceberg",
        &Default::default(),
        scandal_next_formats::defaults(),
    )
    .await?;
    ctx.register_table("t", Arc::new(provider))?;
    Ok(ctx)
}

#[tokio::test]
async fn stored_parquet_uuid() -> Result<(), Box<dyn Error>> {
    let ctx = special_types().await?;
    let batches = ctx
        .sql("SELECT uuid_col FROM t WHERE k > 0")
        .await?
        .collect()
        .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    for batch in batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .ok_or("expected UUID")?;
        for i in 0..batch.num_rows() {
            assert_eq!(values.value(i), [7; 16]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn iceberg_special_types_round_trip_through_physical_parquet() -> Result<(), Box<dyn Error>> {
    let ctx = special_types().await?;
    let batches = ctx
        .sql("SELECT new_id, fixed_col, geom, geog, v, missing FROM t WHERE k > 0 AND missing IS NULL ORDER BY k")
        .await?
        .collect()
        .await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let mut row = 0;
    for batch in batches {
        let uuid = |i| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or("expected UUID")
        };
        let binary = |i| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or("expected binary")
        };
        assert_eq!(batch.column(5).logical_null_count(), batch.num_rows());
        let variant = VariantArray::try_new(batch.column(4).as_ref())?;
        for i in 0..batch.num_rows() {
            assert_eq!(binary(1)?.value(i), [1, 2]);
            assert_eq!(binary(2)?.value(i), WKB);
            assert_eq!(binary(3)?.value(i), WKB);
            assert!(variant.is_valid(i));
            if row == 0 {
                assert_eq!(variant.value(i).as_int32(), Some(42));
            } else {
                assert_eq!(variant.value(i).as_string(), Some("third"));
            }
            row += 1;
            assert_eq!(batch.column(5).data_type(), &DataType::Null);
            assert_eq!(
                uuid(0)?.value(i),
                [
                    0, 17, 34, 51, 68, 85, 102, 119, 136, 153, 170, 187, 204, 221, 238, 255
                ]
            );
        }
    }
    Ok(())
}
