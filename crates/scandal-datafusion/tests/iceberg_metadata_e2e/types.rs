//! Physical extension encodings, a stored unknown column, and binary defaults.
use std::error::Error;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, extension::Uuid};
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
use parquet::variant::{VariantArray, VariantArrayBuilder, VariantBuilderExt};
use roaring::RoaringTreemap;
use scandal_datafusion::{ScandalTableConfig, ScandalTableProvider, SnapshotSelector};
use scandal_iceberg::PuffinDv;
use serde_json::{Value, json};

use super::{METADATA, install_snapshot};

#[tokio::test]
async fn iceberg_special_types_round_trip_through_physical_parquet() -> Result<(), Box<dyn Error>> {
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
    let wkb = [
        1_u8, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];
    let geometry: ArrayRef = Arc::new(BinaryArray::from(vec![wkb.as_slice(); 3]));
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
    let provider = ScandalTableProvider::try_from_iceberg_metadata(
        store,
        "metadata.json",
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await?;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider))?;
    let batches = ctx
        .sql("SELECT uuid_col, fixed_col, geom, geog, v, missing, new_id FROM t WHERE k > 0 AND missing IS NULL ORDER BY k")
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
                .downcast_ref::<BinaryArray>()
                .ok_or("expected binary")
        };
        assert_eq!(batch.column(5).logical_null_count(), batch.num_rows());
        let variant = VariantArray::try_new(batch.column(4).as_ref())?;
        for i in 0..batch.num_rows() {
            assert_eq!(uuid(0)?.value(i), [7; 16]);
            assert_eq!(binary(1)?.value(i), [1, 2]);
            assert_eq!(binary(2)?.value(i), wkb);
            assert_eq!(binary(3)?.value(i), wkb);
            assert!(variant.is_valid(i));
            if row == 0 {
                assert_eq!(variant.value(i).as_int32(), Some(42));
            } else {
                assert_eq!(variant.value(i).as_string(), Some("third"));
            }
            row += 1;
            assert_eq!(batch.column(5).data_type(), &DataType::Null);
            assert_eq!(
                uuid(6)?.value(i),
                [
                    0, 17, 34, 51, 68, 85, 102, 119, 136, 153, 170, 187, 204, 221, 238, 255
                ]
            );
        }
    }
    Ok(())
}
