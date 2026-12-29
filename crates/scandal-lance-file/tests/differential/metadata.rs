//! Structural metadata, field isolation, and Arrow schema import.
use super::*;
use arrow::buffer::OffsetBuffer;
use lance_core::datatypes::Schema as LanceSchema;
use lance_file::{versions, writer::FileWriterOptions};
use lance_io::object_store::ObjectStore;

#[test]
fn rejects_out_of_bounds_column_metadata_before_issuing_a_read() {
    let mut bytes = zipped(100).1.to_vec();
    let trailer = bytes.len() - 40;
    bytes[trailer + 8..trailer + 16].copy_from_slice(&u64::MAX.to_le_bytes());
    let error = scan(&mut Rng(0), open, &bytes.into(), None, &[0], &session())
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("invalid Lance footer"),
        "{error}"
    );
}

#[test]
fn bridge_round_trips_extended_arrow_types() {
    let list_values = Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as arrow_array::ArrayRef;
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::new(vec![0, 2, 4].into()),
        list_values,
        None,
    );
    let fsl = FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        2,
        Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])),
        None,
    );
    let batch = RecordBatch::try_from_iter(vec![
        ("b", Arc::new(BooleanArray::from(vec![true, false])) as _),
        ("i8", Arc::new(Int8Array::from(vec![-1, 2])) as _),
        ("u64", Arc::new(UInt64Array::from(vec![10, 20])) as _),
        ("f32", Arc::new(Float32Array::from(vec![1.5, -2.5])) as _),
        ("f64", Arc::new(Float64Array::from(vec![3.25, 4.75])) as _),
        ("d32", Arc::new(Date32Array::from(vec![1, 2])) as _),
        ("d64", Arc::new(Date64Array::from(vec![86_400_000, 0])) as _),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![1_000, 2_000]).with_timezone("UTC")) as _,
        ),
        (
            "dec",
            Arc::new(
                Decimal128Array::from(vec![12345, -678])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ) as _,
        ),
        ("s", Arc::new(StringArray::from(vec!["alpha", "beta"])) as _),
        (
            "ls",
            Arc::new(LargeStringArray::from(vec!["gamma", "delta"])) as _,
        ),
        (
            "bin",
            Arc::new(BinaryArray::from_vec(vec![b"ab", b"cde"])) as _,
        ),
        ("list", Arc::new(list) as _),
        ("fsl", Arc::new(fsl) as _),
    ])
    .unwrap();

    let file = write(
        &batch,
        &Options {
            version: ConcreteFileVersion::V2_2,
            rows: 2,
            page: 1024,
            settings: vec![],
        },
    );
    let session = session();
    let projection: Vec<_> = (0..batch.num_columns()).collect();
    let want = expected(&batch, None, &projection, &session);
    let (got, _) = scan(&mut Rng(0), open, &file, None, &projection, &session).unwrap();
    assert!(same_rows(&concat(got, &want, &session), &want));
}

#[tokio::test]
async fn unequal_column_lengths_fail_only_when_short_field_is_requested() {
    let store = ObjectStore::memory();
    let path = "unequal.lance".into();
    let array =
        Arc::new(arrow58::array::Int64Array::from(vec![10, 20, 30])) as arrow58::array::ArrayRef;
    let batch = arrow58::array::RecordBatch::try_from_iter(vec![
        ("long", Arc::clone(&array)),
        ("short", Arc::clone(&array)),
    ])
    .unwrap();
    let schema = LanceSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut writer = versions::v2_1::create_writer(
        store.create(&path).await.unwrap(),
        schema,
        FileWriterOptions::default(),
    )
    .unwrap();
    writer.write_column(0, Arc::clone(&array)).await.unwrap();
    writer.write_column(1, array.slice(0, 1)).await.unwrap();
    writer.finish().await.unwrap();
    let bytes = store.read_one_all(&path).await.unwrap();

    let read = |field| scan(&mut Rng(0), open, &bytes, None, &[field], &session());
    let (batches, _) = read(0).unwrap();
    assert_eq!(batches.iter().map(|b| b.len()).sum::<usize>(), 3);
    assert!(read(1).is_err());
}
