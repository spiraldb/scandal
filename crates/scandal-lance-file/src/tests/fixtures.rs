use arrow58::{
    array::{
        BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array, FixedSizeListArray,
        Float32Array, Float64Array, Int8Array, Int32Array, Int64Array, LargeStringArray, ListArray,
        StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
    },
    buffer::OffsetBuffer,
    datatypes::{DataType, Field},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use lance_core::datatypes::Schema;
use lance_file::{version::ConcreteFileVersion, versions, writer::FileWriterOptions};
use lance_io::object_store::ObjectStore;
use std::future::Future;
use std::sync::Arc;
use vortex_error::VortexResult;

use crate::external;

pub(super) const ROWS: i64 = 32768;

// Only Lance's fixture writer gets a runtime. Drop it before returning the bytes.
fn writer_runtime<T>(future: impl Future<Output = VortexResult<T>>) -> VortexResult<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(external)?
        .block_on(future)
}

pub(super) fn write(version: ConcreteFileVersion) -> VortexResult<Bytes> {
    write_fixture(version, false)
}

pub(super) fn write_fixture(
    version: ConcreteFileVersion,
    with_sibling: bool,
) -> VortexResult<Bytes> {
    writer_runtime(async { encode(version, with_sibling).await.map_err(external) })
}

async fn encode(version: ConcreteFileVersion, with_sibling: bool) -> lance_core::Result<Bytes> {
    let store = ObjectStore::memory();
    let path = "fixture.lance".into();
    let keys = Int64Array::from_iter((0..ROWS).map(|i| (i % 3 != 0).then_some(i)));
    let nested = StructArray::from(RecordBatch::try_from_iter(vec![
        ("key", Arc::new(keys.clone()) as arrow58::array::ArrayRef),
        ("position", Arc::new(Int64Array::from_iter_values(0..ROWS))),
    ])?);
    let payload = StringArray::from_iter_values((0..ROWS).map(|i| format!("{i:0100}")));
    let mut columns = vec![
        ("key", Arc::new(keys) as arrow58::array::ArrayRef),
        ("nested", Arc::new(nested)),
        ("payload", Arc::new(payload)),
    ];
    if with_sibling {
        let sibling = StringArray::from_iter_values((0..ROWS).map(|i| format!("sibling-{i:040}")));
        columns.push(("sibling", Arc::new(sibling)));
    }
    let batch = RecordBatch::try_from_iter(columns)?;
    let schema = Schema::try_from(batch.schema().as_ref())?;
    let mut writer = versions::create_writer(
        version,
        store.create(&path).await?,
        schema,
        FileWriterOptions {
            data_cache_bytes: Some(8192),
            ..Default::default()
        },
    )?;
    for i in 0..8 {
        writer.write_batch(&batch.slice(i * 4096, 4096)).await?;
    }
    writer.finish().await?;
    store.read_one_all(&path).await
}

pub(super) fn types() -> VortexResult<(Bytes, usize)> {
    writer_runtime(async {
        let store = ObjectStore::memory();
        let path = "types.lance".into();
        let list_values = Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as arrow58::array::ArrayRef;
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
                Arc::new(TimestampMicrosecondArray::from(vec![1_000, 2_000]).with_timezone("UTC"))
                    as _,
            ),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![12345, -678])
                        .with_precision_and_scale(10, 2)
                        .map_err(external)?,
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
        .map_err(external)?;
        let col_count = batch.num_columns();
        let schema = Schema::try_from(batch.schema().as_ref()).map_err(external)?;
        let mut writer = versions::create_writer(
            ConcreteFileVersion::V2_2,
            store.create(&path).await.map_err(external)?,
            schema,
            FileWriterOptions::default(),
        )
        .map_err(external)?;
        writer.write_batch(&batch).await.map_err(external)?;
        writer.finish().await.map_err(external)?;
        let bytes = store.read_one_all(&path).await.map_err(external)?;
        Ok((bytes, col_count))
    })
}

pub(super) fn unequal() -> VortexResult<Bytes> {
    writer_runtime(async {
        let store = ObjectStore::memory();
        let path = "unequal.lance".into();
        let array = Arc::new(Int64Array::from(vec![10, 20, 30])) as arrow58::array::ArrayRef;
        let batch = RecordBatch::try_from_iter(vec![
            ("long", Arc::clone(&array)),
            ("short", Arc::clone(&array)),
        ])
        .map_err(external)?;
        let schema = Schema::try_from(batch.schema().as_ref()).map_err(external)?;
        let mut writer = versions::v2_1::create_writer(
            store.create(&path).await.map_err(external)?,
            schema,
            FileWriterOptions::default(),
        )
        .map_err(external)?;
        writer
            .write_column(0, Arc::clone(&array))
            .await
            .map_err(external)?;
        writer
            .write_column(1, array.slice(0, 1))
            .await
            .map_err(external)?;
        writer.finish().await.map_err(external)?;
        let bytes = store.read_one_all(&path).await.map_err(external)?;
        Ok(bytes)
    })
}
