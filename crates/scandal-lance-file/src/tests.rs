use std::future::Future;
use std::sync::Arc;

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
use lance_encoding::EncodingsIo;
use lance_file::{version::ConcreteFileVersion, versions, writer::FileWriterOptions};
use lance_io::object_store::ObjectStore;
use scandal::{
    budget::SegmentBudget,
    compile::EvidenceEvaluator,
    host::{HostIoDriver, MemoryObjectDriver},
    io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec},
    operator::scan::ScanRequest,
    plan::{
        AggRequest, ColumnSelection, FieldMask, IoContext, LazyNode, Plan, RowSet, gt, lit, root,
    },
    split::WindowedPlan,
};
use vortex_array::{ExecutionCtx, field_path};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::{LanceFormat, cache::Pages, external, io::Reads};

const ROWS: i64 = 32768;

async fn write(version: ConcreteFileVersion) -> lance_core::Result<Bytes> {
    write_fixture(version, false).await
}

async fn write_fixture(
    version: ConcreteFileVersion,
    with_sibling: bool,
) -> lance_core::Result<Bytes> {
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

async fn drive<T>(
    scheduler: &IoScheduler,
    driver: &MemoryObjectDriver,
    future: impl Future<Output = VortexResult<T>>,
) -> VortexResult<T> {
    let mut future = std::pin::pin!(future);
    loop {
        if let std::task::Poll::Ready(result) = futures::poll!(&mut future) {
            return result;
        }
        if scheduler
            .drive_reads(64, |read| driver.execute_read(read))
            .await
            == 0
        {
            tokio::task::yield_now().await;
        }
    }
}

#[tokio::test]
async fn selected_rows_match_nullable_input_across_versions() -> VortexResult<()> {
    for version in [
        ConcreteFileVersion::V2_0,
        ConcreteFileVersion::V2_1,
        ConcreteFileVersion::V2_2,
        ConcreteFileVersion::V2_3,
    ] {
        let bytes = write(version).await.map_err(external)?;
        let len = bytes.len() as u64;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let driver = MemoryObjectDriver::for_scheduler(&scheduler);
        let object = ObjectSpec::new(ObjectIdentity::unique("fixture"), 16, None, Some(len));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        driver.insert(io.bind_object(&object)?, bytes);
        let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io)).await?;
        let request = ScanRequest::project_columns(file.dtype(), None, ColumnSelection::all())?
            .for_expansion(EvidenceEvaluator::default_session());
        let plan = file.expand(&request, &mut io).await?;
        let Plan::Struct { fields, .. } = plan.as_ref() else {
            return Err(vortex_err!("Expected Lance struct"));
        };
        let plans = fields.field_plans(&[FieldMask::Exact(field_path!(key))])?;
        assert_eq!(plans.len(), 1);
        let window = WindowedPlan::slice(&plans[0].1, 1..ROWS as u64)?;
        let Plan::AsyncLeaf(leaf) = window.as_ref() else {
            return Err(vortex_err!("Expected Lance column"));
        };
        // Physical row 4095 is null. Matches must retain window-local positions.
        let local = RowSet::from_indices(vec![0, 1, 3, 4094, 4095, 32766])?;
        let predicate = gt(root(), lit(3i64)).bind(leaf.dtype())?;
        let future = leaf
            .eval_filter(&local, &predicate, &mut io)
            .ok_or_else(|| vortex_err!("Missing Lance filter"))?;
        let matches = drive(&scheduler, &driver, future).await?;
        assert_eq!(
            matches.to_runs_vec(),
            vec![3..4, 4095..4096, 32766..32767],
            "{version:?}"
        );
        assert!(
            driver.total_bytes() < len,
            "projected key read whole file for {version:?}"
        );
        let nested = fields.field_plans(&[FieldMask::Prefix(field_path!(nested))])?;
        let Plan::AsyncLeaf(leaf) = nested[0].1.as_ref() else {
            return Err(vortex_err!("Expected Lance column"));
        };
        let rows = RowSet::from_indices(vec![0, 1, 4, 4095, 4096, 32767])?;
        let values = drive(
            &scheduler,
            &driver,
            leaf.execute(&rows, &[FieldMask::All], &mut io),
        )
        .await?;
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        assert_eq!(values.len(), 6);
        for (position, id) in [0i64, 1, 4, 4095, 4096, 32767].into_iter().enumerate() {
            let actual = values
                .execute_scalar(position, &mut ctx)?
                .as_struct()
                .field_by_idx(0)
                .ok_or_else(|| vortex_err!("missing nested value"))?
                .as_primitive()
                .typed_value::<i64>();
            assert_eq!(
                actual,
                (id % 3 != 0).then_some(id),
                "{version:?}, physical row {id}"
            );
        }
        assert!(
            file.fields[2].metadata.get().is_none(),
            "decoded unprojected payload"
        );
    }
    Ok(())
}

#[tokio::test]
async fn rejects_out_of_bounds_column_metadata_before_issuing_a_read() -> VortexResult<()> {
    let mut bytes = write(ConcreteFileVersion::V2_2)
        .await
        .map_err(external)?
        .to_vec();
    let trailer = bytes.len() - 40;
    bytes[trailer + 8..trailer + 16].copy_from_slice(&u64::MAX.to_le_bytes());
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = ObjectSpec::new(
        ObjectIdentity::unique("invalid-cmo"),
        16,
        None,
        Some(bytes.len() as u64),
    );
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&object)?, bytes.into());
    let error = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io))
        .await
        .err()
        .ok_or_else(|| vortex_err!("accepted invalid offsets"))?;
    assert!(error.to_string().contains("Invalid Lance offset directory"));
    assert_eq!(driver.total_gets(), 1);
    Ok(())
}

#[tokio::test]
async fn submits_before_poll_and_preserves_empty_slots_and_duplicates() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("staged"),
        16,
        None,
        Some(8),
    ));
    driver.insert(object, Bytes::from_static(b"abcdefgh"));
    let reads = Reads::new(scheduler.scope(), object, 8);
    let pending = reads.submit_request(vec![5..8, 2..2, 0..3, 5..8], 0);
    drop(reads);
    assert!(
        scheduler
            .drive_reads(64, |read| driver.execute_read(read))
            .await
            > 0
    );
    let buffers = pending.await.map_err(external)?;
    assert_eq!(
        buffers,
        vec![
            Bytes::from_static(b"fgh"),
            Bytes::new(),
            Bytes::from_static(b"abc"),
            Bytes::from_static(b"fgh")
        ]
    );
    Ok(())
}

#[tokio::test]
async fn exact_summary_answers_row_count_and_empty_reads_skip_scheduler() -> VortexResult<()> {
    let bytes = write(ConcreteFileVersion::V2_2).await.map_err(external)?;
    let len = bytes.len() as u64;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = ObjectSpec::new(ObjectIdentity::unique("summary"), 16, None, Some(len));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&object)?, bytes);
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io)).await?;
    let bytes_after_open = driver.total_bytes();
    let req = AggRequest::row_count();
    let expected = req.try_satisfy_from_zone_stats(None, ROWS as u64, None);
    assert!(expected.is_some());
    assert_eq!(file.exact_summary(&req), expected);
    assert_eq!(file.exact_summary_with_budget(&req, 0), None);
    assert_eq!(file.exact_summary_with_budget(&req, 1), expected);
    assert_eq!(driver.total_bytes(), bytes_after_open);

    let reads = Reads::new(scheduler.scope(), io.bind_object(&object)?, len);
    assert!(
        reads
            .submit_request(vec![], 0)
            .await
            .map_err(external)?
            .is_empty()
    );
    assert_eq!(
        reads
            .submit_request(vec![2..2, 5..5], 0)
            .await
            .map_err(external)?,
        vec![Bytes::new(), Bytes::new()]
    );
    assert_eq!(driver.total_bytes(), bytes_after_open);
    Ok(())
}

#[tokio::test]
async fn bridge_round_trips_extended_arrow_types() -> VortexResult<()> {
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
            Arc::new(TimestampMicrosecondArray::from(vec![1_000, 2_000]).with_timezone("UTC")) as _,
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

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = ObjectSpec::new(
        ObjectIdentity::unique("types"),
        16,
        None,
        Some(bytes.len() as u64),
    );
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&object)?, bytes);
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io)).await?;
    let rows = RowSet::from_range(0..2);
    for col in 0..col_count {
        let leaf = file.column(col, &io)?;
        let array = drive(
            &scheduler,
            &driver,
            leaf.execute(&rows, &[FieldMask::All], &mut io),
        )
        .await?;
        assert_eq!(array.len(), 2, "column {col}");
    }
    Ok(())
}

#[tokio::test]
async fn unequal_column_lengths_fail_only_when_short_field_is_requested() -> VortexResult<()> {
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
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = ObjectSpec::new(
        ObjectIdentity::unique("unequal"),
        16,
        None,
        Some(bytes.len() as u64),
    );
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&object)?, bytes);
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io)).await?;
    let rows = RowSet::from_range(0..3);
    let long = file.column(0, &io)?;
    let short = file.column(1, &io)?;
    assert_eq!(
        drive(
            &scheduler,
            &driver,
            long.execute(&rows, &[FieldMask::All], &mut io)
        )
        .await?
        .len(),
        3
    );
    let error = drive(
        &scheduler,
        &driver,
        short.execute(&rows, &[FieldMask::All], &mut io),
    )
    .await
    .err()
    .ok_or_else(|| vortex_err!("accepted short field"))?;
    assert!(error.to_string().contains("1 rows, expected 3"));
    Ok(())
}

#[tokio::test]
async fn shared_lance_cache_reduces_reads_on_warm_split() -> VortexResult<()> {
    let bytes = write_fixture(ConcreteFileVersion::V2_2, true)
        .await
        .map_err(external)?;
    let len = bytes.len() as u64;
    let capacity = 4 * 1024 * 1024;
    let budget = SegmentBudget::new(capacity * 8);
    let scheduler = Arc::new(
        IoScheduler::new(IoLimits::unlimited(), Some(budget.clone()))
            .with_decoder_cache_bytes(capacity),
    );
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let spec = ObjectSpec::nvme("cached.lance", Some(len));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&spec)?, bytes.clone());
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io)).await?;
    let col = file.column(2, &io)?;

    // Load column metadata first so only decoder state differs between reads.
    drive(
        &scheduler,
        &driver,
        col.execute(&RowSet::from_range(0..2048), &[FieldMask::All], &mut io),
    )
    .await?;
    let root = Pages::root(&scheduler).ok_or_else(|| vortex_err!("missing decoder cache"))?;
    let cache = &root.0;
    assert_eq!(cache.capacity_bytes(), Some(capacity));
    let cold = cache.stats().await;
    assert!(cold.size_bytes > 0);
    assert!(budget.resident_bytes() >= cold.size_bytes);
    let rows = RowSet::from_range(2048..4096);
    let before = driver.total_gets();
    let warm = drive(
        &scheduler,
        &driver,
        col.execute(&rows, &[FieldMask::All], &mut io),
    )
    .await?;
    assert_eq!(warm.len(), 2048);
    let warm_gets = driver.total_gets() - before;
    let stats = cache.stats().await;
    assert!(stats.hits > cold.hits);

    // Reopening the same path must not hit entries for a prior schema mapping.
    let reopened = drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io)).await?;
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for (index, expected) in [
        (2, format!("{:0100}", 2048)),
        (3, format!("sibling-{:040}", 2048)),
    ] {
        let col = reopened.column(index, &io)?;
        let values = drive(
            &scheduler,
            &driver,
            col.execute(&rows, &[FieldMask::All], &mut io),
        )
        .await?;
        let first = values.execute_scalar(0, &mut ctx)?;
        assert_eq!(
            first.as_utf8().value().map(|v| v.as_str()),
            Some(expected.as_str())
        );
        assert_eq!(cache.stats().await.hits, stats.hits);
    }
    assert!(cache.stats().await.misses > stats.misses);

    // Rebind the original metadata to a scheduler that disallows retention.
    let disabled = Arc::new(IoScheduler::default().with_decoder_cache_bytes(0));
    let driver = MemoryObjectDriver::for_scheduler(&disabled);
    let scope = disabled.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&spec)?, bytes);
    let col = file.column(2, &io)?;
    let uncached = drive(
        &disabled,
        &driver,
        col.execute(&rows, &[FieldMask::All], &mut io),
    )
    .await?;
    assert_eq!(uncached.len(), warm.len());
    assert!(driver.total_gets() > warm_gets);
    assert_eq!(cache.stats().await.hits, stats.hits);
    Ok(())
}
