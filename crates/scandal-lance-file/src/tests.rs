use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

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
    compile::EvidenceEvaluator,
    host::{HostIoDriver, MemoryObjectDriver},
    io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec},
    operator::scan::ScanRequest,
    plan::{
        AggRequest, ColumnSelection, FieldMask, IoContext, LazyNode, Plan, RowSet, gt, lit, root,
    },
};
use vortex_array::{ExecutionCtx, field_path};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::{LanceFormat, external, io::Reads};

const ROWS: i64 = 32768;

async fn write(version: ConcreteFileVersion) -> lance_core::Result<Bytes> {
    let store = ObjectStore::memory();
    let path = "fixture.lance".into();
    let keys = Int64Array::from_iter((0..ROWS).map(|i| (i % 3 != 0).then_some(i)));
    let nested = StructArray::from(RecordBatch::try_from_iter(vec![
        ("key", Arc::new(keys.clone()) as arrow58::array::ArrayRef),
        ("position", Arc::new(Int64Array::from_iter_values(0..ROWS))),
    ])?);
    let payload = StringArray::from_iter_values((0..ROWS).map(|i| format!("{i:0100}")));
    let batch = RecordBatch::try_from_iter(vec![
        ("key", Arc::new(keys) as arrow58::array::ArrayRef),
        ("nested", Arc::new(nested)),
        ("payload", Arc::new(payload)),
    ])?;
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
        let window = plans[0].1.slice(1..ROWS as u64)?;
        let Plan::AsyncLeaf(leaf) = window.as_ref() else {
            return Err(vortex_err!("Expected Lance column"));
        };
        // Physical row 4095 is null. Matches must retain window-local positions.
        assert!(leaf.supports_decoded_filter(), "{version:?}");
        let local = RowSet::from_indices(vec![0, 1, 3, 4094, 4095, 32766])?;
        let predicate = gt(root(), lit(3i64)).bind(leaf.dtype())?;
        let decoded = drive(
            &scheduler,
            &driver,
            leaf.execute(&local, &[FieldMask::All], &mut io),
        )
        .await?;
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let mask = scandal::plan::ArrayExprExt::apply_bound(decoded, &predicate)?
            .execute::<vortex_array::arrays::BoolArray>(&mut ctx)?;
        let mask =
            vortex_array::arrays::bool::BoolArrayExt::to_mask_fill_null_false(&mask, &mut ctx)?;
        let matches = RowSet::from_indices(
            local
                .to_runs_vec()
                .into_iter()
                .flatten()
                .enumerate()
                .filter_map(|(i, row)| mask.value(i).then_some(row))
                .collect(),
        )?;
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
        assert!(
            file.fields[2].bridge.get().is_none(),
            "built ColumnBridge for unprojected payload"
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
    let lazy: &dyn LazyNode = file.as_ref();
    assert_eq!(lazy.exact_summary(&req), expected);
    assert_eq!(lazy.exact_summary_with_budget(&req, 0), None);
    assert_eq!(lazy.exact_summary_with_budget(&req, 1), expected);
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
async fn shared_lance_cache_reduces_reads_on_warm_split_and_waves_coalesce() -> VortexResult<()> {
    // 1. Coalescing: 4 adjacent `submit_request` calls in one wave merge into 1 physical read.
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::nvme("coalesced.lance", Some(16)));
    driver.insert(object, Bytes::from_static(b"0123456789abcdef"));
    let reads = Reads::new(scheduler.scope(), object, 16);
    let f0 = reads.submit_request(std::iter::once(0..4).collect(), 0);
    let f1 = reads.submit_request(std::iter::once(4..8).collect(), 0);
    let f2 = reads.submit_request(std::iter::once(8..12).collect(), 0);
    let f3 = reads.submit_request(std::iter::once(12..16).collect(), 0);
    let (r0, r1, r2, r3) = drive(&scheduler, &driver, async move {
        let (a, b, c, d) = futures::try_join!(f0, f1, f2, f3).map_err(external)?;
        Ok((a, b, c, d))
    })
    .await?;
    assert_eq!(r0, vec![Bytes::from_static(b"0123")]);
    assert_eq!(r1, vec![Bytes::from_static(b"4567")]);
    assert_eq!(r2, vec![Bytes::from_static(b"89ab")]);
    assert_eq!(r3, vec![Bytes::from_static(b"cdef")]);
    assert_eq!(
        driver.total_gets(),
        1,
        "4 contiguous wave requests should coalesce into 1 physical GET"
    );

    // Independently bound splits of the same page share its initialization buffers.
    let bytes = write(ConcreteFileVersion::V2_2).await.map_err(external)?;
    let len = bytes.len() as u64;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let spec = ObjectSpec::nvme("cached.lance", Some(len));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&spec)?, bytes);
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io)).await?;
    let scan = ScanRequest::project_columns(file.dtype(), None, ColumnSelection::all())?;
    let request = scan.for_expansion(EvidenceEvaluator::default_session());
    let cache = LanceFormat::scan_cache(&request, &io);
    let col = file.column_with_cache(2, Arc::clone(&cache), &io)?;

    let before_first = driver.total_gets();
    let first = drive(
        &scheduler,
        &driver,
        col.execute(&RowSet::from_range(0..2048), &[FieldMask::All], &mut io),
    )
    .await?;
    assert_eq!(first.len(), 2048);
    let first_gets = driver.total_gets() - before_first;

    let col = file.column_with_cache(2, LanceFormat::scan_cache(&request, &io), &io)?;
    let before_second = driver.total_gets();
    let second = drive(
        &scheduler,
        &driver,
        col.execute(&RowSet::from_range(2048..4096), &[FieldMask::All], &mut io),
    )
    .await?;
    assert_eq!(second.len(), 2048);
    let second_gets = driver.total_gets() - before_second;
    assert!(cache.stats().await.hits > 0);
    let next = scan.for_expansion(EvidenceEvaluator::default_session());
    assert_eq!(
        LanceFormat::scan_cache(&next, &io)
            .stats()
            .await
            .num_entries,
        0
    );
    assert!(
        second_gets < first_gets,
        "shared LanceCache should reduce reads on subsequent splits of a page (first={first_gets}, second={second_gets})"
    );
    Ok(())
}

#[tokio::test]
async fn shared_page_cache_isolates_same_type_fields_and_files() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut files = Vec::new();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let rows = RowSet::from_indices(vec![1, 4095, 8192])?;
    for name in ["first", "second"] {
        let store = ObjectStore::memory();
        let path = "strings.lance".into();
        let values = |field: &str| {
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("{name}-{field}-{}", i % 11)),
            )) as arrow58::array::ArrayRef
        };
        let batch = RecordBatch::try_from_iter([("a", values("a")), ("b", values("b"))])
            .map_err(external)?;
        let mut writer = versions::create_writer(
            ConcreteFileVersion::V2_2,
            store.create(&path).await.map_err(external)?,
            Schema::try_from(batch.schema().as_ref()).map_err(external)?,
            FileWriterOptions::default(),
        )
        .map_err(external)?;
        writer.write_batch(&batch).await.map_err(external)?;
        writer.finish().await.map_err(external)?;
        let bytes = store.read_one_all(&path).await.map_err(external)?;
        let spec = ObjectSpec::nvme(name, Some(bytes.len() as u64));
        driver.insert(io.bind_object(&spec)?, bytes);
        let file = drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io)).await?;
        files.push((name, file));
    }
    let request = ScanRequest::project_columns(files[0].1.dtype(), None, ColumnSelection::all())?
        .for_expansion(EvidenceEvaluator::default_session());
    let shared = LanceFormat::scan_cache(&request, &io);
    for (name, file) in files {
        // File expansions receive independent clones of the same request.
        let file_request = request.clone();
        let cache = LanceFormat::scan_cache(&file_request, &io);
        assert!(Arc::ptr_eq(&shared, &cache));
        for (index, field) in ["a", "b"].into_iter().enumerate() {
            let leaf = file.column_with_cache(index, Arc::clone(&cache), &io)?;
            let before = cache.stats().await;
            let values = drive(
                &scheduler,
                &driver,
                leaf.execute(&rows, &[FieldMask::All], &mut io),
            )
            .await?;
            assert_eq!(
                cache.stats().await.hits,
                before.hits,
                "unexpected cache hit for {name}.{field}"
            );
            for (pos, row) in [1, 4095, 8192].into_iter().enumerate() {
                let actual = values.execute_scalar(pos, &mut ctx)?;
                assert_eq!(
                    actual
                        .as_utf8()
                        .value()
                        .ok_or_else(|| vortex_err!("unexpected null"))?
                        .as_str(),
                    format!("{name}-{field}-{}", row % 11)
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn wave_sibling_survives_leader_cancellation() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = scheduler.register(ObjectSpec::nvme("cancel.lance", Some(16)));
    driver.insert(object, Bytes::from_static(b"0123456789abcdef"));

    let reads = Reads::new(scheduler.scope(), object, 16);
    let mut f0 = reads.submit_request(std::iter::once(0..4).collect(), 0);
    let f1 = reads.submit_request(std::iter::once(4..8).collect(), 0);

    // Poll `f0` once so it flushes the wave and owns the first `ReadBatch`, then cancel it.
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(f0.as_mut().poll(&mut cx), Poll::Pending));
    drop(f0);

    // Sibling `f1` must re-submit the retained wave targets and resolve cleanly.
    let res = drive(
        &scheduler,
        &driver,
        async move { f1.await.map_err(external) },
    )
    .await?;
    assert_eq!(res, vec![Bytes::from_static(b"4567")]);
    Ok(())
}

#[tokio::test]
async fn multi_batch_split_returns_zero_copy_chunks_and_single_flights_metadata() -> VortexResult<()>
{
    let bytes = write(ConcreteFileVersion::V2_2).await.map_err(external)?;
    let len = bytes.len() as u64;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let spec = ObjectSpec::nvme("chunked.lance", Some(len));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&spec)?, bytes);
    let mut file =
        (*drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io)).await?).clone();
    // Simulate a wide table whose column metadata sits before the initial footer tail read.
    file.directory = Arc::new(file.directory.without_tail());

    // Lazy `ColumnBridge`: untouched before decode.
    assert!(file.fields.iter().all(|f| f.bridge.get().is_none()));

    let request = ScanRequest::project_columns(file.dtype(), None, ColumnSelection::all())?
        .for_expansion(EvidenceEvaluator::default_session());
    let plan = file.expand(&request, &mut io).await?;
    let Plan::Struct { fields, .. } = plan.as_ref() else {
        return Err(vortex_err!("Expected Lance struct"));
    };
    let plans = fields.field_plans(&[FieldMask::Exact(field_path!(key))])?;
    let Plan::AsyncLeaf(leaf) = plans[0].1.as_ref() else {
        return Err(vortex_err!("Expected Lance column"));
    };

    // Request all 32_768 rows (> LANCE_PIPELINE_BATCH_ROWS = 16_384) concurrently with a
    // second split on the same expanded column to exercise multi-batch `ChunkedArray` import
    // and expansion-scoped metadata single-flighting.
    let all_rows = RowSet::from_range(0..ROWS as u64);
    let sub_rows = RowSet::from_range(0..64);
    let scope_a = scheduler.scope();
    let scope_b = scheduler.scope();
    let leaf_a = Arc::clone(leaf);
    let leaf_b = Arc::clone(leaf);
    let (full, sub) = drive(&scheduler, &driver, async move {
        let mut sess_a = scope_a.session();
        let mut io_a = IoContext::new(&scope_a, &mut sess_a);
        let mut sess_b = scope_b.session();
        let mut io_b = IoContext::new(&scope_b, &mut sess_b);
        futures::try_join!(
            leaf_a.execute(&all_rows, &[FieldMask::All], &mut io_a),
            leaf_b.execute(&sub_rows, &[FieldMask::All], &mut io_b),
        )
    })
    .await?;

    let rows_usize = usize::try_from(ROWS)?;
    assert_eq!(full.len(), rows_usize);
    assert_eq!(sub.len(), 64);
    assert!(file.fields[0].bridge.get().is_some());
    assert!(file.fields[1].bridge.get().is_none());
    assert!(file.fields[2].bridge.get().is_none());

    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for pos in [0usize, 1, 16_383, 16_384, 16_385, rows_usize - 1] {
        let actual = full
            .execute_scalar(pos, &mut ctx)?
            .as_primitive()
            .typed_value::<i64>();
        let i = pos as i64;
        assert_eq!(actual, (i % 3 != 0).then_some(i), "row {pos}");
    }

    // Verify independent expansions on separate schedulers do not share a metadata `OnceCell`,
    // while two splits on the same expansion single-flight into exactly 1 metadata read.
    let sched1 = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let sched2 = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let s1a = sched1.scope();
    let s1b = sched1.scope();
    let s2 = sched2.scope();
    let mut sess1a = s1a.session();
    let mut sess1b = s1b.session();
    let mut sess2 = s2.session();
    let mut io1a = IoContext::new(&s1a, &mut sess1a);
    let mut io1b = IoContext::new(&s1b, &mut sess1b);
    let mut io2 = IoContext::new(&s2, &mut sess2);
    let p1 = file.expand(&request, &mut io1a).await?;
    let p2 = file.expand(&request, &mut io2).await?;
    let (Plan::Struct { fields: f1, .. }, Plan::Struct { fields: f2, .. }) =
        (p1.as_ref(), p2.as_ref())
    else {
        return Err(vortex_err!("Expected Lance struct"));
    };
    let c1 = f1.field_plans(&[FieldMask::Exact(field_path!(payload))])?;
    let c2 = f2.field_plans(&[FieldMask::Exact(field_path!(payload))])?;
    let (Plan::AsyncLeaf(l1), Plan::AsyncLeaf(l2)) = (c1[0].1.as_ref(), c2[0].1.as_ref()) else {
        return Err(vortex_err!("Expected Lance column"));
    };
    let one = RowSet::from_range(0..1);
    let mut fut1a = Box::pin(l1.execute(&one, &[FieldMask::All], &mut io1a));
    let mut fut1b = Box::pin(l1.execute(&one, &[FieldMask::All], &mut io1b));
    assert!(futures::poll!(&mut fut1a).is_pending());
    assert!(futures::poll!(&mut fut1b).is_pending());
    assert_eq!(
        sched1.issue_reads(None, 4).len(),
        1,
        "two splits on the same expansion must single-flight into 1 metadata read"
    );
    let mut fut2 = Box::pin(l2.execute(&one, &[FieldMask::All], &mut io2));
    assert!(futures::poll!(&mut fut2).is_pending());
    assert_eq!(
        sched2.issue_reads(None, 4).len(),
        1,
        "independent schedulers must each issue their own metadata read without sharing a OnceCell"
    );
    Ok(())
}
