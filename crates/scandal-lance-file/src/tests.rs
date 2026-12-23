mod fixtures;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use bytes::Bytes;
use fixtures::{ROWS, write, write_fixture};
use futures::FutureExt;
use lance_encoding::EncodingsIo;
use lance_file::version::ConcreteFileVersion;
use scandal::{
    budget::SegmentBudget,
    compile::EvidenceEvaluator,
    host::{HostIoDriver, MemoryObjectDriver},
    io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec},
    operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress},
    plan::{
        AggRequest, ColumnSelection, Emit, FieldMask, IoContext, LazyNode, Plan, RowSet, gt, lit,
        root,
    },
    split::WindowedPlan,
};
use vortex_array::{ExecutionCtx, field_path};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::{LanceFormat, cache::Pages, external, io::Reads};

fn immediate<T>(future: impl Future<Output = T>) -> VortexResult<T> {
    future
        .now_or_never()
        .ok_or_else(|| vortex_err!("Expected immediate in-memory completion"))
}

#[derive(Default)]
struct Signal(AtomicBool);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn drive<T>(
    scheduler: &IoScheduler,
    driver: &MemoryObjectDriver,
    future: impl Future<Output = VortexResult<T>>,
) -> VortexResult<T> {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let mut future = std::pin::pin!(future);
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    loop {
        signal.0.store(false, Ordering::Relaxed);
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
        let reads = immediate(scheduler.drive_reads(64, |read| driver.execute_read(read)))?;
        assert!(
            reads > 0 || signal.0.load(Ordering::Relaxed),
            "Lance stalled without a read or wake"
        );
    }
}

// Exercise the host compute queue as well as the standalone leaf's inline path.
fn scan_keys(
    window: Arc<Plan>,
    scheduler: &Arc<IoScheduler>,
    driver: &MemoryObjectDriver,
) -> VortexResult<()> {
    let request = ScanRequest::new(None, Emit::project_all(window.dtype()));
    let scan = Scan::builder_with_scheduler(
        window,
        request,
        Arc::clone(scheduler),
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut start = 1;
    let mut computed = false;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(waiter) => {
                immediate(scheduler.drive_or_wait(driver, 64, waiter))??;
            }
            ScanWorkerProgress::Compute(work) => {
                computed = true;
                worker.complete(work.execute())?;
            }
            ScanWorkerProgress::Batch(batch) => {
                assert!(!batch.is_empty());
                for index in (0..batch.len()).step_by(4096).chain([batch.len() - 1]) {
                    let id = start + index as i64;
                    let actual = batch
                        .execute_scalar(index, &mut ctx)?
                        .as_primitive()
                        .typed_value::<i64>();
                    assert_eq!(actual, (id % 3 != 0).then_some(id), "scan row {id}");
                }
                start += batch.len() as i64;
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert!(computed);
    assert_eq!(start, ROWS);
    Ok(())
}

#[test]
fn selected_rows_match_nullable_input_across_versions() -> VortexResult<()> {
    for version in [
        ConcreteFileVersion::V2_0,
        ConcreteFileVersion::V2_1,
        ConcreteFileVersion::V2_2,
        ConcreteFileVersion::V2_3,
    ] {
        let bytes = write(version)?;
        let len = bytes.len() as u64;
        // One read slot forces the dense selection through multiple decode windows.
        let scheduler = Arc::new(IoScheduler::new(IoLimits::new(0, 1), None));
        let driver = MemoryObjectDriver::for_scheduler(&scheduler);
        let object = ObjectSpec::new(ObjectIdentity::unique("fixture"), 16, None, Some(len));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        driver.insert(io.bind_object(&object)?, bytes);
        let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io))?;
        let request = ScanRequest::project_columns(file.dtype(), None, ColumnSelection::all())?
            .for_expansion(EvidenceEvaluator::default_session());
        let plan = drive(&scheduler, &driver, file.expand(&request, &mut io))?;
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
        let matches = drive(&scheduler, &driver, future)?;
        assert_eq!(
            matches.to_runs_vec(),
            vec![3..4, 4095..4096, 32766..32767],
            "{version:?}"
        );
        assert!(
            driver.total_bytes() < len,
            "projected key read whole file for {version:?}"
        );
        // Cross the decoder batch boundary in a nonzero window, with a short final batch.
        let dense = RowSet::from_range(0..ROWS as u64 - 1);
        let keys = drive(
            &scheduler,
            &driver,
            leaf.execute(&dense, &[FieldMask::All], &mut io),
        )?;
        assert_eq!(keys.len() as i64, ROWS - 1);
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        for position in [0, 4094, 4095, 16383, 16384, 16385, 32766] {
            let id = position as i64 + 1;
            let actual = keys
                .execute_scalar(position, &mut ctx)?
                .as_primitive()
                .typed_value::<i64>();
            assert_eq!(
                actual,
                (id % 3 != 0).then_some(id),
                "{version:?}, physical row {id}"
            );
        }
        scan_keys(window, &scheduler, &driver)?;
        let nested = fields.field_plans(&[FieldMask::Prefix(field_path!(nested))])?;
        let Plan::AsyncLeaf(leaf) = nested[0].1.as_ref() else {
            return Err(vortex_err!("Expected Lance column"));
        };
        let rows = RowSet::from_indices(vec![0, 1, 4, 4095, 4096, 32767])?;
        let values = drive(
            &scheduler,
            &driver,
            leaf.execute(&rows, &[FieldMask::All], &mut io),
        )?;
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

#[test]
fn rejects_out_of_bounds_column_metadata_before_issuing_a_read() -> VortexResult<()> {
    let mut bytes = write(ConcreteFileVersion::V2_2)?.to_vec();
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
        .err()
        .ok_or_else(|| vortex_err!("accepted invalid offsets"))?;
    assert!(error.to_string().contains("Invalid Lance offset directory"));
    assert_eq!(driver.total_gets(), 1);
    Ok(())
}

#[test]
fn submits_before_poll_and_preserves_empty_slots_and_duplicates() -> VortexResult<()> {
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
    assert!(immediate(scheduler.drive_reads(64, |read| driver.execute_read(read)))? > 0);
    let buffers = immediate(pending)?.map_err(external)?;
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

#[test]
fn exact_summary_answers_row_count_and_empty_reads_skip_scheduler() -> VortexResult<()> {
    let bytes = write(ConcreteFileVersion::V2_2)?;
    let len = bytes.len() as u64;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let driver = MemoryObjectDriver::for_scheduler(&scheduler);
    let object = ObjectSpec::new(ObjectIdentity::unique("summary"), 16, None, Some(len));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    driver.insert(io.bind_object(&object)?, bytes);
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io))?;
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
        immediate(reads.submit_request(vec![], 0))?
            .map_err(external)?
            .is_empty()
    );
    assert_eq!(
        immediate(reads.submit_request(vec![2..2, 5..5], 0))?.map_err(external)?,
        vec![Bytes::new(), Bytes::new()]
    );
    assert_eq!(driver.total_bytes(), bytes_after_open);
    Ok(())
}

#[test]
fn bridge_round_trips_extended_arrow_types() -> VortexResult<()> {
    let (bytes, col_count) = fixtures::types()?;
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
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io))?;
    let rows = RowSet::from_range(0..2);
    for col in 0..col_count {
        let leaf = file.column(col, &io)?;
        let array = drive(
            &scheduler,
            &driver,
            leaf.execute(&rows, &[FieldMask::All], &mut io),
        )?;
        assert_eq!(array.len(), 2, "column {col}");
    }
    Ok(())
}

#[test]
fn unequal_column_lengths_fail_only_when_short_field_is_requested() -> VortexResult<()> {
    let bytes = fixtures::unequal()?;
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
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&object, &mut io))?;
    let rows = RowSet::from_range(0..3);
    let long = file.column(0, &io)?;
    let short = file.column(1, &io)?;
    assert_eq!(
        drive(
            &scheduler,
            &driver,
            long.execute(&rows, &[FieldMask::All], &mut io)
        )?
        .len(),
        3
    );
    let error = drive(
        &scheduler,
        &driver,
        short.execute(&rows, &[FieldMask::All], &mut io),
    )
    .err()
    .ok_or_else(|| vortex_err!("accepted short field"))?;
    assert!(error.to_string().contains("1 rows, expected 3"));
    Ok(())
}

#[test]
fn shared_lance_cache_reduces_reads_on_warm_split() -> VortexResult<()> {
    let bytes = write_fixture(ConcreteFileVersion::V2_2, true)?;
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
    let file = drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io))?;
    let col = file.column(2, &io)?;

    // Load column metadata first so only decoder state differs between reads.
    drive(
        &scheduler,
        &driver,
        col.execute(&RowSet::from_range(0..2048), &[FieldMask::All], &mut io),
    )?;
    let root = Pages::root(&scheduler).ok_or_else(|| vortex_err!("missing decoder cache"))?;
    let cache = &root.0;
    assert_eq!(cache.capacity_bytes(), Some(capacity));
    let cold = immediate(cache.stats())?;
    assert!(cold.size_bytes > 0);
    assert!(budget.resident_bytes() >= cold.size_bytes);
    let rows = RowSet::from_range(2048..4096);
    let before = driver.total_gets();
    let warm = drive(
        &scheduler,
        &driver,
        col.execute(&rows, &[FieldMask::All], &mut io),
    )?;
    assert_eq!(warm.len(), 2048);
    let warm_gets = driver.total_gets() - before;
    let stats = immediate(cache.stats())?;
    assert!(stats.hits > cold.hits);

    // Reopening the same path must not hit entries for a prior schema mapping.
    let reopened = drive(&scheduler, &driver, LanceFormat.open_file(&spec, &mut io))?;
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
        )?;
        let first = values.execute_scalar(0, &mut ctx)?;
        assert_eq!(
            first.as_utf8().value().map(|v| v.as_str()),
            Some(expected.as_str())
        );
        assert_eq!(immediate(cache.stats())?.hits, stats.hits);
    }
    assert!(immediate(cache.stats())?.misses > stats.misses);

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
    )?;
    assert_eq!(uncached.len(), warm.len());
    assert!(driver.total_gets() > warm_gets);
    assert_eq!(immediate(cache.stats())?.hits, stats.hits);
    Ok(())
}
