// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Drives a sans-IO V3 scan (`scandal`) for DuckDB on DuckDB's own `FileSystem` and
//! async task pool, reusing the crate's [`ArrayExporter`](crate::exporter::ArrayExporter),
//! [`ConversionCache`](crate::exporter::ConversionCache), filter/aggregate pushdown, and
//! multi-file locking.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::native_io::{DuckDbIo, Polled, RegisteredObject, Waiting};
use scandal::operator::scan::{AccumulatorSet, Scan, ScanLease};
use scandal_duckdb_adapter::extension::scan_v3::ScandalWorker as Worker;
pub(crate) use scandal_duckdb_adapter::extension::scan_v3::is_remote_path;
#[cfg(test)]
use scandal_duckdb_adapter::extension::scan_v3::{
    ScandalTableScan, default_io_limits, default_segment_budget,
};
use vortex::array::{ArrayRef, ExecutionCtx};
use vortex::error::VortexResult;

pub struct ScandalWorker {
    worker: Worker,
    worker_start_permit: Option<WorkerStartPermit>,
}

impl ScandalWorker {
    pub(crate) fn take_accumulators(&mut self) -> VortexResult<AccumulatorSet> {
        self.worker.take_accumulators()
    }
}

/// Only the interval between admission and first poll counts against
/// unclaimed units. The worker registration itself owns the live worker cap.
struct WorkerStartPermit(Arc<AtomicUsize>);

impl WorkerStartPermit {
    fn reserve(pending: &Arc<AtomicUsize>, available: usize) -> Option<Self> {
        pending
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < available).then_some(n + 1)
            })
            .ok()?;
        Some(Self(Arc::clone(pending)))
    }
}

impl Drop for WorkerStartPermit {
    fn drop(&mut self) {
        let previous = self.0.fetch_sub(1, Ordering::AcqRel);
        debug_assert_ne!(previous, 0);
    }
}

/// One file's V3 scan, shared cooperatively across DuckDB worker threads scanning the file and
/// reading through the request's [`DuckDbIo`] (`FileSystem` + DuckDB async tasks).
pub struct ScandalFileScan {
    resume_lease: ScanLease,
    io: DuckDbIo,
    _registered_object: Option<RegisteredObject>,
    total_rows: u64,
    rows_emitted: AtomicU64,
    initial_unit_hint: usize,
    max_workers: usize,
    workers_awaiting_first_poll: Arc<AtomicUsize>,
    use_live_work_count: AtomicBool,
}

impl ScandalFileScan {
    /// DuckDB asks for worker admission before the first poll. The scan
    /// supplies an initial estimate and reports actual ready work thereafter.
    pub fn new(
        scan: Scan,
        io: DuckDbIo,
        registered_object: Option<RegisteredObject>,
        total_rows: u64,
    ) -> Self {
        let initial_unit_hint = scan.initial_work_units_hint();
        let max_workers = scan.expected_workers();
        Self {
            resume_lease: Arc::new(scan).acquire_lease(),
            io,
            _registered_object: registered_object,
            total_rows,
            rows_emitted: AtomicU64::new(0),
            initial_unit_hint,
            max_workers,
            workers_awaiting_first_poll: Arc::new(AtomicUsize::new(0)),
            use_live_work_count: AtomicBool::new(false),
        }
    }

    /// Admit workers against the estimate during discovery, then against
    /// available work less claims that have not yet reached their first poll.
    pub fn try_join_worker(&self) -> Option<ScandalWorker> {
        let scan = self.resume_lease.scan();
        if self.total_rows == 0 || scan.shared_work_exhausted() {
            return None;
        }
        if scan.unclaimed_work() > 1 {
            self.use_live_work_count.store(true, Ordering::Release);
        }

        let expanded = self.use_live_work_count.load(Ordering::Acquire);
        let worker_cap = if expanded {
            self.max_workers
        } else {
            self.initial_unit_hint.min(self.max_workers)
        };

        let available = if expanded {
            scan.unclaimed_work()
        } else {
            worker_cap
        };
        let worker_start_permit =
            WorkerStartPermit::reserve(&self.workers_awaiting_first_poll, available)?;
        Some(ScandalWorker {
            worker: Worker::new(
                scan.try_worker(worker_cap)?,
                ExecutionCtx::new(scan.session().clone()),
            ),
            worker_start_permit: Some(worker_start_permit),
        })
    }

    /// Approximate progress percentage for DuckDB's progress bar.
    pub fn progress(&self) -> f64 {
        if self.total_rows == 0 || self.resume_lease.scan().is_drained().unwrap_or(false) {
            return 100.0;
        }
        let emitted = self
            .rows_emitted
            .load(Ordering::Relaxed)
            .min(self.total_rows);
        (100.0 * (emitted as f64) / (self.total_rows as f64)).min(99.99)
    }

    /// Steps `handle`'s worker synchronously until it produces the next Vortex [`ArrayRef`] batch,
    /// finishes, errors, or blocks on DuckDB async I/O tasks / task parking.
    pub fn next_array(
        &self,
        handle: &mut ScandalWorker,
        waiting: Waiting<'_>,
    ) -> Polled<VortexResult<ArrayRef>> {
        let polled = handle.worker.next_array(&self.io, waiting);
        handle.worker_start_permit = None;
        match &polled {
            Polled::Ready(Some(Ok(array))) => {
                self.use_live_work_count.store(true, Ordering::Release);
                self.rows_emitted
                    .fetch_add(array.len() as u64, Ordering::Relaxed);
            }
            Polled::Ready(None | Some(Err(_))) | Polled::Blocked(_) => {}
        }
        polled
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::fs::File;
    use std::io::Read as _;
    use std::io::Seek as _;
    use std::io::SeekFrom;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::thread;

    use scandal::format::ScanHints;
    use scandal::io::ByteRead;
    use scandal::io::IoLimits;
    use scandal::io::IoScheduler;
    use scandal::io::ObjectSpec;
    use scandal::io::PhysicalReadResult;
    use scandal::operator::scan::Scan;
    use scandal::operator::scan::ScanOrder;
    use scandal::operator::scan::ScanRequest;
    use scandal::operator::scan::ScanWorkerProgress;
    use scandal::plan::Emit;
    use scandal::plan::Plan;
    use scandal::plan::RowIdLeaf;
    use tempfile::NamedTempFile;
    use vortex::array::IntoArray as _;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::array::arrays::StructArray;
    use vortex::error::VortexResult;
    use vortex::expr::BoundExpression;
    use vortex::expr::col;
    use vortex::expr::lit;
    use vortex::expr::lt;
    use vortex::expr::pack;
    use vortex::expr::root;
    use vortex::file::OpenOptionsSessionExt as _;
    use vortex::file::VortexFile;
    use vortex::file::WriteOptionsSessionExt as _;
    use vortex::io::runtime::BlockingRuntime as _;

    use super::ScandalFileScan;
    use super::ScandalTableScan;
    use super::default_io_limits;
    use super::default_segment_budget;
    use super::is_remote_path;
    use crate::RUNTIME;
    use crate::SESSION;
    use crate::file_reader::bind_reader_scan;
    use crate::formats::ScandalFormat;
    use crate::formats::vortex_file_node;
    use crate::native_io::DuckDbIo;
    use crate::native_io::IoWait;
    use crate::native_io::ObjectReader;
    use crate::native_io::ParkableTask;
    use crate::native_io::Polled;
    use crate::native_io::RegisteredObject;
    use crate::native_io::Rescheduler;
    use crate::native_io::Waiting;
    use crate::native_io::read_with;
    use crate::scan_request::FileRows;
    use crate::table_function::optimize_and_bind;
    use scandal::format::Directory;

    struct LocalFileReader;

    impl ObjectReader for LocalFileReader {
        fn read(
            &self,
            _object_id: scandal::io::ObjectId,
            identity: &scandal::io::ObjectIdentity,
            read: ByteRead,
        ) -> VortexResult<PhysicalReadResult> {
            let location = identity.location.as_ref();
            read_with(
                &SESSION,
                read,
                || Ok(fs::metadata(location)?.len()),
                |buf, offset| {
                    let mut file = File::open(location)?;
                    file.seek(SeekFrom::Start(offset))?;
                    file.read_exact(buf)?;
                    Ok(())
                },
            )
        }
    }

    fn write_test_file(rows: i64) -> (NamedTempFile, VortexFile) {
        let tmp = NamedTempFile::with_suffix(".vortex").unwrap();
        let path = tmp.path().to_path_buf();
        let opened = RUNTIME.block_on(async {
            let struct_array = StructArray::try_from_iter([
                ("a", (0..rows).collect::<PrimitiveArray>().into_array()),
                (
                    "b",
                    (0..rows)
                        .map(|i| (i * 37) % 1000)
                        .collect::<PrimitiveArray>()
                        .into_array(),
                ),
            ])
            .unwrap();
            let mut out = async_fs::File::create(&path).await.unwrap();
            SESSION
                .write_options()
                .write(&mut out, struct_array.into_array().to_array_stream())
                .await
                .unwrap();
            SESSION.open_options().open_path(&path).await.unwrap()
        });
        (tmp, opened)
    }

    fn test_duckdb_io(max_threads: usize) -> DuckDbIo {
        let scheduler = Arc::new(IoScheduler::new(
            default_io_limits(false),
            Some(default_segment_budget(max_threads)),
        ));
        DuckDbIo::new(scheduler, Arc::new(LocalFileReader))
    }

    /// A request projecting `projection` of the rows `filter` keeps, scanned by `workers`.
    fn request(
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        workers: usize,
    ) -> ScanRequest {
        ScanRequest::new_with_session(filter, Emit::Project(projection), &SESSION).with_hints(
            ScanHints {
                expected_workers: workers,
                ..ScanHints::default()
            },
        )
    }

    struct ParkCounter(Arc<AtomicUsize>);

    impl ParkableTask for ParkCounter {
        fn rescheduler(&self) -> Rescheduler {
            let calls = Arc::clone(&self.0);
            Box::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
            })
        }
    }

    #[test]
    fn retiring_a_parked_worker_withdraws_the_duckdb_task_before_waking_peers() -> VortexResult<()>
    {
        let io = test_duckdb_io(2);
        let root = RowIdLeaf::new(0, 1).into_plan();
        let request = ScanRequest::new(None, Emit::project_all(root.dtype()));
        let scan = Scan::open_with_scheduler(
            root,
            request,
            Arc::clone(io.scheduler()),
            ScanOrder::RowOrdered,
        )?;
        let table = ScandalTableScan::new(scan, Vec::new(), io);
        let mut owner = table.worker();
        let ScanWorkerProgress::Compute(held) = owner.worker_mut().step()? else {
            panic!("expected first morsel")
        };
        // Private compute can leave all queues empty before any output.
        assert!(table.progress() < 100.0);
        let counter = ParkCounter(Arc::default());
        let mut peer = table.worker();
        assert!(matches!(
            table.next_array(&mut peer, Waiting::Park(&counter)),
            Polled::Blocked(IoWait::Parked)
        ));
        drop(peer);
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);

        let mut replacement = table.worker();
        assert!(matches!(
            table.next_array(&mut replacement, Waiting::Park(&counter)),
            Polled::Blocked(IoWait::Parked)
        ));
        owner.worker_mut().complete(held.execute()?)?;
        let ScanWorkerProgress::Batch(batch) = owner.worker_mut().step()? else {
            panic!("completed work must publish its private batch")
        };
        assert_eq!(batch.len(), 1);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert!(matches!(
            table.next_array(&mut replacement, Waiting::Block),
            Polled::Ready(None)
        ));
        Ok(())
    }

    #[test]
    fn unordered_local_eof_does_not_finish_another_workers_private_batch() -> VortexResult<()> {
        let io = test_duckdb_io(2);
        let root = RowIdLeaf::new(0, 1).into_plan();
        let request = ScanRequest::new(None, Emit::project_all(root.dtype()));
        let scan = Scan::open_with_scheduler(
            root,
            request,
            Arc::clone(io.scheduler()),
            ScanOrder::Unordered,
        )?;
        let table = ScandalTableScan::new(scan, Vec::new(), io);
        let mut owner = table.worker();
        let ScanWorkerProgress::Compute(held) = owner.worker_mut().step()? else {
            panic!("first morsel")
        };
        let mut peer = table.worker();
        assert!(matches!(
            table.next_array(&mut peer, Waiting::Block),
            Polled::Ready(None)
        ));
        drop(peer);
        assert!(!table.is_drained()?);
        assert!(table.progress() < 100.0);
        owner.worker_mut().complete(held.execute()?)?;
        let ScanWorkerProgress::Batch(batch) = owner.worker_mut().step()? else {
            panic!("completed work must publish its private batch")
        };
        assert_eq!(batch.len(), 1);
        drop(owner);
        assert!(table.is_drained()?);
        assert!((table.progress() - 100.0).abs() < f64::EPSILON);
        Ok(())
    }

    #[test]
    fn test_filtered_single_file_allows_parallel_worker_joins_and_caps_tiny_file() {
        let (_multi_tmp, multi_file) = write_test_file(700_000);
        let multi_path = _multi_tmp.path().to_string_lossy().into_owned();
        let dtype = multi_file.dtype().clone();

        let filter = optimize_and_bind(lt(col("b"), lit(250i64)), &dtype).unwrap();
        let projection =
            optimize_and_bind(pack([("a", col("a"))], dtype.nullability()), &dtype).unwrap();
        let multi_scan = |workers| {
            bind_reader_scan(
                vortex_file_node(
                    &multi_path,
                    multi_file.footer(),
                    &*multi_file.scan_file().segments,
                )
                .unwrap(),
                &multi_path,
                test_duckdb_io(workers),
                request(Some(filter.clone()), projection.clone(), workers),
                FileRows::All,
                workers,
            )
            .unwrap()
        };

        // A wide plan must respect DuckDB's worker limit even before discovery starts.
        {
            let limited = multi_scan(2);
            assert!(limited.initial_unit_hint > 2);
            let first = limited.try_join_worker().unwrap();
            let _second = limited.try_join_worker().unwrap();
            assert!(limited.try_join_worker().is_none());
            drop(first);
            let _replacement = limited
                .try_join_worker()
                .expect("unpolled worker returned its slot");
            assert!(limited.try_join_worker().is_none());
        }

        let v3_scan = multi_scan(4);
        // Simulate DuckDB's `reader_try_initialize_scan` burst under the global lock before
        // thread 0 checks the root zone map.
        let handles: Vec<_> = (0..4)
            .map(|idx| {
                v3_scan.try_join_worker().unwrap_or_else(|| {
                    panic!("worker {idx} should join filtered multi-morsel file")
                })
            })
            .collect();
        assert_eq!(handles.len(), 4);

        let barrier = Barrier::new(handles.len());
        let per_worker_rows: Vec<usize> = thread::scope(|s| {
            handles
                .into_iter()
                .map(|mut handle| {
                    let scan_ref = &v3_scan;
                    let barrier_ref = &barrier;
                    s.spawn(move || {
                        barrier_ref.wait();
                        let mut rows = 0usize;
                        loop {
                            match scan_ref.next_array(&mut handle, Waiting::Block) {
                                Polled::Ready(Some(batch)) => rows += batch.unwrap().len(),
                                Polled::Ready(None) => break,
                                Polled::Blocked(IoWait::Reads(mut tasks)) => {
                                    for task in &mut tasks {
                                        task.execute();
                                    }
                                }
                                Polled::Blocked(IoWait::Parked) => {
                                    unreachable!("Waiting::Block never parks")
                                }
                            }
                        }
                        rows
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect()
        });

        let total_rows: usize = per_worker_rows.iter().sum();
        assert_eq!(total_rows, 175_000);
        let active_workers = per_worker_rows.iter().filter(|&&r| r > 0).count();
        assert!(
            active_workers >= 2,
            "expected cooperative multi-worker execution on filtered file, got {per_worker_rows:?}"
        );
        assert!(v3_scan.try_join_worker().is_none());
        assert!((v3_scan.progress() - 100.0).abs() < f64::EPSILON);

        // A single-morsel tiny file (`1_000` rows) must remain capped at 1 worker.
        let (tiny_tmp, tiny_file) = write_test_file(1_000);
        let tiny_path = tiny_tmp.path().to_string_lossy().into_owned();
        let tiny_v3 = bind_reader_scan(
            vortex_file_node(
                &tiny_path,
                tiny_file.footer(),
                &*tiny_file.scan_file().segments,
            )
            .unwrap(),
            &tiny_path,
            test_duckdb_io(4),
            request(Some(filter), projection, 4),
            FileRows::All,
            4,
        )
        .unwrap();
        let mut w0 = tiny_v3
            .try_join_worker()
            .expect("first worker joins tiny file");
        assert!(
            tiny_v3.try_join_worker().is_none(),
            "tiny single-morsel file must not admit a second worker"
        );
        let mut tiny_rows = 0usize;
        loop {
            match tiny_v3.next_array(&mut w0, Waiting::Block) {
                Polled::Ready(Some(batch)) => tiny_rows += batch.unwrap().len(),
                Polled::Ready(None) => break,
                Polled::Blocked(IoWait::Reads(mut tasks)) => {
                    for task in &mut tasks {
                        task.execute();
                    }
                }
                Polled::Blocked(IoWait::Parked) => unreachable!("Waiting::Block never parks"),
            }
        }
        assert_eq!(tiny_rows, 250);
    }

    #[test]
    fn test_v3_table_scan_progress_monotonic_across_lazy_expansion() {
        let (f0_tmp, f0) = write_test_file(500_000);
        let (f1_tmp, _f1) = write_test_file(500_000);
        let paths: Vec<Arc<str>> = vec![
            Arc::from(f0_tmp.path().to_string_lossy().as_ref()),
            Arc::from(f1_tmp.path().to_string_lossy().as_ref()),
        ];
        let dtype = f0.dtype().clone();
        let projection = optimize_and_bind(root(), &dtype).unwrap();
        let request = request(None, projection, 4);
        let io = test_duckdb_io(4);
        let format = ScandalFormat::Vortex.file_format(&[], false).unwrap();

        let registered: Vec<RegisteredObject> = paths
            .iter()
            .map(|path| io.register_object(ObjectSpec::nvme(path.as_ref(), None)))
            .collect();
        let snapshot = paths
            .iter()
            .fold(Directory::new(dtype.clone()), |directory, path| {
                directory.unopened(ObjectSpec::nvme(path.as_ref(), None), Arc::clone(&format))
            })
            .into_snapshot()
            .unwrap();
        assert_eq!(snapshot.dtype(), &dtype);
        assert!(snapshot.root().row_domain().exact_rows().is_none());
        let table_scan = ScandalTableScan::new(
            snapshot
                .prepare(request, ScanOrder::Unordered)
                .unwrap()
                .builder(Arc::clone(io.scheduler()))
                .with_session(SESSION.clone())
                .start(),
            registered,
            io,
        );

        let mut worker = table_scan.worker();
        let mut prev_progress = table_scan.progress();
        let mut batches = 0usize;
        let mut saw_positive_mid_scan = false;
        loop {
            match table_scan.next_array(&mut worker, Waiting::Block) {
                Polled::Ready(Some(batch)) => {
                    assert!(!batch.unwrap().is_empty());
                    batches += 1;
                    let p = table_scan.progress();
                    assert!(
                        p >= prev_progress,
                        "progress regressed from {prev_progress} to {p} at batch {batches}"
                    );
                    if p > 0.0 && p < 100.0 {
                        saw_positive_mid_scan = true;
                    }
                    prev_progress = p;
                }
                Polled::Ready(None) => break,
                Polled::Blocked(IoWait::Reads(mut tasks)) => {
                    for task in &mut tasks {
                        task.execute();
                    }
                }
                Polled::Blocked(IoWait::Parked) => unreachable!("Waiting::Block never parks"),
            }
        }
        assert!(
            batches >= 6,
            "expected multi-morsel expansion across lazy files"
        );
        assert!(
            saw_positive_mid_scan,
            "progress must advance above 0% after lazy files expand into Plan::Concat"
        );
        drop(worker);
        assert!((table_scan.progress() - 100.0).abs() < f64::EPSILON);
        assert!(snapshot.root().row_domain().exact_rows().is_none());
    }

    #[test]
    fn test_remote_io_limits_and_thread_scaled_budget() {
        for remote in [
            "s3://bucket/part-0.vortex",
            "gs://bucket/part-0.vortex",
            "http://example.com/a.vortex",
            "https://example.com/a.vortex",
            "az://container/a.vortex",
            "abfs://container/a.vortex",
        ] {
            assert!(is_remote_path(remote), "{remote} should be remote");
            assert_eq!(
                default_io_limits(is_remote_path(remote)).concurrency,
                IoLimits::object_storage().concurrency
            );
        }
        for local in [
            "/tmp/part-0.vortex",
            "relative/part-0.vortex",
            "file:///tmp/part-0.vortex",
        ] {
            assert!(!is_remote_path(local), "{local} should be local");
            assert_eq!(
                default_io_limits(is_remote_path(local)).concurrency,
                IoLimits::nvme().concurrency
            );
        }

        assert_eq!(
            default_segment_budget(1).capacity_bytes(),
            128 * 1024 * 1024
        );
        assert_eq!(
            default_segment_budget(4).capacity_bytes(),
            128 * 1024 * 1024
        );
        assert_eq!(
            default_segment_budget(8).capacity_bytes(),
            256 * 1024 * 1024
        );
        assert_eq!(
            default_segment_budget(16).capacity_bytes(),
            512 * 1024 * 1024
        );
    }

    #[test]
    fn test_v3_file_scan_unregisters_object_on_drop_and_lifts_lazy_worker_cap() {
        let (tmp, file) = write_test_file(700_000);
        let path = tmp.path().to_string_lossy().into_owned();
        let dtype = file.dtype().clone();
        let projection = optimize_and_bind(root(), &dtype).unwrap();
        let request = request(None, projection, 4);

        // 1. Dropping `ScandalFileScan` must unregister its `ObjectId` from the shared `IoScheduler`.
        let io = test_duckdb_io(4);
        let v3_scan = bind_reader_scan(
            vortex_file_node(&path, file.footer(), &*file.scan_file().segments).unwrap(),
            &path,
            io.clone(),
            request.clone(),
            FileRows::All,
            4,
        )
        .unwrap();
        let obj_id = v3_scan
            ._registered_object
            .as_ref()
            .expect("registered object")
            .id();
        drop(v3_scan);
        assert!(
            !io.scheduler().unregister(obj_id),
            "ScandalFileScan::drop should have already unregistered its ObjectId"
        );

        // 2. A `Plan::Lazy` file starts at `initial_unit_hint == 1` before expansion, then lifts
        //    the worker cap to `max_workers` once expansion reveals multiple chunks.
        let lazy_io = test_duckdb_io(4);
        let registered = lazy_io.register_object(ObjectSpec::nvme(path.as_str(), None));
        let lazy_node =
            vortex_file_node(&path, file.footer(), &*file.scan_file().segments).unwrap();
        let lazy_plan = Arc::new(Plan::Lazy(lazy_node));
        assert!(lazy_plan.has_lazy_nodes());
        let scan = Arc::new(
            Scan::builder_with_scheduler(
                lazy_plan,
                request,
                Arc::clone(lazy_io.scheduler()),
                ScanOrder::Unordered,
            )
            .unwrap()
            .with_session(SESSION.clone())
            .with_expected_workers(4)
            .start(),
        );
        let lazy_v3 = ScandalFileScan {
            resume_lease: scan.acquire_lease(),
            io: lazy_io,
            _registered_object: Some(registered),
            total_rows: 700_000,
            rows_emitted: AtomicU64::new(0),
            initial_unit_hint: 1,
            max_workers: 4,
            workers_awaiting_first_poll: Arc::new(AtomicUsize::new(0)),
            use_live_work_count: AtomicBool::new(false),
        };

        let mut w0 = lazy_v3
            .try_join_worker()
            .expect("first worker joins unexpanded lazy plan");
        assert!(
            lazy_v3.try_join_worker().is_none(),
            "peer threads stay gated at 1 until Plan::Lazy expands"
        );

        // Step w0 once to expand `Plan::Lazy` into a multi-chunk `Plan::Concat`.
        match lazy_v3.next_array(&mut w0, Waiting::Block) {
            Polled::Blocked(IoWait::Reads(mut tasks)) => {
                for task in &mut tasks {
                    task.execute();
                }
            }
            Polled::Ready(Some(Ok(_))) | Polled::Ready(None) => {}
            Polled::Ready(Some(Err(err))) => panic!("unexpected error: {err}"),
            Polled::Blocked(IoWait::Parked) => unreachable!("Waiting::Block never parks"),
        }

        let w1 = lazy_v3.try_join_worker();
        assert!(
            w1.is_some(),
            "worker cap must lift after Plan::Lazy expands to > 1 work units"
        );
    }
}
