// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Drives a sans-IO V3 scan (`scandal`) for DuckDB on DuckDB's own `FileSystem` and
//! async task pool, reusing upstream `vortex-duckdb`'s [`ArrayExporter`](crate::exporter::ArrayExporter),
//! [`ConversionCache`](crate::exporter::ConversionCache), filter/aggregate pushdown, and
//! multi-file locking.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use scandal::budget::SegmentBudget;
use scandal::io::IoLimits;
use scandal::io::ObjectSpec;
use scandal::plan::Plan;
use scandal::scan::OrderMode;
use scandal::scan::Scan;
use scandal::scan::ScanAggState;
use scandal::scan::Worker;
use scandal_vortex::SelectionDeletes;
use scandal_vortex::VortexFileZoneSource;
use scandal_vortex::VortexLazyTableFile;
use scandal_vortex::VortexQueryPlan;
use scandal_vortex::VortexSharedState;
use scandal_vortex::selection_to_deletes;
use vortex::array::ArrayRef;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::file::Footer;
use vortex::file::VortexFile;
use vortex::file::multi::MultiFileSession;
use vortex::layout::segments::SegmentSource;
use vortex::scan::selection::Selection;
use vortex::session::SessionExt as _;
use vortex_utils::aliases::dash_map::DashMap;

use crate::SESSION;
use crate::native_io::DuckDbIo;
use crate::native_io::Polled;
use crate::native_io::RegisteredObject;
use crate::native_io::Waiting;
use crate::native_io::WorkerWaitState;

/// A joined V3 worker handle that releases its one-shot pending-claimer token on first step or
/// drop so extra DuckDB threads stop joining as soon as all frontier units are covered.
pub struct V3WorkerHandle {
    worker: Worker,
    wait_state: WorkerWaitState,
    pending_claim: Option<Arc<AtomicUsize>>,
}

/// A per-thread worker handle for [`V3TableScan`] with reusable waker state.
pub(crate) struct V3TableWorker {
    worker: Worker,
    wait_state: WorkerWaitState,
}

impl V3WorkerHandle {
    fn mark_claimed(&mut self) {
        if let Some(pending) = self.pending_claim.take() {
            pending.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Takes this worker's accumulated `Emit::Aggregate` state when the scan finishes.
    pub(crate) fn take_agg_state(&mut self) -> ScanAggState {
        self.worker.take_agg_state()
    }
}

impl Drop for V3WorkerHandle {
    fn drop(&mut self) {
        self.mark_claimed();
    }
}

/// Minimum default per-query segment memory budget (`128 MiB`).
const MIN_DEFAULT_SEGMENT_BUDGET_BYTES: usize = 128 * 1024 * 1024;

/// Per-thread segment memory budget scaling (`32 MiB` per DuckDB worker thread).
const PER_THREAD_SEGMENT_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// Returns `true` when `path` addresses a remote object store or HTTP endpoint (`s3://`, `gs://`,
/// `http://`, `https://`, `az://`, `abfs://`, etc.) rather than a local filesystem path.
pub(crate) fn is_remote_path(path: &str) -> bool {
    match path.split_once("://") {
        Some((scheme, _)) => !scheme.eq_ignore_ascii_case("file"),
        None => false,
    }
}

/// Default per-query [`SegmentBudget`] capacity scaled with DuckDB's configured `max_threads`.
pub(crate) fn default_segment_budget(max_threads: usize) -> SegmentBudget {
    let bytes = MIN_DEFAULT_SEGMENT_BUDGET_BYTES
        .max(max_threads.saturating_mul(PER_THREAD_SEGMENT_BUDGET_BYTES));
    SegmentBudget::new(bytes)
}

/// Default [`IoLimits`] for local NVMe vs remote object storage when unset on `SESSION`.
pub(crate) fn default_io_limits(is_remote: bool) -> IoLimits {
    if is_remote {
        IoLimits::object_storage()
    } else {
        IoLimits::nvme()
    }
}

/// Upper-bound parallel work-unit count of `plan`, inspecting through root `Plan::Indexed` and
/// `Plan::Deleted` wrappers so zone-pruned scans do not appear single-unit before scouting.
fn plan_unit_hint(plan: &Plan) -> usize {
    match plan {
        Plan::Sequence(seq) => seq.len(),
        Plan::Concat { children, .. } => children.len(),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_unit_hint(data),
        Plan::Lazy(_) => 1,
        Plan::Struct { .. }
        | Plan::List { .. }
        | Plan::Dict { .. }
        | Plan::Nested(_)
        | Plan::Leaf(_) => usize::from(plan.row_count() > 0),
    }
}

/// Returns `true` when `plan` contains a root or wrapped `Plan::Lazy` node whose final work-unit
/// count is only discovered after expansion.
fn contains_lazy(plan: &Plan) -> bool {
    match plan {
        Plan::Lazy(_) => true,
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => contains_lazy(data),
        Plan::Concat { children, .. } => children.iter().any(|child| contains_lazy(child)),
        Plan::Sequence(_)
        | Plan::Struct { .. }
        | Plan::List { .. }
        | Plan::Dict { .. }
        | Plan::Nested(_)
        | Plan::Leaf(_) => false,
    }
}

/// Returns `true` when `Scan::open_with_scheduler` places `plan` directly into a `ConcatRun`
/// without an initial root `Scout`.
fn starts_expanded_on_frontier(plan: &Plan) -> bool {
    match plan {
        Plan::Sequence(seq) => seq.len() > 1,
        Plan::Concat { children, .. } => children.len() > 1,
        _ => false,
    }
}

/// One file's V3 scan, shared cooperatively across DuckDB worker threads scanning the file and
/// reading through the query's [`DuckDbIo`] (`FileSystem` + DuckDB async tasks).
pub(crate) struct V3FileScan {
    scan: Arc<Scan>,
    io: DuckDbIo,
    _registered_object: Option<RegisteredObject>,
    total_rows: u64,
    rows_emitted: AtomicU64,
    initial_unit_hint: usize,
    max_workers: usize,
    has_lazy: bool,
    joined_workers: AtomicUsize,
    pending_claimers: Arc<AtomicUsize>,
    scout_expanded: AtomicBool,
    exhausted: AtomicBool,
}

impl Drop for V3FileScan {
    fn drop(&mut self) {
        self.scan.cancel();
    }
}

impl V3FileScan {
    /// Lowers `file` into a `scandal` [`Scan`] over `row_range` and `selection`,
    /// reusing the query-wide compiled `query_plan` and registering reads on `io`.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        file: &VortexFile,
        path: &str,
        segment_source: Arc<dyn SegmentSource>,
        io: DuckDbIo,
        query_plan: &VortexQueryPlan,
        row_range: Option<Range<u64>>,
        selection: &Selection,
        max_threads: usize,
    ) -> VortexResult<Self> {
        let file_rows = file.row_count();
        let active_range = row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        let total_rows = active_range.end.saturating_sub(active_range.start);

        let selection_deletes = selection_to_deletes(selection, &active_range);
        if matches!(selection_deletes, SelectionDeletes::Empty) {
            let empty_plan = Arc::new(Plan::Concat {
                children: Vec::new(),
                row_count: 0,
                dtype: file.dtype().clone(),
            });
            let scan = Arc::new(
                Scan::open_with_scheduler(
                    empty_plan,
                    Arc::clone(query_plan.blueprint()),
                    Arc::clone(io.scheduler()),
                    OrderMode::Unordered,
                )
                .with_session(SESSION.clone())
                .with_expected_workers(1),
            );
            return Ok(Self {
                scan,
                io,
                _registered_object: None,
                total_rows: 0,
                rows_emitted: AtomicU64::new(0),
                initial_unit_hint: 0,
                max_workers: 1,
                has_lazy: false,
                joined_workers: AtomicUsize::new(0),
                pending_claimers: Arc::new(AtomicUsize::new(0)),
                scout_expanded: AtomicBool::new(true),
                exhausted: AtomicBool::new(true),
            });
        }

        let spec = if is_remote_path(path) {
            ObjectSpec::object_storage(path, None)
        } else {
            ObjectSpec::nvme(path, None)
        };
        let registered_object = io.register_object(spec);
        let object_id = registered_object.id();

        let shared_state = Arc::new(VortexSharedState::new().with_defer_canonical(true));
        let canonical_slots = Arc::clone(shared_state.canonical_slots());
        let row_idx_offset = active_range.start;
        let is_full_file = active_range.start == 0
            && active_range.end == file_rows
            && selection_deletes.is_keep_all();
        let mut plan = query_plan.lower_file_with_selection(
            file,
            &SESSION,
            segment_source,
            object_id,
            Some(active_range),
            selection_deletes,
            shared_state,
        )?;
        if is_full_file
            && query_plan.blueprint().is_aggregate()
            && file.footer().statistics().is_some()
        {
            plan = Arc::new(Plan::Indexed {
                data: plan,
                evidence: Arc::new(VortexFileZoneSource::new(
                    file_rows,
                    file.footer().statistics().cloned().map(Arc::new),
                    file.dtype().clone(),
                )),
            });
        }

        let has_lazy = contains_lazy(&plan);
        let max_workers = max_threads.max(1);
        let initial_unit_hint = if total_rows == 0 {
            0
        } else {
            plan_unit_hint(&plan).max(1)
        };
        let expected_workers = if has_lazy {
            max_workers
        } else {
            initial_unit_hint.min(max_workers).max(1)
        };
        let scout_expanded =
            !has_lazy && (starts_expanded_on_frontier(&plan) || initial_unit_hint <= 1);

        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                Arc::clone(query_plan.blueprint()),
                Arc::clone(io.scheduler()),
                OrderMode::Unordered,
            )
            .with_session(SESSION.clone())
            .with_canonical_slots(canonical_slots)
            .with_row_idx_offset(row_idx_offset)
            .with_expected_workers(expected_workers),
        );
        Ok(Self {
            scan,
            io,
            _registered_object: Some(registered_object),
            total_rows,
            rows_emitted: AtomicU64::new(0),
            initial_unit_hint,
            max_workers,
            has_lazy,
            joined_workers: AtomicUsize::new(0),
            pending_claimers: Arc::new(AtomicUsize::new(0)),
            scout_expanded: AtomicBool::new(scout_expanded),
            exhausted: AtomicBool::new(total_rows == 0),
        })
    }

    /// Joins a new work-stealing worker to this file while work remains.
    ///
    /// When a filter or aggregate wraps the file's multi-chunk plan in `Plan::Indexed` or
    /// `Plan::Deleted`, `Scan::unclaimed_work()` starts at `1` (the unexpanded root scout) and
    /// drops to `0` while Thread 0 reads zone maps. Peer DuckDB threads up to `initial_unit_hint`
    /// are allowed to join while `!scan.is_exhausted()` so `reader_try_initialize_scan` never
    /// prematurely retires the file; single-morsel non-lazy files (`initial_unit_hint == 1`)
    /// remain capped at 1 worker, while `Plan::Lazy` plans lift their cap to `max_workers` as soon
    /// as expansion exposes more than 1 unclaimed work unit. Once expanded, extra threads stop
    /// joining as soon as `pending_claimers` covers `unclaimed_work()`.
    pub(crate) fn try_join_worker(&self) -> Option<V3WorkerHandle> {
        if self.exhausted.load(Ordering::Acquire) {
            return None;
        }
        if self.scan.is_exhausted() {
            self.exhausted.store(true, Ordering::Release);
            return None;
        }
        if self.scan.unclaimed_work() > 1 {
            self.scout_expanded.store(true, Ordering::Release);
        }

        let expanded = self.scout_expanded.load(Ordering::Acquire);
        let worker_cap = if self.has_lazy && expanded {
            self.max_workers.max(self.initial_unit_hint)
        } else {
            self.initial_unit_hint
        };

        let mut joined = self.joined_workers.load(Ordering::Acquire);
        loop {
            if joined >= worker_cap {
                return None;
            }
            if expanded {
                let pending = self.pending_claimers.load(Ordering::Acquire);
                let unclaimed = self.scan.unclaimed_work();
                if unclaimed <= pending {
                    if !self.scan.has_unclaimed_work() {
                        self.exhausted.store(true, Ordering::Release);
                    }
                    return None;
                }
            }
            match self.joined_workers.compare_exchange_weak(
                joined,
                joined + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(cur) => joined = cur,
            }
        }

        self.pending_claimers.fetch_add(1, Ordering::AcqRel);
        if expanded {
            let pending = self.pending_claimers.load(Ordering::Acquire);
            let unclaimed = self.scan.unclaimed_work();
            if unclaimed < pending {
                self.pending_claimers.fetch_sub(1, Ordering::AcqRel);
                self.joined_workers.fetch_sub(1, Ordering::AcqRel);
                if !self.scan.has_unclaimed_work() {
                    self.exhausted.store(true, Ordering::Release);
                }
                return None;
            }
        }

        Some(V3WorkerHandle {
            worker: self.scan.worker(),
            wait_state: WorkerWaitState::default(),
            pending_claim: Some(Arc::clone(&self.pending_claimers)),
        })
    }

    /// Approximate progress percentage for DuckDB's progress bar.
    pub(crate) fn progress(&self) -> f64 {
        if self.total_rows == 0 || self.exhausted.load(Ordering::Relaxed) {
            return 100.0;
        }
        let emitted = self
            .rows_emitted
            .load(Ordering::Relaxed)
            .min(self.total_rows);
        100.0 * (emitted as f64) / (self.total_rows as f64)
    }

    /// Steps `handle`'s worker synchronously until it produces the next Vortex [`ArrayRef`] batch,
    /// finishes, errors, or blocks on DuckDB async I/O tasks / task parking.
    pub(crate) fn next_array(
        &self,
        handle: &mut V3WorkerHandle,
        waiting: Waiting<'_>,
    ) -> Polled<VortexResult<ArrayRef>> {
        let polled = self
            .io
            .step_worker(&mut handle.worker, &mut handle.wait_state, waiting);
        handle.mark_claimed();
        match &polled {
            Polled::Ready(Some(Ok(array))) => {
                self.scout_expanded.store(true, Ordering::Release);
                self.rows_emitted
                    .fetch_add(array.len() as u64, Ordering::Relaxed);
            }
            Polled::Ready(None) => {
                self.exhausted.store(true, Ordering::Release);
            }
            Polled::Ready(Some(Err(_))) | Polled::Blocked(_) => {}
        }
        polled
    }
}

/// One multi-file table scan backed by a single `scandal` [`Scan`] over `Plan::Concat` of
/// lazy [`VortexLazyTableFile`] nodes, reading footers and segments through DuckDB's [`DuckDbIo`].
pub(crate) struct V3TableScan {
    scan: Arc<Scan>,
    io: DuckDbIo,
    _registered_objects: Vec<RegisteredObject>,
    initial_units: usize,
    peak_units: AtomicUsize,
    completed_batches: AtomicUsize,
    max_progress_bps: AtomicUsize,
}

impl Drop for V3TableScan {
    fn drop(&mut self) {
        self.scan.cancel();
    }
}

impl V3TableScan {
    /// Opens a single cross-file Scan v3 over `paths` sharing `dtype`, `query_plan`, and `io`.
    ///
    /// No uncached file is opened here; workers claim lazy file nodes and read their footers on
    /// demand through `io` (DuckDB's `FileSystem` + async tasks).
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn open(
        paths: &[Arc<str>],
        dtype: DType,
        io: DuckDbIo,
        query_plan: Arc<VortexQueryPlan>,
        row_range: Option<Range<u64>>,
        selection: &Selection,
        footer_cache: &Arc<DashMap<Arc<str>, Footer>>,
        expected_workers: usize,
    ) -> Self {
        let multi_file = SESSION.get_opt::<MultiFileSession>();
        let mut lazy_files = Vec::with_capacity(paths.len());
        let mut registered_objects = Vec::with_capacity(paths.len());
        for path in paths {
            let spec = if is_remote_path(path) {
                ObjectSpec::object_storage(path.as_ref(), None)
            } else {
                ObjectSpec::nvme(path.as_ref(), None)
            };
            let registered = io.register_object(spec);
            let object_id = registered.id();
            registered_objects.push(registered);
            let cached_footer = footer_cache
                .get(path)
                .map(|entry| entry.value().clone())
                .or_else(|| {
                    multi_file
                        .as_ref()
                        .and_then(|mf| mf.get_footer(path.as_ref()))
                });
            let mut lazy = VortexLazyTableFile::new(
                object_id,
                dtype.clone(),
                SESSION.clone(),
                Arc::clone(&query_plan),
            )
            .with_row_filter(row_range.clone(), selection.clone());
            if let Some(footer) = cached_footer {
                lazy = lazy.with_cached_footer(footer);
            } else {
                let cache = Arc::clone(footer_cache);
                let key = Arc::clone(path);
                lazy = lazy.with_on_footer(Arc::new(move |footer| {
                    cache.insert(Arc::clone(&key), footer.clone());
                }));
            }
            lazy_files.push(Arc::new(lazy));
        }

        let initial_units = lazy_files.len().max(1);
        let plan = VortexQueryPlan::build_table_plan(lazy_files, dtype);
        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                Arc::clone(query_plan.blueprint()),
                Arc::clone(io.scheduler()),
                OrderMode::Unordered,
            )
            .with_session(SESSION.clone())
            .with_expected_workers(expected_workers.max(1)),
        );
        Self {
            scan,
            io,
            _registered_objects: registered_objects,
            initial_units,
            peak_units: AtomicUsize::new(initial_units),
            completed_batches: AtomicUsize::new(0),
            max_progress_bps: AtomicUsize::new(0),
        }
    }

    /// Creates a new work-stealing [`V3TableWorker`] attached to this table-wide scan.
    pub(crate) fn worker(&self) -> V3TableWorker {
        V3TableWorker {
            worker: self.scan.worker(),
            wait_state: WorkerWaitState::default(),
        }
    }

    /// Steps `worker` synchronously until it yields the next Vortex [`ArrayRef`] batch, finishes,
    /// errors, or blocks on DuckDB async I/O tasks / task parking.
    pub(crate) fn next_array(
        &self,
        worker: &mut V3TableWorker,
        waiting: Waiting<'_>,
    ) -> Polled<VortexResult<ArrayRef>> {
        let polled = self
            .io
            .step_worker(&mut worker.worker, &mut worker.wait_state, waiting);
        if matches!(polled, Polled::Ready(Some(Ok(_)))) {
            self.completed_batches.fetch_add(1, Ordering::Relaxed);
        }
        polled
    }

    /// Monotonic approximate progress percentage (`0.0..=100.0`) accounting for lazy file
    /// expansion into multi-chunk `Plan::Sequence` runs.
    pub(crate) fn progress(&self) -> f64 {
        if self.scan.is_exhausted() {
            self.max_progress_bps.store(10_000, Ordering::Relaxed);
            return 100.0;
        }
        let remaining = self.scan.unclaimed_work();
        let completed = self.completed_batches.load(Ordering::Relaxed);
        let discovered = completed.saturating_add(remaining).max(self.initial_units);
        let total = self
            .peak_units
            .fetch_max(discovered, Ordering::Relaxed)
            .max(discovered)
            .max(1);
        let claimed = total.saturating_sub(remaining);
        let bps_u128 = ((claimed as u128).saturating_mul(10_000) / (total as u128)).min(9_999);
        let bps = usize::try_from(bps_u128).unwrap_or(9_999);
        let high_water = self
            .max_progress_bps
            .fetch_max(bps, Ordering::Relaxed)
            .max(bps);
        (high_water as f64) / 100.0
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
    use std::thread;

    use scandal::io::ByteRead;
    use scandal::io::IoLimits;
    use scandal::io::IoScheduler;
    use scandal::io::ObjectSpec;
    use scandal::io::ReadResult;
    use scandal::plan::Plan;
    use scandal::scan::OrderMode;
    use scandal::scan::Scan;
    use scandal_vortex::VortexLazyTableFile;
    use scandal_vortex::VortexQueryPlan;
    use tempfile::NamedTempFile;
    use vortex::array::IntoArray as _;
    use vortex::array::arrays::PrimitiveArray;
    use vortex::array::arrays::StructArray;
    use vortex::error::VortexResult;
    use vortex::expr::col;
    use vortex::expr::lit;
    use vortex::expr::lt;
    use vortex::expr::pack;
    use vortex::expr::root;
    use vortex::file::OpenOptionsSessionExt as _;
    use vortex::file::VortexFile;
    use vortex::file::WriteOptionsSessionExt as _;
    use vortex::io::runtime::BlockingRuntime as _;
    use vortex::scan::selection::Selection;
    use vortex_utils::aliases::dash_map::DashMap;

    use super::V3FileScan;
    use super::V3TableScan;
    use super::contains_lazy;
    use super::default_io_limits;
    use super::default_segment_budget;
    use super::is_remote_path;
    use crate::RUNTIME;
    use crate::SESSION;
    use crate::native_io::DuckDbIo;
    use crate::native_io::IoWait;
    use crate::native_io::ObjectReader;
    use crate::native_io::Polled;
    use crate::native_io::Waiting;
    use crate::native_io::read_with;
    use crate::table_function::optimize_and_bind;

    struct LocalFileReader;

    impl ObjectReader for LocalFileReader {
        fn read(&self, location: &str, read: ByteRead) -> VortexResult<ReadResult> {
            read_with(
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

    #[test]
    fn test_filtered_single_file_allows_parallel_worker_joins_and_caps_tiny_file() {
        let (_multi_tmp, multi_file) = write_test_file(700_000);
        let multi_path = _multi_tmp.path().to_string_lossy().into_owned();
        let dtype = multi_file.dtype().clone();

        let filter = optimize_and_bind(lt(col("b"), lit(250i64)), &dtype).unwrap();
        let projection =
            optimize_and_bind(pack([("a", col("a"))], dtype.nullability()), &dtype).unwrap();
        let query_plan = VortexQueryPlan::compile_project_with_session(
            Some(filter),
            projection,
            &dtype,
            &SESSION,
        );

        let scan_file = multi_file.scan_file();
        let v3_scan = V3FileScan::try_new(
            &multi_file,
            &multi_path,
            Arc::clone(&scan_file.segments),
            test_duckdb_io(4),
            &query_plan,
            None,
            &Selection::All,
            4,
        )
        .unwrap();

        // Simulate DuckDB's `reader_try_initialize_scan` burst under the global lock before
        // Thread 0 steps its root `Plan::Indexed` zone-map scout (`unclaimed_work() == 1`).
        let mut handles: Vec<_> = (0..4)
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
                .iter_mut()
                .map(|handle| {
                    let scan_ref = &v3_scan;
                    let barrier_ref = &barrier;
                    s.spawn(move || {
                        barrier_ref.wait();
                        let mut rows = 0usize;
                        loop {
                            match scan_ref.next_array(handle, Waiting::Block) {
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
        let tiny_scan_file = tiny_file.scan_file();
        let tiny_v3 = V3FileScan::try_new(
            &tiny_file,
            &tiny_path,
            Arc::clone(&tiny_scan_file.segments),
            test_duckdb_io(4),
            &query_plan,
            None,
            &Selection::All,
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
        let query_plan = Arc::new(VortexQueryPlan::compile_project_with_session(
            None, projection, &dtype, &SESSION,
        ));
        let footer_cache = Arc::new(DashMap::default());
        let table_scan = V3TableScan::open(
            &paths,
            dtype,
            test_duckdb_io(4),
            query_plan,
            None,
            &Selection::All,
            &footer_cache,
            4,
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
            "progress must advance above 0% after lazy files expand into Plan::Sequence"
        );
        assert!((table_scan.progress() - 100.0).abs() < f64::EPSILON);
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
        let query_plan = Arc::new(VortexQueryPlan::compile_project_with_session(
            None, projection, &dtype, &SESSION,
        ));

        // 1. Dropping `V3FileScan` must unregister its `ObjectId` from the shared `IoScheduler`.
        let io = test_duckdb_io(4);
        let scan_file = file.scan_file();
        let v3_scan = V3FileScan::try_new(
            &file,
            &path,
            Arc::clone(&scan_file.segments),
            io.clone(),
            &query_plan,
            None,
            &Selection::All,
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
            "V3FileScan::drop should have already unregistered its ObjectId"
        );

        // 2. A `Plan::Lazy` file starts at `initial_unit_hint == 1` before expansion, then lifts
        //    the worker cap to `max_workers` once expansion reveals multiple chunks.
        let lazy_io = test_duckdb_io(4);
        let registered = lazy_io.register_object(ObjectSpec::nvme(path.as_str(), None));
        let lazy_node = Arc::new(
            VortexLazyTableFile::new(
                registered.id(),
                dtype.clone(),
                SESSION.clone(),
                Arc::clone(&query_plan),
            )
            .with_cached_footer(file.footer().clone()),
        );
        let lazy_plan = Arc::new(Plan::Lazy(lazy_node));
        assert!(contains_lazy(&lazy_plan));
        let scan = Arc::new(
            Scan::open_with_scheduler(
                lazy_plan,
                Arc::clone(query_plan.blueprint()),
                Arc::clone(lazy_io.scheduler()),
                OrderMode::Unordered,
            )
            .with_session(SESSION.clone())
            .with_expected_workers(4),
        );
        let lazy_v3 = V3FileScan {
            scan,
            io: lazy_io,
            _registered_object: Some(registered),
            total_rows: 700_000,
            rows_emitted: AtomicU64::new(0),
            initial_unit_hint: 1,
            max_workers: 4,
            has_lazy: true,
            joined_workers: AtomicUsize::new(0),
            pending_claimers: Arc::new(AtomicUsize::new(0)),
            scout_expanded: AtomicBool::new(false),
            exhausted: AtomicBool::new(false),
        };

        let mut w0 = lazy_v3
            .try_join_worker()
            .expect("first worker joins unexpanded lazy plan");
        assert!(
            lazy_v3.try_join_worker().is_none(),
            "peer threads stay gated at 1 until Plan::Lazy expands"
        );

        // Step w0 once to expand `Plan::Lazy` into a multi-chunk `Plan::Sequence`.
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
