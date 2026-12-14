// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Vortex DataSource bridge for single-file and multi-file scans.
//! Each shared partition reserves participation before publication.
//! Execution transfers that right to a worker. The shared Tokio pump
//! drives physical reads independently of dormant partitions.

use scandal::sync::WaitQueue;
use std::any::Any;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use vortex_array::ArrayRef;

use async_trait::async_trait;
use futures::{Stream as _, StreamExt as _, TryStreamExt as _, stream};
use scandal::ObjectLatencyProfile;
use scandal::ScanSessionExt;
use scandal::budget::SegmentBudget;
use scandal::host::VortexReadAtDriver;
use scandal::io::{IoScheduler, ObjectId};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanLease, ScanOrder};
use scandal::plan::{Emit, NodeIo, Plan};
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::stats::{Precision, StatsSet};
use vortex_array::stream::{ArrayStreamAdapter, SendableArrayStream};
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{Footer, VortexFile};
use vortex_io::VortexReadAt;
use vortex_scan::selection::Selection;
use vortex_scan::{
    DataSource, DataSourceScan, DataSourceScanRef, Partition, PartitionRef, PartitionStream,
    ScanRequest as VortexScanRequest,
};
use vortex_session::VortexSession;
use vortex_utils::parallelism::get_available_parallelism;

use crate::open_footer_sans_io;
use crate::query_plan::VortexLazyTableFile;
use crate::registry::{DecodedSegmentCache, VortexSharedState};

use scandal_tokio::{ScanArrayStream, SharedIoPump};

/// One file entry inside a [`ScandalDataSource`].
#[derive(Clone)]
pub struct VortexFileEntry {
    /// Human-readable path or URI identifying this file.
    pub location: Arc<str>,
    /// Underlying async random-access reader for the file.
    pub read_at: Arc<dyn VortexReadAt>,
    /// Known byte size of the file, if available.
    pub byte_size: Option<u64>,
    /// Pre-parsed [`Footer`], if already opened (avoids a footer read during scan).
    pub cached_footer: Option<Footer>,
    /// Storage tier of this file. `None` infers it from `read_at` via
    /// [`VortexReadAtDriver::latency_profile_for`]; set it when the reader cannot say, e.g. an
    /// `ObjectStoreReadAt` over `LocalFileSystem` (reports the object-storage preset).
    pub latency_profile: Option<ObjectLatencyProfile>,
}

impl VortexFileEntry {
    /// The explicit [`Self::latency_profile`], else the one inferred from [`Self::read_at`].
    #[must_use]
    pub fn resolved_latency_profile(&self) -> ObjectLatencyProfile {
        self.latency_profile
            .unwrap_or_else(|| VortexReadAtDriver::latency_profile_for(self.read_at.as_ref()))
    }
}

impl fmt::Debug for VortexFileEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileEntry")
            .field("location", &self.location)
            .field("byte_size", &self.byte_size)
            .field("has_cached_footer", &self.cached_footer.is_some())
            .finish_non_exhaustive()
    }
}

/// Single-file or multi-file [`vortex_scan::DataSource`] executed on `scandal`.
///
/// Ordinary unordered partitions share a [`Scan`] over lazy file nodes and steal work
/// across files. Ordered and row-indexed scans use one partition per file.
/// A Vortex row index addresses its own file even when output can interleave.
#[derive(Clone)]
pub struct ScandalDataSource {
    dtype: DType,
    session: VortexSession,
    files: Vec<VortexFileEntry>,
}

impl fmt::Debug for ScandalDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalDataSource")
            .field("dtype", &self.dtype)
            .field("file_count", &self.files.len())
            .finish()
    }
}

impl ScandalDataSource {
    /// Creates a [`ScandalDataSource`] over a single already-opened [`VortexFile`].
    #[must_use]
    pub fn from_file(
        file: &VortexFile,
        read_at: Arc<dyn VortexReadAt>,
        location: impl Into<Arc<str>>,
        byte_size: Option<u64>,
    ) -> Self {
        Self {
            dtype: file.dtype().clone(),
            session: file.session().clone(),
            files: vec![VortexFileEntry {
                location: location.into(),
                read_at,
                byte_size,
                cached_footer: Some(file.footer().clone()),
                latency_profile: None,
            }],
        }
    }

    /// Creates a multi-file [`ScandalDataSource`] over `files` sharing `dtype`.
    pub fn from_files(
        dtype: DType,
        session: VortexSession,
        files: Vec<VortexFileEntry>,
    ) -> VortexResult<Self> {
        if files.is_empty() {
            vortex_bail!("ScandalDataSource requires at least one file");
        }
        Ok(Self {
            dtype,
            session,
            files,
        })
    }

    /// Returns the file entries backing this source.
    #[must_use]
    pub fn files(&self) -> &[VortexFileEntry] {
        &self.files
    }

    /// Bind an explicit batch-producing output, including a nested unnest.
    /// The scan request determines the batch schema for every partition.
    pub fn scan_with_emit(
        &self,
        scan_request: VortexScanRequest,
        emit: Emit,
    ) -> VortexResult<DataSourceScanRef> {
        let bound_filter = scan_request
            .filter
            .as_ref()
            .map(|f| f.bind(&self.dtype)?.optimize_recursive())
            .transpose()?;
        let request = ScanRequest::new_with_session(bound_filter, emit, &self.session);
        let Some(output_dtype) = request.expected_output_dtype() else {
            vortex_bail!("Vortex DataSource requires a batch-producing scan");
        };
        let total_files = self.files.len() as u64;
        let part_range = scan_request
            .partition_range
            .clone()
            .map_or(0..total_files, |r| {
                r.start.min(total_files)..r.end.min(total_files)
            });
        let keep_mask = if matches!(scan_request.partition_selection, Selection::All) {
            None
        } else {
            Some(scan_request.partition_selection.row_mask(&part_range))
        };

        let mut selected_files = Vec::new();
        for (rel_idx, file_idx) in part_range.enumerate() {
            if let Some(mask) = &keep_mask
                && !mask.mask().value(rel_idx)
            {
                continue;
            }
            selected_files.push((file_idx as usize, self.files[file_idx as usize].clone()));
        }

        if selected_files.is_empty() {
            return Ok(Box::new(ScandalDataSourceScan {
                dtype: output_dtype,
                partitions: Vec::new(),
            }));
        }

        let budget = self
            .session
            .scan_budget()
            .unwrap_or_else(|| SegmentBudget::new(64 * 1024 * 1024));
        let limits = self.session.scan_io_limits().unwrap_or_default();
        let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
        let io_driver = Arc::new(VortexReadAtDriver::new());
        // Registration is lazy with respect to I/O. All partitions share
        // the same physical concurrency and memory ceilings.
        let files = selected_files
            .into_iter()
            .map(|(index, entry)| {
                let object_id = io_driver.register_with_profile(
                    &scheduler,
                    entry.location.as_ref(),
                    Arc::clone(&entry.read_at),
                    entry.byte_size,
                    entry.resolved_latency_profile(),
                );
                (index, entry, object_id)
            })
            .collect::<Vec<_>>();
        let io_poller = SharedIoPump::new(Arc::clone(&scheduler), io_driver);
        if !scan_request.ordered && !request.emit().depends_on_row_idx() {
            let shared_decoded_cache = Arc::new(DecodedSegmentCache::new());
            let mut lazy_files = Vec::with_capacity(files.len());
            for (_, entry, object_id) in files {
                let mut lazy =
                    VortexLazyTableFile::new(object_id, self.dtype.clone(), self.session.clone())
                        .with_decoded_cache(Arc::clone(&shared_decoded_cache))
                        .with_known_file_size(entry.byte_size)
                        .with_row_filter(
                            scan_request.row_range.clone(),
                            scan_request.selection.clone(),
                        );
                if let Some(footer) = &entry.cached_footer {
                    lazy = lazy.with_cached_footer(footer.clone());
                }
                lazy_files.push(Arc::new(lazy));
            }
            let default_parts = get_available_parallelism().unwrap_or(1).max(1);
            let worker_count = scan_request
                .split_concurrency
                .map_or(default_parts, |n| n.get())
                .min(default_parts)
                .max(1);
            let plan = VortexLazyTableFile::build_table_plan(lazy_files, self.dtype.clone());
            let mut builder =
                Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::Unordered)?
                    .with_session(self.session.clone())
                    .with_expected_workers(worker_count);
            if let Some(limit) = scan_request.limit {
                builder = builder.with_row_limit(limit);
            }
            let scan = Arc::new(builder.start());

            let partitions: Vec<PartitionRef> = (0..worker_count)
                .map(|index| {
                    let p: PartitionRef = Box::new(SharedScanPartition {
                        index,
                        resume_lease: scan.acquire_lease(),
                        io_poller: Arc::clone(&io_poller),
                        dtype: output_dtype.clone(),
                    });
                    p
                })
                .collect();
            return Ok(Box::new(ScandalDataSourceScan {
                dtype: output_dtype,
                partitions,
            }));
        }

        // A concatenated root would add each preceding file's extent to row_idx.
        // Vortex requires one global unordered limit even with independent roots.
        let limit = match (scan_request.ordered, scan_request.limit) {
            (false, Some(n)) => FileLimit::Shared(Arc::new(PartitionLimit::new(n))),
            (_, n) => FileLimit::Local(n),
        };
        let partitions: Vec<PartitionRef> = files
            .into_iter()
            .map(|(index, entry, object_id)| {
                let p: PartitionRef = Box::new(OrderedFilePartition {
                    index,
                    object_id,
                    pump: Arc::clone(&io_poller),
                    entry,
                    table_dtype: self.dtype.clone(),
                    output_dtype: output_dtype.clone(),
                    session: self.session.clone(),
                    request: request.clone(),
                    row_range: scan_request.row_range.clone(),
                    selection: scan_request.selection.clone(),
                    limit: limit.clone(),
                    exact_cardinality: scan_request.filter.is_none()
                        && matches!(request.emit(), Emit::Project(_)),
                });
                p
            })
            .collect();

        Ok(Box::new(ScandalDataSourceScan {
            dtype: output_dtype,
            partitions,
        }))
    }
}

#[async_trait]
impl DataSource for ScandalDataSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn row_count(&self) -> Precision<u64> {
        let mut total = 0u64;
        for file in &self.files {
            let Some(footer) = &file.cached_footer else {
                return Precision::Absent;
            };
            total = total.saturating_add(footer.row_count());
        }
        Precision::Exact(total)
    }

    fn byte_size(&self) -> Precision<u64> {
        let mut total = 0u64;
        for file in &self.files {
            let Some(size) = file.byte_size else {
                return Precision::Absent;
            };
            total = total.saturating_add(size);
        }
        Precision::Exact(total)
    }

    async fn scan(&self, scan_request: VortexScanRequest) -> VortexResult<DataSourceScanRef> {
        let bound_projection = scan_request
            .projection
            .bind(&self.dtype)?
            .optimize_recursive()?;
        self.scan_with_emit(scan_request, Emit::Project(bound_projection))
    }

    async fn field_statistics(&self, _field_path: &FieldPath) -> VortexResult<StatsSet> {
        Ok(StatsSet::default())
    }
}

struct ScandalDataSourceScan {
    dtype: DType,
    partitions: Vec<PartitionRef>,
}

impl DataSourceScan for ScandalDataSourceScan {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn partition_count(&self) -> Precision<usize> {
        Precision::Exact(self.partitions.len())
    }

    fn partitions(self: Box<Self>) -> PartitionStream {
        stream::iter(self.partitions.into_iter().map(Ok)).boxed()
    }
}

struct SharedScanPartition {
    index: usize,
    resume_lease: ScanLease,
    io_poller: Arc<SharedIoPump>,
    dtype: DType,
}

impl Partition for SharedScanPartition {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn index(&self) -> usize {
        self.index
    }

    fn row_count(&self) -> Precision<u64> {
        // Workers steal work. No partition owns a fixed share of the input.
        Precision::Absent
    }

    fn byte_size(&self) -> Precision<u64> {
        Precision::Absent
    }

    fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
        Ok(Box::pin(ScanArrayStream::from_lease(
            self.resume_lease,
            self.io_poller,
            self.dtype,
        )))
    }
}

struct OrderedFilePartition {
    object_id: ObjectId,
    pump: Arc<SharedIoPump>,
    index: usize,
    entry: VortexFileEntry,
    table_dtype: DType,
    output_dtype: DType,
    session: VortexSession,
    request: ScanRequest,
    row_range: Option<std::ops::Range<u64>>,
    selection: Selection,
    limit: FileLimit,
    exact_cardinality: bool,
}

impl Partition for OrderedFilePartition {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn index(&self) -> usize {
        self.index
    }

    fn row_count(&self) -> Precision<u64> {
        let Some(footer) = &self.entry.cached_footer else {
            return Precision::Absent;
        };
        let end = footer.row_count();
        let range = self
            .row_range
            .as_ref()
            .map_or(0..end, |r| r.start.min(end)..r.end.min(end));
        let rows = if range.is_empty() {
            0
        } else {
            self.selection.row_count_in_range(&range)
        };
        match self.limit {
            FileLimit::Local(limit) if self.exact_cardinality => {
                Precision::Exact(limit.map_or(rows, |n| n.min(rows)))
            }
            _ => Precision::Absent,
        }
    }

    fn byte_size(&self) -> Precision<u64> {
        Precision::Absent
    }

    fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
        let dtype = self.output_dtype.clone();
        // Opening stays inside the stream so an unpolled partition does no I/O.
        let shared = match &self.limit {
            FileLimit::Local(Some(0)) => {
                return Ok(Box::pin(ArrayStreamAdapter::new(dtype, stream::empty())));
            }
            FileLimit::Local(_) => None,
            FileLimit::Shared(limit) => Some(Arc::clone(limit)),
        };
        let batches = stream::once(self.open()).try_flatten();
        if let Some(limit) = shared {
            return Ok(limit.wrap(dtype, batches));
        }
        Ok(Box::pin(ArrayStreamAdapter::new(dtype, batches)))
    }
}

#[derive(Clone)]
enum FileLimit {
    Local(Option<u64>),
    Shared(Arc<PartitionLimit>),
}

/// Independent file roots share one post-filter quota in unordered mode.
/// Exhaustion also interrupts siblings parked in footer or payload I/O.
struct PartitionLimit {
    remaining: AtomicU64,
    done: WaitQueue,
}

impl PartitionLimit {
    fn new(rows: u64) -> Self {
        Self {
            remaining: AtomicU64::new(rows),
            done: WaitQueue::new(),
        }
    }

    fn wrap(
        self: Arc<Self>,
        dtype: DType,
        batches: impl futures::Stream<Item = VortexResult<ArrayRef>> + Send + 'static,
    ) -> SendableArrayStream {
        // Snapshot before checking, so a concurrent last claim cannot be missed.
        let stop = self.done.waiter();
        if self.remaining.load(Ordering::Acquire) == 0 {
            return Box::pin(ArrayStreamAdapter::new(dtype, stream::empty()));
        }
        // TakeUntil retains its inner stream at EOF. Drop the file immediately
        // on the last claim or stop signal, even if the host retains the wrapper.
        let mut input = Some(Box::pin(
            batches.take_until(async move { stop.wait().await }),
        ));
        let output = stream::poll_fn(move |cx| {
            loop {
                let Some(active) = &mut input else {
                    return Poll::Ready(None);
                };
                let batch = match std::task::ready!(active.as_mut().poll_next(cx)) {
                    Some(Ok(batch)) if batch.is_empty() => continue,
                    Some(Ok(batch)) => batch,
                    end => {
                        input = None;
                        return Poll::Ready(end);
                    }
                };
                let rows = batch.len() as u64;
                let before = self
                    .remaining
                    .update(Ordering::AcqRel, Ordering::Acquire, |n| {
                        n.saturating_sub(rows)
                    });
                if before <= rows {
                    input = None;
                    if before == 0 {
                        return Poll::Ready(None);
                    }
                    self.done.notify_all();
                }
                return Poll::Ready(Some(if before < rows {
                    batch.slice(0..before as usize)
                } else {
                    Ok(batch)
                }));
            }
        });
        Box::pin(ArrayStreamAdapter::new(dtype, output))
    }
}

impl OrderedFilePartition {
    async fn open(self: Box<Self>) -> VortexResult<ScanArrayStream> {
        let object_id = self.object_id;
        let pump = self.pump;
        let scheduler = Arc::clone(pump.scheduler());
        // Layout windows rebase positions to zero. Row indices refer to the original file.
        let row_idx_offset = self.row_range.as_ref().map_or(0, |range| range.start);
        let mut lazy = VortexLazyTableFile::new(object_id, self.table_dtype, self.session.clone())
            .with_known_file_size(self.entry.byte_size)
            .with_row_filter(self.row_range, self.selection);

        // Ordered delivery needs an exact physical extent before binding. Even
        // one worker can finish a later chunk while an earlier read is pending.
        let footer = if let Some(footer) = self.entry.cached_footer {
            footer
        } else {
            let scope = scheduler.scope();
            let mut session = scope.session();
            let mut io = NodeIo::new(&scope, &mut session);
            let (footer, preloaded) = pump
                .drive_open(open_footer_sans_io(
                    object_id,
                    self.entry.byte_size,
                    None,
                    &self.session,
                    &mut io,
                ))
                .await?;
            let state =
                VortexSharedState::with_preloaded_segments(preloaded).with_defer_canonical(true);
            lazy = lazy.with_shared_state(Arc::new(state));
            footer
        };
        let plan = Arc::new(Plan::Lazy(Arc::new(lazy.with_cached_footer(footer))));
        let mut builder =
            Scan::builder_with_scheduler(plan, self.request, scheduler, ScanOrder::RowOrdered)?
                .with_session(self.session)
                .with_row_idx_offset(row_idx_offset);
        if let FileLimit::Local(Some(limit)) = self.limit {
            builder = builder.with_row_limit(limit);
        }
        Ok(ScanArrayStream::new(
            Arc::new(builder.start()),
            pump,
            self.output_dtype,
        ))
    }
}

#[cfg(test)]
mod limit_tests {
    use super::PartitionLimit;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    #[derive(Default)]
    struct Signal(AtomicBool);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    use futures::{FutureExt as _, TryStreamExt as _, stream};
    use std::sync::Arc;
    use vortex_array::{IntoArray as _, arrays::PrimitiveArray};

    #[test]
    fn last_claim_stops_pending_and_unopened_siblings() {
        let limit = Arc::new(PartitionLimit::new(1));
        let batch = PrimitiveArray::from_iter([1_u64, 2]).into_array();
        let dtype = batch.dtype().clone();
        let resource = Arc::new(());
        let held = Arc::clone(&resource);
        let mut pending = limit.clone().wrap(
            dtype.clone(),
            stream::poll_fn(move |_| {
                let _keep_alive = &held;
                Poll::Pending
            }),
        );
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        let mut unopened = limit.clone().wrap(
            dtype.clone(),
            stream::poll_fn(|_| panic!("opened after exhaustion")),
        );
        let mut winner = limit.wrap(dtype, stream::iter([Ok(batch)]));
        assert!(
            pending
                .as_mut()
                .poll_next(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(Arc::strong_count(&resource), 2);
        assert!(!signal.0.load(Ordering::Acquire));
        assert!(matches!(winner.try_next().now_or_never(), Some(Ok(Some(arr))) if arr.len() == 1));
        assert!(signal.0.load(Ordering::Acquire));
        assert!(matches!(pending.try_next().now_or_never(), Some(Ok(None))));
        assert_eq!(Arc::strong_count(&resource), 1);
        assert!(matches!(unopened.try_next().now_or_never(), Some(Ok(None))));
    }
}
