// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Shared async [`SharedIoPoller`], [`ScanV3ArrayStream`], and [`VortexV3DataSource`]
//! (`vortex_scan::DataSource`) bridge for single-file and multi-file Scan v3 tables.
//!
//! Requires **zero** runtime `Handle`, background tasks, or task spawning: 1..N concurrent
//! [`ScanV3ArrayStream`] workers sharing one [`Scan`] cooperatively drive all in-flight
//! `PhysicalRead` futures inside a shared [`SharedIoPoller`] coordinated by a [`WaitQueue`]-backed
//! waker, and dropping the last stream automatically cancels all in-flight reads.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt as _;
use futures::stream::{self};
use scandal::ObjectLatencyProfile;
use scandal::budget::SegmentBudget;
use scandal::host::VortexReadAtDriver;
use scandal::io::{IoLimits, IoScheduler};
use scandal::scan::{OrderMode, Scan};
use vortex_array::dtype::{DType, FieldPath};
use vortex_array::stats::{Precision, StatsSet};
use vortex_array::stream::SendableArrayStream;
use vortex_error::{VortexResult, vortex_bail};
use vortex_file::{Footer, VortexFile};
use vortex_io::VortexReadAt;
use vortex_scan::selection::Selection;
use vortex_scan::{
    DataSource, DataSourceScan, DataSourceScanRef, Partition, PartitionRef, PartitionStream,
    ScanRequest,
};
use vortex_session::VortexSession;
use vortex_utils::parallelism::get_available_parallelism;

use crate::query_plan::{VortexLazyTableFile, VortexQueryPlan};
use crate::registry::DecodedSegmentCache;

use scandal_tokio::{ScanArrayStream, SharedIoPump};

/// One file entry inside a [`VortexV3DataSource`].
#[derive(Clone)]
pub struct VortexV3FileEntry {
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

impl VortexV3FileEntry {
    /// The explicit [`Self::latency_profile`], else the one inferred from [`Self::read_at`].
    #[must_use]
    pub fn resolved_latency_profile(&self) -> ObjectLatencyProfile {
        self.latency_profile
            .unwrap_or_else(|| VortexReadAtDriver::latency_profile_for(self.read_at.as_ref()))
    }
}

impl fmt::Debug for VortexV3FileEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexV3FileEntry")
            .field("location", &self.location)
            .field("byte_size", &self.byte_size)
            .field("has_cached_footer", &self.cached_footer.is_some())
            .finish_non_exhaustive()
    }
}

/// Single-file or multi-file [`vortex_scan::DataSource`] executed on `scandal`.
///
/// Unordered scans build ONE shared `scandal::Scan` + [`SharedIoPoller`] over a
/// `Plan::RowSequence` of [`VortexLazyTableFile`] nodes so every partition cooperatively work-steals
/// across files with zero runtime `Handle` or background tasks; ordered scans execute one
/// `OrderMode::RowOrdered` partition per file in table order.
#[derive(Clone)]
pub struct VortexV3DataSource {
    dtype: DType,
    session: VortexSession,
    files: Vec<VortexV3FileEntry>,
}

impl fmt::Debug for VortexV3DataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexV3DataSource")
            .field("dtype", &self.dtype)
            .field("file_count", &self.files.len())
            .finish()
    }
}

impl VortexV3DataSource {
    /// Creates a [`VortexV3DataSource`] over a single already-opened [`VortexFile`].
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
            files: vec![VortexV3FileEntry {
                location: location.into(),
                read_at,
                byte_size,
                cached_footer: Some(file.footer().clone()),
                latency_profile: None,
            }],
        }
    }

    /// Creates a multi-file [`VortexV3DataSource`] over `files` sharing `dtype`.
    pub fn from_files(
        dtype: DType,
        session: VortexSession,
        files: Vec<VortexV3FileEntry>,
    ) -> VortexResult<Self> {
        if files.is_empty() {
            vortex_bail!("VortexV3DataSource requires at least one file");
        }
        Ok(Self {
            dtype,
            session,
            files,
        })
    }

    /// Returns the file entries backing this source.
    #[must_use]
    pub fn files(&self) -> &[VortexV3FileEntry] {
        &self.files
    }

    /// Executes a scan over this source with an explicit Scan v3 [`scandal::plan::Emit`]
    /// target (such as [`scandal::plan::Emit::Unnest`]) and output [`DType`].
    pub async fn scan_with_emit(
        &self,
        scan_request: ScanRequest,
        emit: scandal::plan::Emit,
        output_dtype: DType,
    ) -> VortexResult<DataSourceScanRef> {
        let bound_filter = scan_request
            .filter
            .as_ref()
            .map(|f| f.bind(&self.dtype)?.optimize_recursive())
            .transpose()?;
        let query_plan = Arc::new(VortexQueryPlan::compile_with_session(
            bound_filter,
            emit,
            &self.dtype,
            &self.session,
        ));
        self.execute_query_plan(scan_request, query_plan, output_dtype)
    }

    fn execute_query_plan(
        &self,
        scan_request: ScanRequest,
        query_plan: Arc<VortexQueryPlan>,
        output_dtype: DType,
    ) -> VortexResult<DataSourceScanRef> {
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
            return Ok(Box::new(VortexV3DataSourceScan {
                dtype: output_dtype,
                partitions: Vec::new(),
            }));
        }

        if !scan_request.ordered {
            use scandal::ScanV3SessionExt;
            let budget = self
                .session
                .scan_budget()
                .unwrap_or_else(|| SegmentBudget::new(64 * 1024 * 1024));
            let limits = self.session.scan_io_limits().unwrap_or_default();
            let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
            let io_driver = Arc::new(VortexReadAtDriver::new());
            let shared_decoded_cache = Arc::new(DecodedSegmentCache::new());
            let mut lazy_files = Vec::with_capacity(selected_files.len());
            for (_, entry) in &selected_files {
                let object_id = io_driver.register_with_profile(
                    &scheduler,
                    entry.location.as_ref(),
                    Arc::clone(&entry.read_at),
                    entry.byte_size,
                    entry.resolved_latency_profile(),
                );
                let mut lazy = VortexLazyTableFile::new(
                    object_id,
                    self.dtype.clone(),
                    self.session.clone(),
                    Arc::clone(&query_plan),
                )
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
            let plan = VortexQueryPlan::build_table_plan(lazy_files, self.dtype.clone());
            let mut builder = Scan::builder_with_scheduler(
                plan,
                scandal::format::ScanRequest::new(Arc::clone(query_plan.blueprint())),
                scheduler,
                OrderMode::Unordered,
            )
            .with_session(self.session.clone());
            if let Some(limit) = scan_request.limit {
                builder = builder.with_row_limit(limit);
            }
            let scan = Arc::new(builder.start());
            let io_poller = SharedIoPump::new(Arc::clone(scan.scheduler()), io_driver);
            let default_parts = get_available_parallelism().unwrap_or(1).max(1);
            let worker_count = scan_request
                .split_concurrency
                .map_or(default_parts, |n| n.get())
                .min(default_parts)
                .max(1);
            let total_rows = self.row_count();
            let total_bytes = self.byte_size();
            let cancel_on_drop = worker_count == 1;
            let partitions: Vec<PartitionRef> = (0..worker_count)
                .map(|index| {
                    let p: PartitionRef = Box::new(VortexV3SharedPartition {
                        index,
                        scan: Arc::clone(&scan),
                        io_poller: Arc::clone(&io_poller),
                        dtype: output_dtype.clone(),
                        cancel_on_drop,
                        row_count: if index == 0 {
                            total_rows
                        } else {
                            Precision::Absent
                        },
                        byte_size: if index == 0 {
                            total_bytes
                        } else {
                            Precision::Absent
                        },
                    });
                    p
                })
                .collect();
            return Ok(Box::new(VortexV3DataSourceScan {
                dtype: output_dtype,
                partitions,
            }));
        }

        // Ordered mode: one independent `OrderMode::RowOrdered` partition per file in file order.
        let partitions: Vec<PartitionRef> = selected_files
            .into_iter()
            .map(|(index, entry)| {
                let p: PartitionRef = Box::new(VortexV3OrderedFilePartition {
                    index,
                    entry,
                    table_dtype: self.dtype.clone(),
                    output_dtype: output_dtype.clone(),
                    session: self.session.clone(),
                    query_plan: Arc::clone(&query_plan),
                    row_range: scan_request.row_range.clone(),
                    selection: scan_request.selection.clone(),
                    limit: scan_request.limit,
                });
                p
            })
            .collect();

        Ok(Box::new(VortexV3DataSourceScan {
            dtype: output_dtype,
            partitions,
        }))
    }
}

#[async_trait]
impl DataSource for VortexV3DataSource {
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

    async fn scan(&self, scan_request: ScanRequest) -> VortexResult<DataSourceScanRef> {
        let bound_projection = scan_request
            .projection
            .bind(&self.dtype)?
            .optimize_recursive()?;
        let bound_filter = scan_request
            .filter
            .as_ref()
            .map(|f| f.bind(&self.dtype)?.optimize_recursive())
            .transpose()?;
        let output_dtype = bound_projection.dtype().clone();
        let query_plan = Arc::new(VortexQueryPlan::compile_project_with_session(
            bound_filter,
            bound_projection,
            &self.dtype,
            &self.session,
        ));
        self.execute_query_plan(scan_request, query_plan, output_dtype)
    }

    async fn field_statistics(&self, _field_path: &FieldPath) -> VortexResult<StatsSet> {
        Ok(StatsSet::default())
    }
}

struct VortexV3DataSourceScan {
    dtype: DType,
    partitions: Vec<PartitionRef>,
}

impl DataSourceScan for VortexV3DataSourceScan {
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

struct VortexV3SharedPartition {
    index: usize,
    scan: Arc<Scan>,
    io_poller: Arc<SharedIoPump>,
    dtype: DType,
    cancel_on_drop: bool,
    row_count: Precision<u64>,
    byte_size: Precision<u64>,
}

impl Partition for VortexV3SharedPartition {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn index(&self) -> usize {
        self.index
    }

    fn row_count(&self) -> Precision<u64> {
        self.row_count
    }

    fn byte_size(&self) -> Precision<u64> {
        self.byte_size
    }

    fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
        Ok(Box::pin(
            ScanArrayStream::new(self.scan, self.io_poller, self.dtype)
                .with_cancel_on_drop(self.cancel_on_drop),
        ))
    }
}

struct VortexV3OrderedFilePartition {
    index: usize,
    entry: VortexV3FileEntry,
    table_dtype: DType,
    output_dtype: DType,
    session: VortexSession,
    query_plan: Arc<VortexQueryPlan>,
    row_range: Option<std::ops::Range<u64>>,
    selection: Selection,
    limit: Option<u64>,
}

impl Partition for VortexV3OrderedFilePartition {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn index(&self) -> usize {
        self.index
    }

    fn row_count(&self) -> Precision<u64> {
        self.entry
            .cached_footer
            .as_ref()
            .map_or(Precision::Absent, |f| Precision::Exact(f.row_count()))
    }

    fn byte_size(&self) -> Precision<u64> {
        self.entry
            .byte_size
            .map_or(Precision::Absent, Precision::Exact)
    }

    fn execute(self: Box<Self>) -> VortexResult<SendableArrayStream> {
        let budget = SegmentBudget::new(64 * 1024 * 1024);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), Some(budget)));
        let io_driver = Arc::new(VortexReadAtDriver::new());
        let object_id = io_driver.register_with_profile(
            &scheduler,
            self.entry.location.as_ref(),
            Arc::clone(&self.entry.read_at),
            self.entry.byte_size,
            self.entry.resolved_latency_profile(),
        );
        let mut lazy = VortexLazyTableFile::new(
            object_id,
            self.table_dtype,
            self.session.clone(),
            Arc::clone(&self.query_plan),
        )
        .with_known_file_size(self.entry.byte_size)
        .with_row_filter(self.row_range, self.selection);
        let has_known_rows = self.entry.cached_footer.is_some();
        if let Some(footer) = self.entry.cached_footer {
            lazy = lazy.with_cached_footer(footer);
        }
        let plan = Arc::new(scandal::plan::Plan::Lazy(Arc::new(lazy)));
        let order_mode = if has_known_rows {
            OrderMode::RowOrdered
        } else {
            // Single worker sequentially drains chunks in file order even without upfront row count.
            OrderMode::Unordered
        };
        let mut builder = Scan::builder_with_scheduler(
            plan,
            scandal::format::ScanRequest::new(Arc::clone(self.query_plan.blueprint())),
            scheduler,
            order_mode,
        )
        .with_session(self.session);
        if let Some(limit) = self.limit {
            builder = builder.with_row_limit(limit);
        }
        let scan = Arc::new(builder.start());
        let io_poller = SharedIoPump::new(Arc::clone(scan.scheduler()), io_driver);
        Ok(Box::pin(
            ScanArrayStream::new(scan, io_poller, self.output_dtype).with_cancel_on_drop(true),
        ))
    }
}
