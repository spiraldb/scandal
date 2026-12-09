// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Drop-in Scan v3 execution bridge for [`super::opener::ScandalVortexOpener`].
//!
//! Unifies unordered single-file and homogeneous multi-file scans onto **one** work-stealing
//! [`SharedV3TableScan`] (`Scan` + `Frontier` + `StealPool` + `IoScheduler` + `SharedIoPoller`),
//! initialized once across all DataFusion partitions via async [`tokio::sync::OnceCell`] without
//! blocking Tokio worker threads or repeating per-partition/per-file schema, filter, projection,
//! and reader setup. Ordered scans, `VortexAccessPlan` row selections, partition-column scans,
//! multi-file `row_index()` scans, and heterogeneous schema-evolution scans fall back cleanly to
//! the per-file [`open_v3_stream`] path.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Context;
use std::task::Poll;

use crate::provider::object_identity_from_meta;
use arrow_array::RecordBatch;
use arrow_schema::Field;
use arrow_schema::SchemaRef;
use datafusion_common::Result as DFResult;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_plan::metrics::Count;
use datafusion_physical_plan::metrics::MetricBuilder;
use datafusion_physical_plan::metrics::MetricCategory;
use futures::SinkExt as _;
use futures::Stream;
use futures::StreamExt as _;
use futures::channel::mpsc;
use futures::stream;
use futures::stream::BoxStream;
use object_store::path::Path as ObjectPath;
use parking_lot::Mutex;
use scandal::ObjectLatencyProfile;
use scandal::ScanV3SessionExt;
use scandal::budget::SegmentBudget;
use scandal::host::VortexReadAtDriver;
use scandal::io::IoScheduler;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::Plan;
use scandal::scan::OrderMode;
use scandal::scan::PriorityOrder;
use scandal::scan::Scan;
use scandal_vortex::ScanV3ArrayStream;
use scandal_vortex::SelectionDeletes;
use scandal_vortex::SharedIoPoller;
use scandal_vortex::VortexLazyTableFile;
use scandal_vortex::VortexQueryPlan;
use scandal_vortex::VortexSharedState;
use scandal_vortex::selection_to_deletes;
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::OnceCell as AsyncOnceCell;
use vortex::array::ArrayRef;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::get_item;
use vortex::expr::root;
use vortex::file::Footer;
use vortex::file::OpenOptionsSessionExt;
use vortex::file::VortexFile;
use vortex::io::InstrumentedReadAt;
use vortex::io::VortexReadAt;
use vortex::layout::segments::SegmentSource;
use vortex::metrics::Label;
use vortex::scan::selection::Selection;
use vortex::session::VortexSession;
use vortex_datafusion::_scan_engine::CacheScope;
use vortex_datafusion::_scan_engine::CachedVortexMetadata;
use vortex_datafusion::_scan_engine::FilePruner;
use vortex_datafusion::_scan_engine::FilePruningCache;
use vortex_datafusion::_scan_engine::ObjectGeneration;
use vortex_datafusion::_scan_engine::PATH_LABEL;
use vortex_datafusion::_scan_engine::RowIndex;
use vortex_datafusion::_scan_engine::shared_segment_source;
use vortex_datafusion::_scan_engine::to_record_batch;
use vortex_datafusion::VortexAccessPlan;
use vortex_datafusion::VortexTableOptions;
use vortex_utils::aliases::hash_map::HashMap;
use vortex_utils::aliases::hash_set::HashSet;
use vortex_utils::parallelism::get_available_parallelism;

use super::opener::PreparedFileScanPlan;
pub(crate) use super::opener::ScandalVortexOpener;
use super::opener::lookup_cached_footer;
use super::opener::prepare_file_scan_plan;
use super::opener::wrap_record_batch_stream;
use super::source::shared_scan_v3_state;

/// Per-file shared Scan v3 [`IoScheduler`], registered [`ObjectId`], and cooperative
/// [`SharedIoPoller`] used by the per-file fallback path (ordered scans, `VortexAccessPlan`, etc.).
pub(crate) struct SharedV3FileIo {
    pub(crate) scheduler: Arc<IoScheduler>,
    pub(crate) object_id: ObjectId,
    pub(crate) io_poller: Arc<SharedIoPoller>,
}

impl SharedV3FileIo {
    pub(crate) fn new(
        session: &VortexSession,
        object_name: &str,
        read_at: Arc<dyn VortexReadAt>,
        file_size: u64,
        latency_profile: ObjectLatencyProfile,
    ) -> Self {
        let budget = session
            .scan_budget()
            .unwrap_or_else(|| SegmentBudget::new(64 * 1024 * 1024));
        let limits = session.scan_io_limits().unwrap_or_default();
        let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
        let io_driver = Arc::new(VortexReadAtDriver::new());
        let object_id = io_driver.register_with_profile(
            &scheduler,
            object_name,
            read_at,
            Some(file_size),
            latency_profile,
        );
        let io_poller = SharedIoPoller::for_scheduler(Arc::clone(&scheduler), io_driver);
        Self {
            scheduler,
            object_id,
            io_poller,
        }
    }
}

/// Borrowed execution context passed when attaching a partition opener to [`SharedV3FileScans`].
pub(super) struct SharedV3AttachArgs<'a> {
    pub(super) base_config: &'a FileScanConfig,
    pub(super) cache_scope: &'a CacheScope,
    pub(super) table_schema: &'a TableSchema,
    pub(super) projection: &'a ProjectionExprs,
    pub(super) vortex_predicate: Option<&'a PhysicalExprRef>,
    pub(super) file_pruning_predicate: Option<&'a PhysicalExprRef>,
    pub(super) file_pruning_cache: &'a Arc<FilePruningCache>,
    pub(super) file_metadata_cache: Option<&'a Arc<FileMetadataCache>>,
    pub(super) file_id_map: Option<&'a Arc<HashMap<ObjectPath, u32>>>,
    pub(super) priority_order: Option<&'a (String, bool)>,
    pub(super) options: &'a VortexTableOptions,
    pub(super) has_output_ordering: bool,
    pub(super) partition: usize,
}

enum TableScanFiles {
    Single {
        file: Box<PartitionedFile>,
        cached_footer: Option<Footer>,
    },
    Multi {
        files: Vec<(PartitionedFile, Footer)>,
    },
}

struct ActiveTableScan {
    scan: Arc<Scan>,
    io_poller: Arc<SharedIoPoller>,
    scan_dtype: DType,
    stream_schema: SchemaRef,
    stream_target_field: Field,
    output_schema: SchemaRef,
    residual_filter: Option<PhysicalExprRef>,
    leftover_projection: ProjectionExprs,
    error_location: String,
    residual_path: String,
    native_limit: Option<(u64, SchemaRef)>,
    watch_single_file: Option<PartitionedFile>,
    fanout_workers: usize,
}

enum InitializedTableScan {
    Empty,
    Active(Arc<ActiveTableScan>),
}

/// Execution-scoped unified Scan v3 state shared across all partitions of a `DataSourceExec`.
pub(crate) struct SharedV3TableScan {
    file_set: HashSet<ObjectPath>,
    files: TableScanFiles,
    init: AsyncOnceCell<InitializedTableScan>,
    active_streams: Arc<AtomicUsize>,
}

impl SharedV3TableScan {
    #[inline]
    pub(crate) fn contains_path(&self, path: &ObjectPath) -> bool {
        self.file_set.contains(path)
    }
}

/// Per-execution coordinator allowing all DataFusion partitions of an unordered 1-file or
/// homogeneous multi-file scan to share **one** work-stealing [`SharedV3TableScan`].
pub(crate) struct SharedV3FileScans {
    cache_scope: CacheScope,
    execution_fingerprint: u64,
    num_partitions: usize,
    table_scan: Option<Arc<SharedV3TableScan>>,
    seen_partitions: Mutex<HashSet<usize>>,
}

impl SharedV3FileScans {
    pub(super) fn attach(slot: &Mutex<Vec<Weak<Self>>>, args: SharedV3AttachArgs<'_>) -> Arc<Self> {
        let fingerprint = execution_fingerprint(&args);
        let mut guard = slot.lock();
        guard.retain(|weak| weak.strong_count() > 0);
        let mut found = None;
        guard.retain(|weak| {
            let Some(existing) = weak.upgrade() else {
                return false;
            };
            if found.is_none()
                && existing.execution_fingerprint == fingerprint
                && existing.cache_scope.matches(args.cache_scope)
            {
                let mut seen = existing.seen_partitions.lock();
                if seen.insert(args.partition) {
                    let full = seen.len() >= existing.num_partitions;
                    drop(seen);
                    found = Some(existing);
                    return !full;
                }
            }
            true
        });
        if let Some(existing) = found {
            return existing;
        }

        let table_scan = try_build_table_scan(&args);
        let num_partitions = args
            .base_config
            .file_groups
            .iter()
            .filter(|g| !g.is_empty())
            .count()
            .max(1);
        let mut seen = HashSet::with_capacity(args.base_config.file_groups.len().max(1));
        seen.insert(args.partition);
        let fresh = Arc::new(Self {
            cache_scope: args.cache_scope.clone(),
            execution_fingerprint: fingerprint,
            num_partitions,
            table_scan,
            seen_partitions: Mutex::new(seen),
        });
        if num_partitions > 1 {
            guard.push(Arc::downgrade(&fresh));
        }
        fresh
    }

    #[inline]
    pub(crate) const fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    #[inline]
    pub(crate) fn table_scan(&self) -> Option<&Arc<SharedV3TableScan>> {
        self.table_scan.as_ref()
    }
}

fn execution_fingerprint(args: &SharedV3AttachArgs<'_>) -> u64 {
    let mut h = DefaultHasher::new();
    (args.base_config.file_groups.as_ptr() as usize).hash(&mut h);
    args.has_output_ordering.hash(&mut h);
    args.base_config.preserve_order.hash(&mut h);
    args.base_config.limit.hash(&mut h);
    args.file_id_map.is_some().hash(&mut h);
    args.options.projection_pushdown.hash(&mut h);
    args.options.predicate_pushdown.hash(&mut h);
    args.options.scan_concurrency.hash(&mut h);
    args.priority_order.hash(&mut h);

    args.projection.as_ref().len().hash(&mut h);
    for proj in args.projection {
        (Arc::as_ptr(&proj.expr).cast::<()>() as usize).hash(&mut h);
        proj.alias.hash(&mut h);
        proj.expr.to_string().hash(&mut h);
    }
    hash_optional_expr(args.vortex_predicate, &mut h);
    hash_optional_expr(args.file_pruning_predicate, &mut h);

    args.base_config.file_groups.len().hash(&mut h);
    for group in &args.base_config.file_groups {
        group.len().hash(&mut h);
        for file in group.iter() {
            file.object_meta.location.as_ref().hash(&mut h);
            ObjectGeneration::from_meta(&file.object_meta).hash(&mut h);
            if let Some(r) = &file.range {
                true.hash(&mut h);
                r.start.hash(&mut h);
                r.end.hash(&mut h);
            } else {
                false.hash(&mut h);
            }
        }
    }
    h.finish()
}

fn hash_optional_expr(expr: Option<&PhysicalExprRef>, h: &mut DefaultHasher) {
    match expr {
        Some(e) => {
            true.hash(h);
            (Arc::as_ptr(e).cast::<()>() as usize).hash(h);
            e.to_string().hash(h);
        }
        None => false.hash(h),
    }
}

fn expr_contains_row_index(expr: &PhysicalExprRef) -> bool {
    let mut found = false;
    drop(expr.apply(|node| {
        if node.is::<RowIndex>() {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    }));
    found
}

struct FileCoverageCheck {
    generation: ObjectGeneration,
    size: u64,
    unsplit_count: usize,
    ranges: Vec<(u64, u64)>,
}

impl FileCoverageCheck {
    fn covers_full_file(mut self) -> bool {
        if self.unsplit_count == 1 && self.ranges.is_empty() {
            return true;
        }
        if self.unsplit_count != 0 || self.ranges.is_empty() {
            return false;
        }
        self.ranges.sort_unstable_by_key(|&(s, e)| (s, e));
        let mut cursor = 0u64;
        for (s, e) in self.ranges {
            if s != cursor {
                return false;
            }
            cursor = e;
        }
        cursor == self.size
    }
}

fn collect_distinct_full_files(
    config: &FileScanConfig,
) -> Option<(HashSet<ObjectPath>, Vec<PartitionedFile>)> {
    let mut distinct_files: Vec<PartitionedFile> = Vec::new();
    let mut file_set: HashSet<ObjectPath> = HashSet::new();
    let mut per_file: HashMap<ObjectPath, FileCoverageCheck> = HashMap::new();

    let mut group_iters: Vec<_> = config.file_groups.iter().map(|g| g.iter()).collect();
    loop {
        let mut any_in_round = false;
        for iter in &mut group_iters {
            let Some(file) = iter.next() else {
                continue;
            };
            any_in_round = true;
            let size = file.object_meta.size;
            if size == 0 || file.extensions.get::<VortexAccessPlan>().is_some() {
                return None;
            }
            let generation = ObjectGeneration::from_meta(&file.object_meta);
            let path = &file.object_meta.location;
            if file_set.insert(path.clone()) {
                let mut unsplit = file.clone();
                unsplit.range = None;
                distinct_files.push(unsplit);
            }
            let entry = per_file
                .entry(path.clone())
                .or_insert_with(|| FileCoverageCheck {
                    generation: generation.clone(),
                    size,
                    unsplit_count: 0,
                    ranges: Vec::new(),
                });
            if entry.size != size || entry.generation != generation {
                return None;
            }
            match &file.range {
                None => {
                    if !entry.ranges.is_empty() || entry.unsplit_count > 0 {
                        return None;
                    }
                    entry.unsplit_count = 1;
                }
                Some(range) => {
                    if entry.unsplit_count > 0 || range.start < 0 || range.end < range.start {
                        return None;
                    }
                    let start = u64::try_from(range.start).ok()?;
                    let end = u64::try_from(range.end).ok()?;
                    if end > size {
                        return None;
                    }
                    entry.ranges.push((start, end));
                }
            }
        }
        if !any_in_round {
            break;
        }
    }

    if distinct_files.is_empty()
        || !per_file
            .into_values()
            .all(FileCoverageCheck::covers_full_file)
    {
        return None;
    }
    Some((file_set, distinct_files))
}

fn try_build_table_scan(args: &SharedV3AttachArgs<'_>) -> Option<Arc<SharedV3TableScan>> {
    if args.has_output_ordering
        || args.base_config.preserve_order
        || !args.table_schema.table_partition_cols().is_empty()
        || args.file_id_map.is_some()
    {
        return None;
    }

    let (file_set, distinct_files) = collect_distinct_full_files(args.base_config)?;

    let files = if distinct_files.len() == 1 {
        let mut iter = distinct_files.into_iter();
        let file = iter.next()?;
        let cached_footer = lookup_cached_footer(args.file_metadata_cache, &file, args.cache_scope);
        TableScanFiles::Single {
            file: Box::new(file),
            cached_footer,
        }
    } else {
        if args
            .projection
            .iter()
            .any(|p| expr_contains_row_index(&p.expr))
            || args.vortex_predicate.is_some_and(expr_contains_row_index)
        {
            return None;
        }

        if (!args.options.predicate_pushdown || args.vortex_predicate.is_none())
            && args
                .file_pruning_predicate
                .is_some_and(|p| !args.file_pruning_cache.is_static(p))
        {
            return None;
        }

        let mut cached_entries = Vec::with_capacity(distinct_files.len());
        let mut expected_dtype: Option<DType> = None;
        for file in distinct_files {
            let footer = lookup_cached_footer(args.file_metadata_cache, &file, args.cache_scope)?;
            match &expected_dtype {
                None => expected_dtype = Some(footer.dtype().clone()),
                Some(dt) if footer.dtype() != dt => return None,
                Some(_) => {}
            }
            cached_entries.push((file, footer));
        }
        TableScanFiles::Multi {
            files: cached_entries,
        }
    };

    Some(Arc::new(SharedV3TableScan {
        file_set,
        files,
        init: AsyncOnceCell::new(),
        active_streams: Arc::new(AtomicUsize::new(0)),
    }))
}

fn build_priority_order(
    priority_order: Option<&(String, bool)>,
    file_dtype: &DType,
) -> Option<PriorityOrder> {
    let (col, desc) = priority_order?;
    let bound = get_item(col.as_str(), root()).bind(file_dtype).ok()?;
    Some(if *desc {
        PriorityOrder::descending(bound)
    } else {
        PriorityOrder::ascending(bound)
    })
}

fn plan_unit_hint(plan: &Plan) -> usize {
    match plan {
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => plan_unit_hint(data),
        Plan::Sequence(seq) => seq.len(),
        Plan::Concat { children, .. } => children.iter().map(|c| plan_unit_hint(c)).sum(),
        _ => usize::from(plan.row_count() > 0),
    }
}

pub(crate) async fn open_shared_v3_table_worker(
    opener: ScandalVortexOpener,
    shared_scans: Arc<SharedV3FileScans>,
    table_scan: Arc<SharedV3TableScan>,
) -> DFResult<BoxStream<'static, DFResult<RecordBatch>>> {
    let initialized = table_scan
        .init
        .get_or_try_init(|| init_shared_v3_table_scan(&opener, &shared_scans, &table_scan))
        .await?;

    let InitializedTableScan::Active(active) = initialized else {
        return Ok(stream::empty().boxed());
    };
    if active.scan.is_exhausted() {
        return Ok(stream::empty().boxed());
    }

    let session = opener.session.clone();
    let target_field = active.stream_target_field.clone();
    let map_batch = move |chunk: ArrayRef| to_record_batch(chunk, &target_field, &session);

    let num_partitions = shared_scans.num_partitions();
    let raw_stream = if num_partitions == 1
        && active.fanout_workers > 1
        && let Ok(rt) = TokioHandle::try_current()
    {
        spawn_fanout_workers(
            &rt,
            Arc::clone(&active.scan),
            Arc::clone(&active.io_poller),
            active.scan_dtype.clone(),
            active.fanout_workers,
            map_batch,
        )
    } else {
        struct ActiveStreamGuard {
            scan: Arc<Scan>,
            active_streams: Arc<AtomicUsize>,
        }
        impl Drop for ActiveStreamGuard {
            fn drop(&mut self) {
                if self.active_streams.fetch_sub(1, Ordering::AcqRel) == 1 {
                    self.scan.cancel();
                }
            }
        }
        table_scan.active_streams.fetch_add(1, Ordering::AcqRel);
        let guard = ActiveStreamGuard {
            scan: Arc::clone(&active.scan),
            active_streams: Arc::clone(&table_scan.active_streams),
        };
        let worker = active.scan.worker();
        ScanV3ArrayStream::new(
            Arc::clone(&active.scan),
            worker,
            Arc::clone(&active.io_poller),
            active.scan_dtype.clone(),
            false,
        )
        .map(move |chunk| {
            let _keep_guard = &guard;
            chunk.and_then(&map_batch)
        })
        .boxed()
    };

    let watching_pruner = active.watch_single_file.as_ref().and_then(|watch_file| {
        let predicate = opener.file_pruning_predicate.as_ref().map(Arc::clone)?;
        let errors = MetricBuilder::new(&opener.df_metrics)
            .with_category(MetricCategory::Rows)
            .global_counter("num_predicate_creation_errors");
        let cache = opener
            .table_schema
            .table_partition_cols()
            .is_empty()
            .then(|| Arc::clone(&opener.file_pruning_cache));
        FilePruner::try_new(
            predicate,
            opener.table_schema.file_schema(),
            watch_file,
            errors,
            cache,
        )
    });

    wrap_record_batch_stream(
        raw_stream,
        active.error_location.clone(),
        active.residual_path.clone(),
        active.residual_filter.as_ref().map(Arc::clone),
        &active.leftover_projection,
        &active.stream_schema,
        Arc::clone(&active.output_schema),
        active
            .native_limit
            .as_ref()
            .map(|(l, s)| (*l, Arc::clone(s))),
        watching_pruner,
    )
}

struct TableInitContext {
    output_schema: SchemaRef,
    predicate_creation_errors: Count,
    file_pruning_cache: Option<Arc<FilePruningCache>>,
    num_partitions: usize,
    max_workers: usize,
    effective_workers: usize,
}

async fn init_shared_v3_table_scan(
    opener: &ScandalVortexOpener,
    shared_scans: &SharedV3FileScans,
    table_scan: &SharedV3TableScan,
) -> DFResult<InitializedTableScan> {
    let output_schema = Arc::new(
        opener
            .projection
            .project_schema(opener.table_schema.table_schema())?,
    );
    let predicate_creation_errors = MetricBuilder::new(&opener.df_metrics)
        .with_category(MetricCategory::Rows)
        .global_counter("num_predicate_creation_errors");
    let file_pruning_cache = opener
        .table_schema
        .table_partition_cols()
        .is_empty()
        .then(|| Arc::clone(&opener.file_pruning_cache));

    let num_partitions = shared_scans.num_partitions();
    let max_workers = opener
        .scan_concurrency
        .filter(|&c| c > 0)
        .unwrap_or_else(|| get_available_parallelism().unwrap_or(1));
    let effective_workers = if num_partitions == 1 {
        max_workers
    } else {
        num_partitions
    };

    let ctx = TableInitContext {
        output_schema,
        predicate_creation_errors,
        file_pruning_cache,
        num_partitions,
        max_workers,
        effective_workers,
    };

    match &table_scan.files {
        TableScanFiles::Single {
            file,
            cached_footer,
        } => init_single_file_table_scan(opener, &ctx, file, cached_footer.as_ref()).await,
        TableScanFiles::Multi { files } => init_multi_file_table_scan(opener, &ctx, files).await,
    }
}

async fn init_single_file_table_scan(
    opener: &ScandalVortexOpener,
    ctx: &TableInitContext,
    file: &PartitionedFile,
    cached_footer: Option<&Footer>,
) -> DFResult<InitializedTableScan> {
    let unified_file_schema = opener.table_schema.file_schema();
    let mut file_pruner = opener
        .file_pruning_predicate
        .as_ref()
        .map(Arc::clone)
        .and_then(|predicate| {
            FilePruner::try_new(
                predicate,
                unified_file_schema,
                file,
                ctx.predicate_creation_errors.clone(),
                ctx.file_pruning_cache.as_ref().map(Arc::clone),
            )
        });
    if let Some(pruner) = file_pruner.as_mut()
        && pruner.should_prune_initial().await?
    {
        return Ok(InitializedTableScan::Empty);
    }
    let watch_single_file = file_pruner
        .as_ref()
        .is_some_and(FilePruner::is_watching)
        .then(|| file.clone());

    let labels = vec![Label::new(PATH_LABEL, file.path().to_string())];
    let raw_reader = opener
        .vortex_reader_factory
        .create_reader(file, &opener.session)?;
    let reader: Arc<dyn VortexReadAt> = Arc::new(InstrumentedReadAt::new_with_labels(
        raw_reader,
        opener.metrics_registry.as_ref(),
        labels.clone(),
    ));

    let mut open_opts = opener
        .session
        .open_options()
        .with_file_size(file.object_meta.size)
        .with_metrics_registry(Arc::clone(&opener.metrics_registry))
        .with_labels(labels);
    let footer_cache_hit = cached_footer.is_some();
    if let Some(footer) = cached_footer.cloned() {
        open_opts = open_opts.with_footer(footer);
    }

    let vxf = open_opts
        .open_read(Arc::clone(&reader))
        .await
        .map_err(|e| exec_datafusion_err!("Failed to open Vortex file {e}"))?;

    if !footer_cache_hit && let Some(cache) = &opener.file_metadata_cache {
        cache.put(
            file.path(),
            CachedFileMetadataEntry::new(
                file.object_meta.clone(),
                Arc::new(CachedVortexMetadata::new(&vxf, opener.cache_scope.clone())),
            ),
        );
    }

    if vxf.row_count() == 0 {
        return Ok(InitializedTableScan::Empty);
    }

    let (filter, dynamic_filters) = opener.split_dynamic_filters();
    let PreparedFileScanPlan {
        native_filter,
        scan_projection,
        scan_dtype,
        stream_schema,
        residual_filter,
        leftover_projection,
    } = prepare_file_scan_plan(
        vxf.dtype(),
        file,
        &opener.session,
        unified_file_schema,
        &ctx.output_schema,
        &opener.file_schemas,
        &opener.expr_adapter_factory,
        &opener.expression_converter,
        opener.projection.clone(),
        filter,
        &dynamic_filters,
        |_| false,
        opener.projection_pushdown,
    )?;

    let shared_state = shared_scan_v3_state(&opener.scan_v3_states, &file.object_meta);
    let query_plan = opener
        .scan_v3_plans
        .get_or_compile_advisory_project_with_session(
            native_filter,
            scan_projection,
            vxf.dtype(),
            vxf.session(),
        );
    let segment_source = shared_segment_source(
        &opener.segment_sources,
        &file.object_meta,
        vxf.scan_file().segments,
    );

    let budget = vxf.session().scan_budget().unwrap_or_else(|| {
        SegmentBudget::new((64 * 1024 * 1024).max(ctx.effective_workers * 32 * 1024 * 1024))
    });
    let limits = vxf.session().scan_io_limits().unwrap_or_default();
    let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
    let io_driver = Arc::new(VortexReadAtDriver::new());
    let object_id = io_driver.register_with_profile(
        &scheduler,
        file.object_meta.location.as_ref(),
        reader,
        Some(file.object_meta.size),
        opener.latency_profile,
    );
    let io_poller = SharedIoPoller::for_scheduler(Arc::clone(&scheduler), io_driver);

    let canonical_slots = Arc::clone(shared_state.canonical_slots());
    let plan = query_plan
        .lower_file_with_selection_and_identity(
            &vxf,
            vxf.session(),
            segment_source,
            object_id,
            Some(object_identity_from_meta(&file.object_meta)),
            None,
            SelectionDeletes::KeepAll,
            shared_state,
        )
        .map_err(|e| exec_datafusion_err!("Failed to lower Vortex Scan v3 plan: {e}"))?;

    let unit_hint = plan_unit_hint(&plan);
    let fanout_workers = if ctx.num_partitions == 1
        && unit_hint > 1
        && (vxf.row_count() >= 65_536 || unit_hint >= 8)
        && ctx.max_workers > 1
    {
        unit_hint.min(ctx.max_workers)
    } else {
        1
    };
    let expected_workers = if ctx.num_partitions == 1 {
        fanout_workers
    } else {
        ctx.num_partitions
    };

    let mut scan = Scan::open_with_scheduler(
        plan,
        Arc::clone(query_plan.blueprint()),
        scheduler,
        OrderMode::Unordered,
    )
    .with_session(vxf.session().clone())
    .with_canonical_slots(canonical_slots)
    .with_expected_workers(expected_workers);
    if let Some(limit) = opener.limit.filter(|_| residual_filter.is_none()) {
        scan = scan.with_row_limit(limit);
    }
    if let Some(priority_order) =
        build_priority_order(opener.scan_v3_priority_order.as_ref(), vxf.dtype())
    {
        scan = scan.with_priority_order(priority_order);
    }

    Ok(InitializedTableScan::Active(Arc::new(
        build_active_table_scan(
            Arc::new(scan),
            io_poller,
            scan_dtype,
            stream_schema,
            residual_filter,
            leftover_projection,
            Arc::clone(&ctx.output_schema),
            opener.limit,
            file.object_meta.location.to_string(),
            file.path().to_string(),
            watch_single_file,
            fanout_workers,
        ),
    )))
}

struct LatchedFilePruner {
    pruned: AtomicBool,
    pruner: Mutex<FilePruner>,
}

impl LatchedFilePruner {
    fn new(pruner: FilePruner) -> Self {
        Self {
            pruned: AtomicBool::new(false),
            pruner: Mutex::new(pruner),
        }
    }

    fn should_prune(&self) -> VortexResult<bool> {
        if self.pruned.load(Ordering::Relaxed) {
            return Ok(true);
        }
        let should = self
            .pruner
            .lock()
            .should_prune()
            .map_err(|e| vortex_err!("DataFusion FilePruner failed: {e}"))?;
        if should {
            self.pruned.store(true, Ordering::Relaxed);
        }
        Ok(should)
    }
}

async fn init_multi_file_table_scan(
    opener: &ScandalVortexOpener,
    ctx: &TableInitContext,
    files: &[(PartitionedFile, Footer)],
) -> DFResult<InitializedTableScan> {
    let unified_file_schema = opener.table_schema.file_schema();
    let mut any_watching_pruner = false;
    let mut surviving: Vec<(PartitionedFile, Footer, Option<FilePruner>)> =
        Vec::with_capacity(files.len());
    for (file, footer) in files {
        let mut watching_pruner = None;
        if let Some(predicate) = opener.file_pruning_predicate.as_ref().map(Arc::clone)
            && let Some(mut pruner) = FilePruner::try_new(
                predicate,
                unified_file_schema,
                file,
                ctx.predicate_creation_errors.clone(),
                ctx.file_pruning_cache.as_ref().map(Arc::clone),
            )
        {
            if pruner.should_prune_initial().await? {
                continue;
            }
            if pruner.is_watching() {
                any_watching_pruner = true;
                watching_pruner = Some(pruner);
            }
        }
        if footer.row_count() > 0 {
            surviving.push((file.clone(), footer.clone(), watching_pruner));
        }
    }

    let Some((first_file, first_footer, _)) = surviving.first() else {
        return Ok(InitializedTableScan::Empty);
    };
    let table_dtype = first_footer.dtype().clone();
    let first_location = first_file.object_meta.location.to_string();
    let first_path = first_file.path().to_string();

    let (filter, dynamic_filters) = opener.split_dynamic_filters();
    let PreparedFileScanPlan {
        native_filter,
        scan_projection,
        scan_dtype,
        stream_schema,
        residual_filter,
        leftover_projection,
    } = prepare_file_scan_plan(
        &table_dtype,
        first_file,
        &opener.session,
        unified_file_schema,
        &ctx.output_schema,
        &opener.file_schemas,
        &opener.expr_adapter_factory,
        &opener.expression_converter,
        opener.projection.clone(),
        filter,
        &dynamic_filters,
        |_| false,
        opener.projection_pushdown,
    )?;

    let query_plan = opener
        .scan_v3_plans
        .get_or_compile_advisory_project_with_session(
            native_filter,
            scan_projection,
            &table_dtype,
            &opener.session,
        );

    let budget = opener.session.scan_budget().unwrap_or_else(|| {
        SegmentBudget::new((64 * 1024 * 1024).max(ctx.effective_workers * 32 * 1024 * 1024))
    });
    let limits = opener.session.scan_io_limits().unwrap_or_default();
    let scheduler = Arc::new(IoScheduler::new(limits, Some(budget)));
    let io_driver = Arc::new(VortexReadAtDriver::new());

    let mut total_rows = 0u64;
    let mut lazy_files = Vec::with_capacity(surviving.len());
    for (pfile, footer, watching_pruner) in surviving {
        total_rows = total_rows.saturating_add(footer.row_count());
        let raw_reader = opener
            .vortex_reader_factory
            .create_reader(&pfile, &opener.session)?;
        let reader: Arc<dyn VortexReadAt> = Arc::new(InstrumentedReadAt::new_with_labels(
            raw_reader,
            opener.metrics_registry.as_ref(),
            vec![Label::new(PATH_LABEL, pfile.path().to_string())],
        ));
        let object_id = io_driver.register_with_profile(
            &scheduler,
            pfile.object_meta.location.as_ref(),
            reader,
            Some(pfile.object_meta.size),
            opener.latency_profile,
        );
        let mut lazy = VortexLazyTableFile::new(
            object_id,
            table_dtype.clone(),
            opener.session.clone(),
            Arc::clone(&query_plan),
        )
        .with_object_identity(object_identity_from_meta(&pfile.object_meta))
        .with_known_file_size(Some(pfile.object_meta.size))
        .with_cached_footer(footer);
        if let Some(pruner) = watching_pruner {
            let latched = LatchedFilePruner::new(pruner);
            lazy = lazy.with_pruner(move || latched.should_prune());
        }
        lazy_files.push(Arc::new(lazy));
    }
    let io_poller = SharedIoPoller::for_scheduler(Arc::clone(&scheduler), io_driver);
    let native_limit = opener.limit.filter(|_| residual_filter.is_none());
    let priority_order = build_priority_order(opener.scan_v3_priority_order.as_ref(), &table_dtype);
    let plan = if native_limit.is_none() && (any_watching_pruner || priority_order.is_some()) {
        VortexQueryPlan::build_ordered_table_plan_with_priority(
            lazy_files,
            table_dtype,
            priority_order.as_ref(),
        )
    } else {
        VortexQueryPlan::build_table_plan(lazy_files, table_dtype)
    };

    let unit_hint = plan_unit_hint(&plan);
    let fanout_workers = if ctx.num_partitions == 1
        && unit_hint > 1
        && (total_rows >= 65_536 || unit_hint >= 2)
        && ctx.max_workers > 1
    {
        unit_hint.min(ctx.max_workers)
    } else {
        1
    };
    let expected_workers = if ctx.num_partitions == 1 {
        fanout_workers
    } else {
        ctx.num_partitions
    };

    let mut scan = Scan::open_with_scheduler(
        plan,
        Arc::clone(query_plan.blueprint()),
        scheduler,
        OrderMode::Unordered,
    )
    .with_session(opener.session.clone())
    .with_expected_workers(expected_workers);
    if let Some(limit) = native_limit {
        scan = scan.with_row_limit(limit);
    }
    if let Some(priority_order) = priority_order {
        scan = scan.with_priority_order(priority_order);
    }

    Ok(InitializedTableScan::Active(Arc::new(
        build_active_table_scan(
            Arc::new(scan),
            io_poller,
            scan_dtype,
            stream_schema,
            residual_filter,
            leftover_projection,
            Arc::clone(&ctx.output_schema),
            opener.limit,
            first_location,
            first_path,
            None,
            fanout_workers,
        ),
    )))
}

#[expect(clippy::too_many_arguments)]
fn build_active_table_scan(
    scan: Arc<Scan>,
    io_poller: Arc<SharedIoPoller>,
    scan_dtype: DType,
    stream_schema: SchemaRef,
    residual_filter: Option<PhysicalExprRef>,
    leftover_projection: ProjectionExprs,
    output_schema: SchemaRef,
    limit: Option<u64>,
    error_location: String,
    residual_path: String,
    watch_single_file: Option<PartitionedFile>,
    fanout_workers: usize,
) -> ActiveTableScan {
    let stream_target_field = Field::new_struct("", stream_schema.fields().clone(), false);
    let native_limit = limit
        .filter(|_| residual_filter.is_none())
        .map(|limit| (limit, Arc::clone(&output_schema)));
    ActiveTableScan {
        scan,
        io_poller,
        scan_dtype,
        stream_schema,
        stream_target_field,
        output_schema,
        residual_filter,
        leftover_projection,
        error_location,
        residual_path,
        native_limit,
        watch_single_file,
        fanout_workers,
    }
}

fn spawn_fanout_workers<F>(
    rt: &TokioHandle,
    scan: Arc<Scan>,
    io_poller: Arc<SharedIoPoller>,
    output_dtype: DType,
    num_workers: usize,
    map_batch: F,
) -> BoxStream<'static, VortexResult<RecordBatch>>
where
    F: Fn(ArrayRef) -> VortexResult<RecordBatch> + Send + Sync + 'static,
{
    let (tx, rx) = mpsc::channel(num_workers * 2);
    let map_batch = Arc::new(map_batch);

    for _ in 0..num_workers {
        let scan_c = Arc::clone(&scan);
        let poller_c = Arc::clone(&io_poller);
        let dtype_c = output_dtype.clone();
        let map_c = Arc::clone(&map_batch);
        let mut tx_c = tx.clone();
        rt.spawn(async move {
            let worker = scan_c.worker();
            let mut stream = ScanV3ArrayStream::new(scan_c, worker, poller_c, dtype_c, false);
            while let Some(chunk) = stream.next().await {
                let batch = chunk.and_then(|arr| map_c(arr));
                if tx_c.send(batch).await.is_err() {
                    break;
                }
            }
        });
    }
    drop(tx);
    CancelOnDropStream { rx, scan }.boxed()
}

/// Parameters for opening a per-file Scan v3 stream over an opened [`VortexFile`] (fallback path).
pub(crate) struct ScanV3Request<F> {
    pub(crate) vxf: VortexFile,
    pub(crate) file_io: Arc<SharedV3FileIo>,
    pub(crate) object_identity: Option<ObjectIdentity>,
    pub(crate) segment_source: Arc<dyn SegmentSource>,
    pub(crate) shared_state: Arc<VortexSharedState>,
    pub(crate) query_plan: Arc<VortexQueryPlan>,
    pub(crate) output_dtype: DType,
    pub(crate) row_range: Option<Range<u64>>,
    pub(crate) selection: Option<Selection>,
    pub(crate) limit: Option<u64>,
    pub(crate) has_output_ordering: bool,
    pub(crate) priority_order: Option<PriorityOrder>,
    pub(crate) scan_concurrency: Option<usize>,
    pub(crate) num_partitions: usize,
    pub(crate) map_batch: F,
}

/// Cancels the shared multi-worker [`Scan`] if DataFusion drops the stream early (e.g., `LIMIT`).
struct CancelOnDropStream {
    rx: mpsc::Receiver<VortexResult<RecordBatch>>,
    scan: Arc<Scan>,
}

impl Drop for CancelOnDropStream {
    fn drop(&mut self) {
        self.scan.cancel();
    }
}

impl Stream for CancelOnDropStream {
    type Item = VortexResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.rx).poll_next(cx)
    }
}

/// Builds a per-file [`BoxStream`] of Arrow [`RecordBatch`]es powered by `scandal`.
pub(crate) fn open_v3_stream<F>(
    req: ScanV3Request<F>,
) -> VortexResult<BoxStream<'static, VortexResult<RecordBatch>>>
where
    F: Fn(ArrayRef) -> VortexResult<RecordBatch> + Send + Sync + 'static,
{
    let total_rows = req.vxf.row_count();
    let is_unpartitioned_file = req.row_range.is_none();
    let active_range = req.row_range.clone().unwrap_or(0..total_rows);
    if active_range.is_empty() {
        return Ok(stream::empty().boxed());
    }

    let selection_deletes = match req.selection.as_ref() {
        Some(sel) => {
            let sd = selection_to_deletes(sel, &active_range);
            if matches!(sd, SelectionDeletes::Empty) {
                return Ok(stream::empty().boxed());
            }
            sd
        }
        None => SelectionDeletes::KeepAll,
    };

    let scheduler = Arc::clone(&req.file_io.scheduler);
    let object_id = req.file_io.object_id;
    let io_poller = Arc::clone(&req.file_io.io_poller);

    let output_dtype = req.output_dtype;
    let query_plan = req.query_plan;

    let canonical_slots = Arc::clone(req.shared_state.canonical_slots());
    let plan = query_plan.lower_file_with_selection_and_identity(
        &req.vxf,
        req.vxf.session(),
        req.segment_source,
        object_id,
        req.object_identity,
        req.row_range,
        selection_deletes,
        req.shared_state,
    )?;

    let unit_hint = plan_unit_hint(&plan);
    let max_workers = req
        .scan_concurrency
        .filter(|&c| c > 0)
        .unwrap_or_else(|| get_available_parallelism().unwrap_or(1));
    let per_partition_workers = (max_workers / req.num_partitions.max(1)).max(1);
    let fanout_workers = if is_unpartitioned_file
        && !req.has_output_ordering
        && unit_hint > 1
        && (total_rows >= 65_536 || unit_hint >= 8)
        && per_partition_workers > 1
    {
        unit_hint.min(per_partition_workers)
    } else {
        1
    };

    let order_mode = if req.has_output_ordering {
        OrderMode::RowOrdered
    } else {
        OrderMode::Unordered
    };
    let blueprint = if query_plan.blueprint().skip_unselective_dynamic() {
        Arc::clone(query_plan.blueprint())
    } else {
        Arc::new(
            query_plan
                .blueprint()
                .as_ref()
                .clone()
                .with_skip_unselective_dynamic(true),
        )
    };
    let mut scan = Scan::open_with_scheduler(plan, blueprint, scheduler, order_mode)
        .with_session(req.vxf.session().clone())
        .with_canonical_slots(canonical_slots)
        .with_row_idx_offset(active_range.start)
        .with_expected_workers(fanout_workers);
    if let Some(limit) = req.limit {
        scan = scan.with_row_limit(limit);
    }
    if let Some(priority_order) = req.priority_order {
        scan = scan.with_priority_order(priority_order);
    }

    let scan = Arc::new(scan);
    if fanout_workers > 1
        && let Ok(rt) = TokioHandle::try_current()
    {
        return Ok(spawn_fanout_workers(
            &rt,
            scan,
            io_poller,
            output_dtype,
            fanout_workers,
            req.map_batch,
        ));
    }

    let worker = scan.worker();
    let map_batch = req.map_batch;
    Ok(
        ScanV3ArrayStream::new(scan, worker, io_poller, output_dtype, true)
            .map(move |chunk| chunk.and_then(&map_batch))
            .boxed(),
    )
}
