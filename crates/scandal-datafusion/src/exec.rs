//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema, SchemaRef, SortOptions};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
    apply_expression_roots,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::future::{BoxFuture, try_join_all};
use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::compile::{Blueprint, CompiledConjunct, DictPushdownEligibility, ZoneStats};
use scandal::host::{
    DynamicFilterSyncHook, DynamicValue, HostScanTelemetry, IoPumpMetrics, PartitionStream,
    SharedIoPump,
};
use scandal::io::{
    ByteRead, IoIntent, IoLimits, IoRequest, IoScheduler, IoScope, ObjectId, ObjectIdentity,
    ObjectSpec, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, ColMask,
    EvidenceSource, Field, FieldId, FieldMaskOps, IoCx, LeafNode, NumericalAggregateOpts, Plan,
    ReadBuffers, RowSet, SeekGranularity, ZoneBounds, ZoneMask,
};
use scandal::scan::{OrderMode, Scan};
use scandal_parquet::{
    ParquetBloomStore, ParquetLazyFileNode, ParquetMetadataLoader, ParquetPlanBuilder,
    ParquetSchemaMap, ParquetStatsExtractor,
};
use scandal_vortex::{
    DEFAULT_VORTEX_MORSEL_ROWS, VortexFileZoneSource, VortexLazyFileNode, VortexLowerCx,
    VortexLowererRegistry, VortexPlanBuilder, VortexSharedState, VortexZonePruner,
};
use tokio::sync::OnceCell;
use vortex_array::ArrayRef;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::{
    max::Max, min::Min, null_count::NullCount, sum::Sum, sum_v2::SumV2,
};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::serde::SerializedArray;
use vortex_array::stats::Stat;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_file::Footer;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED, Zoned};
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_session::VortexSession;

use crate::expr::{
    PushedPredicate, TranslatedFilter, build_dynamic_filter_hook_with_bounds,
    contains_dynamic_filter, extract_dynamic_field_ids, remap_physical_expr_to_table,
    translate_physical_expr,
};
use crate::provider::{
    CachedFileMetadata, CachedVortexZoneBounds, RegisteredMixedPartition, ScandalFormat,
    ScandalStorage, ScandalTableConfig, VortexZoneStatEntry, build_schema_statistics,
    drive_with_pump, register_mixed_partitions, register_storage_objects, vortex_to_df_err,
};

/// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ScandalExecTelemetry {
    /// Aggregated CPU / I/O / frontier timings and static/dynamic zone pruning counts across workers.
    pub scan: HostScanTelemetry,
    /// Shared I/O pump wake-to-dispatch lag, physical GETs, bytes read, and peak concurrency.
    pub pump: IoPumpMetrics,
}

#[derive(Debug)]
struct GlobalScanCounters {
    cpu_work_ns: Count,
    prev_cpu_work_ns: AtomicU64,
    io_blocked_ns: Count,
    prev_io_blocked_ns: AtomicU64,
    frontier_blocked_ns: Count,
    prev_frontier_blocked_ns: AtomicU64,
    zones_pruned_static: Count,
    prev_zones_pruned_static: AtomicU64,
    zones_pruned_dynamic: Count,
    prev_zones_pruned_dynamic: AtomicU64,
    physical_gets: Count,
    prev_physical_gets: AtomicU64,
    bytes_read: Count,
    prev_bytes_read: AtomicU64,
    io_pump_wake_lag_us: Gauge,
    max_in_flight: Gauge,
}

impl GlobalScanCounters {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            cpu_work_ns: MetricBuilder::new(metrics).global_counter("cpu_work_ns"),
            prev_cpu_work_ns: AtomicU64::new(0),
            io_blocked_ns: MetricBuilder::new(metrics).global_counter("io_blocked_ns"),
            prev_io_blocked_ns: AtomicU64::new(0),
            frontier_blocked_ns: MetricBuilder::new(metrics).global_counter("frontier_blocked_ns"),
            prev_frontier_blocked_ns: AtomicU64::new(0),
            zones_pruned_static: MetricBuilder::new(metrics).global_counter("zones_pruned_static"),
            prev_zones_pruned_static: AtomicU64::new(0),
            zones_pruned_dynamic: MetricBuilder::new(metrics)
                .global_counter("zones_pruned_dynamic"),
            prev_zones_pruned_dynamic: AtomicU64::new(0),
            physical_gets: MetricBuilder::new(metrics).global_counter("physical_gets"),
            prev_physical_gets: AtomicU64::new(0),
            bytes_read: MetricBuilder::new(metrics).global_counter("bytes_read"),
            prev_bytes_read: AtomicU64::new(0),
            io_pump_wake_lag_us: MetricBuilder::new(metrics).gauge("io_pump_wake_lag_us", 0),
            max_in_flight: MetricBuilder::new(metrics).gauge("max_in_flight", 0),
        }
    }

    fn sync_from(&self, scan_t: &HostScanTelemetry, pump_m: &IoPumpMetrics) {
        add_monotonic_delta(
            &self.cpu_work_ns,
            &self.prev_cpu_work_ns,
            scan_t.cpu_work_ns,
        );
        add_monotonic_delta(
            &self.io_blocked_ns,
            &self.prev_io_blocked_ns,
            scan_t.io_blocked_ns,
        );
        add_monotonic_delta(
            &self.frontier_blocked_ns,
            &self.prev_frontier_blocked_ns,
            scan_t.frontier_blocked_ns,
        );
        add_monotonic_delta(
            &self.zones_pruned_static,
            &self.prev_zones_pruned_static,
            scan_t.zones_pruned_static,
        );
        add_monotonic_delta(
            &self.zones_pruned_dynamic,
            &self.prev_zones_pruned_dynamic,
            scan_t.zones_pruned_dynamic,
        );
        add_monotonic_delta(
            &self.physical_gets,
            &self.prev_physical_gets,
            pump_m.physical_gets,
        );
        add_monotonic_delta(&self.bytes_read, &self.prev_bytes_read, pump_m.bytes_read);
        self.io_pump_wake_lag_us
            .set(usize::try_from(pump_m.max_wake_lag_us()).unwrap_or(usize::MAX));
        self.max_in_flight.set(pump_m.max_in_flight_reads);
    }
}

fn add_monotonic_delta(counter: &Count, prev_slot: &AtomicU64, latest: u64) {
    let mut cur = prev_slot.load(Ordering::Acquire);
    while latest > cur {
        match prev_slot.compare_exchange_weak(cur, latest, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                let delta = usize::try_from(latest - cur).unwrap_or(usize::MAX);
                counter.add(delta);
                return;
            }
            Err(actual) => cur = actual,
        }
    }
}

struct SharedScanState {
    scan: Arc<Scan>,
    pump: Arc<SharedIoPump>,
    hook: Option<DynamicFilterSyncHook>,
    _announce_scope: Option<IoScope>,
}

impl fmt::Debug for SharedScanState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedScanState")
            .field("has_hook", &self.hook.is_some())
            .finish_non_exhaustive()
    }
}

/// DataFusion 56 [`ExecutionPlan`] leaf scan backed by `scandal`.
#[derive(Debug)]
pub struct ScandalExec {
    format: ScandalFormat,
    storage: ScandalStorage,
    table_schema: SchemaRef,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    pushed_predicates: Vec<PushedPredicate>,
    has_inexact_pushed_filter: bool,
    dynamic_filters: Vec<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    output_partitions: usize,
    total_rows: u64,
    total_bytes: u64,
    lazy_files: bool,
    zone_sort_order: Option<(FieldId, SortOptions)>,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
    cached_files: Option<Arc<[CachedFileMetadata]>>,
    config: ScandalTableConfig,
    vortex_session: VortexSession,
    cache: Arc<PlanProperties>,
    shared_state: Arc<OnceCell<SharedScanState>>,
    metrics: ExecutionPlanMetricsSet,
    global_counters: Arc<GlobalScanCounters>,
}

impl ScandalExec {
    /// Constructs a [`ScandalExec`] over `storage` with initial projection, filters, and limit.
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        format: ScandalFormat,
        storage: ScandalStorage,
        table_schema: SchemaRef,
        projection: Vec<usize>,
        pushed_predicates: Vec<PushedPredicate>,
        limit: Option<usize>,
        output_partitions: usize,
        total_rows: u64,
        total_bytes: u64,
        config: ScandalTableConfig,
        vortex_session: VortexSession,
    ) -> DFResult<Self> {
        let mut proj_fields = Vec::with_capacity(projection.len());
        for &idx in &projection {
            let field = table_schema.fields().get(idx).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Projection index {idx} out of bounds for schema with {} fields",
                    table_schema.fields().len()
                ))
            })?;
            proj_fields.push(Arc::clone(field));
        }
        let mut sorted_unique = projection.clone();
        sorted_unique.sort_unstable();
        sorted_unique.dedup();
        let mut perm_vec = Vec::with_capacity(projection.len());
        for &idx in &projection {
            let pos = sorted_unique.binary_search(&idx).unwrap_or(0);
            perm_vec.push(pos);
        }
        let is_identity_perm = projection.len() == sorted_unique.len()
            && perm_vec.iter().enumerate().all(|(i, &p)| i == p);
        let col_perm: Arc<[usize]> = Arc::from(perm_vec);

        let projected_schema = Arc::new(Schema::new_with_metadata(
            proj_fields,
            table_schema.metadata().clone(),
        ));
        let partitions = output_partitions.max(1);
        let cache = Arc::new(build_plan_properties(&projected_schema, partitions));
        let metrics = ExecutionPlanMetricsSet::new();
        let global_counters = Arc::new(GlobalScanCounters::new(&metrics));

        Ok(Self {
            format,
            storage,
            table_schema,
            projected_schema,
            projection,
            col_perm,
            is_identity_perm,
            pushed_predicates,
            has_inexact_pushed_filter: false,
            dynamic_filters: Vec::new(),
            limit,
            output_partitions: partitions,
            total_rows,
            total_bytes,
            lazy_files: false,
            zone_sort_order: None,
            file_int_bounds: Arc::new(FxHashMap::default()),
            cached_files: None,
            config,
            vortex_session,
            cache,
            shared_state: Arc::new(OnceCell::new()),
            metrics,
            global_counters,
        })
    }

    /// Marks whether an initial filter pushed down via [`ScandalTableProvider`](crate::ScandalTableProvider)
    /// was inexact (preventing `with_fetch` from truncating rows before DataFusion's residual `FilterExec`).
    #[must_use]
    pub const fn with_has_inexact_pushed_filter(mut self, has_inexact: bool) -> Self {
        self.has_inexact_pushed_filter = has_inexact;
        self
    }

    /// Attaches exact non-null integer `[min, max]` bounds per column to elide tautological runtime bounds.
    #[must_use]
    pub fn with_file_int_bounds(mut self, bounds: Arc<FxHashMap<FieldId, (i64, i64)>>) -> Self {
        self.file_int_bounds = bounds;
        self
    }

    /// Attaches pre-parsed file footers & zone-index segments cached at table registration.
    #[must_use]
    pub fn with_cached_metadata(mut self, cached_files: Option<Arc<[CachedFileMetadata]>>) -> Self {
        self.cached_files = cached_files;
        self
    }

    /// Marks this scan as backed by unopened lazy small files (`Plan::Lazy` footer expansion).
    #[must_use]
    pub const fn with_lazy_files(mut self, lazy_files: bool) -> Self {
        self.lazy_files = lazy_files;
        self
    }

    /// Configures best-first TopK zone ordering `(sort_col, sort_options)` (`TopKZoneOrderRule`).
    #[must_use]
    pub fn with_zone_sort_order(self, col: FieldId, options: SortOptions) -> Self {
        self.clone_with_zone_sort_order(col, options)
    }

    /// Clones this `ScandalExec` with best-first TopK zone ordering `(sort_col, sort_options)`.
    #[must_use]
    pub fn clone_with_zone_sort_order(&self, col: FieldId, options: SortOptions) -> Self {
        self.clone_with_zone_sort_and_partitions(col, options, self.output_partitions)
    }

    /// Clones this `ScandalExec` clearing any transient `HashJoinExec` dynamic filters (`SortedProbeJoinRule`).
    #[must_use]
    pub fn clone_clean_for_probe(&self) -> Self {
        let mut next = self.fresh_clone();
        next.dynamic_filters.clear();
        next
    }

    /// Clones this `ScandalExec` with best-first TopK zone ordering and `output_partitions`.
    #[must_use]
    pub fn clone_with_zone_sort_and_partitions(
        &self,
        col: FieldId,
        options: SortOptions,
        output_partitions: usize,
    ) -> Self {
        let mut next = self.fresh_clone();
        let p = output_partitions.max(1);
        next.zone_sort_order = Some((col, options));
        if p != next.output_partitions {
            next.output_partitions = p;
            next.cache = Arc::new(build_plan_properties(&next.projected_schema, p));
        }
        next
    }

    /// Returns a live [`ScandalExecTelemetry`] snapshot (`HostScanTelemetry` + `IoPumpMetrics`),
    /// or `Default` if execution has not yet started.
    #[must_use]
    pub fn telemetry(&self) -> ScandalExecTelemetry {
        let Some(state) = self.shared_state.get() else {
            return ScandalExecTelemetry::default();
        };
        let scan = state.scan.telemetry();
        let pump = state.pump.metrics();
        self.global_counters.sync_from(&scan, &pump);
        ScandalExecTelemetry { scan, pump }
    }

    /// Backing file format (`Vortex` or `Parquet`).
    #[must_use]
    pub const fn format(&self) -> ScandalFormat {
        self.format
    }

    /// Backing storage specification.
    #[must_use]
    pub const fn storage(&self) -> &ScandalStorage {
        &self.storage
    }

    /// Full unprojected Arrow table schema.
    #[must_use]
    pub const fn table_schema(&self) -> &SchemaRef {
        &self.table_schema
    }

    /// Projected table column indices.
    #[must_use]
    pub fn projection(&self) -> &[usize] {
        &self.projection
    }

    /// Optional pushed-down row limit (`fetch`).
    #[must_use]
    pub const fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Number of DataFusion output partitions.
    #[must_use]
    pub const fn output_partitions(&self) -> usize {
        self.output_partitions
    }

    /// Total pre-known row count (`0` when `is_lazy_files()`).
    #[must_use]
    pub const fn total_rows(&self) -> u64 {
        self.total_rows
    }

    /// Total pre-known byte size.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Returns `true` if backed by unopened lazy files (`try_from_lazy_files`).
    #[must_use]
    pub const fn is_lazy_files(&self) -> bool {
        self.lazy_files
    }

    /// Returns `true` if any pushed static predicate is inexact.
    #[must_use]
    pub const fn has_inexact_pushed_filter(&self) -> bool {
        self.has_inexact_pushed_filter
    }

    /// Optional TopK best-first zone sort order `(FieldId, SortOptions)`.
    #[must_use]
    pub const fn zone_sort_order(&self) -> Option<(FieldId, SortOptions)> {
        self.zone_sort_order
    }

    /// Pre-parsed file footers & zone-index cache, if present.
    #[must_use]
    pub const fn cached_metadata(&self) -> Option<&Arc<[CachedFileMetadata]>> {
        self.cached_files.as_ref()
    }

    /// Configured `VortexSession`.
    #[must_use]
    pub const fn vortex_session(&self) -> &VortexSession {
        &self.vortex_session
    }

    /// Configured [`ScandalTableConfig`].
    #[must_use]
    pub const fn config(&self) -> &ScandalTableConfig {
        &self.config
    }

    /// Static predicates pushed down into this scan.
    #[must_use]
    pub fn pushed_predicates(&self) -> &[PushedPredicate] {
        &self.pushed_predicates
    }

    /// Runtime `DynamicFilterPhysicalExpr`s attached to this scan.
    #[must_use]
    pub fn dynamic_filters(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.dynamic_filters
    }

    fn fresh_clone(&self) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        let global_counters = Arc::new(GlobalScanCounters::new(&metrics));
        Self {
            format: self.format,
            storage: self.storage.clone(),
            table_schema: Arc::clone(&self.table_schema),
            projected_schema: Arc::clone(&self.projected_schema),
            projection: self.projection.clone(),
            col_perm: Arc::clone(&self.col_perm),
            is_identity_perm: self.is_identity_perm,
            pushed_predicates: self.pushed_predicates.clone(),
            has_inexact_pushed_filter: self.has_inexact_pushed_filter,
            dynamic_filters: self.dynamic_filters.iter().map(Arc::clone).collect(),
            limit: self.limit,
            output_partitions: self.output_partitions,
            total_rows: self.total_rows,
            total_bytes: self.total_bytes,
            lazy_files: self.lazy_files,
            zone_sort_order: self.zone_sort_order,
            file_int_bounds: Arc::clone(&self.file_int_bounds),
            cached_files: self.cached_files.as_ref().map(Arc::clone),
            config: self.config.clone(),
            vortex_session: self.vortex_session.clone(),
            cache: Arc::clone(&self.cache),
            shared_state: Arc::new(OnceCell::new()),
            metrics,
            global_counters,
        }
    }

    /// Lowers all backing files/partitions into a root [`Plan`] + [`IoScheduler`] + [`SharedIoPump`],
    /// attaching per-zone statistics for `extra_zone_cols` and optionally using 1-zone morsels.
    pub(crate) async fn open_plan_with_zone_cols(
        &self,
        extra_zone_cols: &[FieldId],
        one_zone_per_morsel: bool,
    ) -> DFResult<(
        Arc<Plan>,
        Arc<Blueprint>,
        ColMask,
        Arc<IoScheduler>,
        Arc<SharedIoPump>,
        bool,
    )> {
        let mut zone_cols = extra_zone_cols.to_vec();
        if let Some((sort_col, _)) = self.zone_sort_order
            && !zone_cols.contains(&sort_col)
        {
            zone_cols.push(sort_col);
        }
        zone_cols.sort_unstable();
        zone_cols.dedup();

        let one_zone = one_zone_per_morsel || self.zone_sort_order.is_some();

        let schema_fallback_dtype = self
            .vortex_session
            .arrow()
            .from_arrow_schema(self.table_schema.as_ref())
            .unwrap_or(DType::Null);

        let initial_filter =
            PushedPredicate::bind_conjunction(&self.pushed_predicates, &schema_fallback_dtype)
                .map_err(vortex_to_df_err)?;
        let proj_ids: Vec<FieldId> = self.projection.iter().copied().map(FieldId).collect();
        let proj_mask = ColMask::from_indices(proj_ids);
        let mut blueprint = Arc::new(
            Blueprint::compile(&schema_fallback_dtype, initial_filter, proj_mask.clone())
                .map_err(vortex_to_df_err)?,
        );

        let mut open_cols = blueprint.masks.total_cols.clone();
        if !zone_cols.is_empty()
            && let Some(existing) = open_cols.indices()
        {
            let mut merged = existing.to_vec();
            merged.extend_from_slice(&zone_cols);
            open_cols = ColMask::from_indices(merged);
        }

        let effective_limits =
            if self.storage.is_local() && self.config.io_limits == IoLimits::default() {
                IoLimits::unlimited()
            } else {
                self.config.io_limits
            };
        let scheduler = Arc::new(IoScheduler::new(
            effective_limits,
            self.config.build_budget(),
        ));
        let coalesce = self.config.effective_coalesce(&self.storage);
        let is_cloud_coalesced = coalesce.is_some_and(|c| c.distance >= 512 * 1024);

        let (pump, all_file_plans) =
            if self.lazy_files {
                self.expand_lazy_files_bounded(
                    &scheduler,
                    coalesce,
                    &blueprint,
                    &open_cols,
                    &zone_cols,
                    one_zone,
                    is_cloud_coalesced,
                    &schema_fallback_dtype,
                )
                .await?
            } else {
                match &self.storage {
                    ScandalStorage::Mixed { store, partitions } => {
                        let (io_driver, reg_parts) =
                            register_mixed_partitions(store, partitions, &scheduler, coalesce);
                        let pump = SharedIoPump::new(
                            Arc::clone(&scheduler),
                            io_driver,
                            self.config.io_pump_mode,
                        );
                        let filter_mask = eligible_dict_pushdown_cols(&blueprint.conjuncts);
                        let open_futs = reg_parts.into_iter().map(|reg| {
                            let sched = Arc::clone(&scheduler);
                            let pmp = Arc::clone(&pump);
                            let sess = self.vortex_session.clone();
                            let bp = Arc::clone(&blueprint);
                            let cols_for_open = open_cols.clone();
                            let f_mask = filter_mask.clone();
                            let cfg_morsel = self.config.target_morsel_rows;
                            #[cfg(feature = "iceberg")]
                            let fb_dtype = schema_fallback_dtype.clone();
                            async move {
                                let io_scope = sched.scope();
                                let mut io_session = sched.session(&io_scope);
                                let mut io_cx = IoCx::new(&sched, &mut io_session, Some(&io_scope));
                                let target_rows = if is_cloud_coalesced {
                                    cfg_morsel
                                } else {
                                    Some(cfg_morsel.unwrap_or(DEFAULT_VORTEX_MORSEL_ROWS))
                                };
                                match reg {
                                    RegisteredMixedPartition::Parquet { object_id, size } => {
                                        let builder = ParquetPlanBuilder::new(sess, object_id)
                                            .with_dict_pushdown_cols(f_mask)
                                            .with_target_morsel_rows(if one_zone {
                                                Some(1)
                                            } else {
                                                cfg_morsel
                                            });
                                        drive_with_pump(
                                            builder.open_pruned(
                                                size.unwrap_or(0),
                                                &cols_for_open,
                                                &bp.conjuncts,
                                                &mut io_cx,
                                            ),
                                            &pmp,
                                        )
                                        .await
                                        .map_err(vortex_to_df_err)
                                    }
                                    RegisteredMixedPartition::Vortex { object_id, size } => {
                                        let builder = VortexPlanBuilder::new(sess, object_id)
                                            .with_target_morsel_rows(target_rows);
                                        let (_, plan) = drive_with_pump(
                                            builder.open_pruned_sans_io(
                                                size,
                                                &bp.conjuncts,
                                                &mut io_cx,
                                            ),
                                            &pmp,
                                        )
                                        .await
                                        .map_err(vortex_to_df_err)?;
                                        Ok::<Arc<Plan>, DataFusionError>(plan)
                                    }
                                    #[cfg(feature = "iceberg")]
                                    RegisteredMixedPartition::Iceberg {
                                        entry,
                                        data_object_id,
                                        data_size,
                                        dv_object_id,
                                    } => drive_with_pump(
                                        crate::iceberg::open_iceberg_partition(
                                            &entry,
                                            data_object_id,
                                            data_size,
                                            dv_object_id,
                                            &cols_for_open,
                                            f_mask,
                                            &bp.conjuncts,
                                            if is_cloud_coalesced {
                                                cfg_morsel
                                            } else {
                                                target_rows
                                            },
                                            fb_dtype,
                                            &sess,
                                            &mut io_cx,
                                        ),
                                        &pmp,
                                    )
                                    .await
                                    .map_err(vortex_to_df_err),
                                    #[cfg(feature = "orc")]
                                    RegisteredMixedPartition::Orc { object_id, size } => {
                                        drive_with_pump(
                                            crate::orc::open_orc_stripe(
                                                object_id,
                                                size,
                                                &bp.conjuncts,
                                                &mut io_cx,
                                            ),
                                            &pmp,
                                        )
                                        .await
                                        .map_err(vortex_to_df_err)
                                    }
                                }
                            }
                        });
                        let plans = try_join_all(open_futs).await?;
                        (pump, plans)
                    }
                    ScandalStorage::LocalFiles { .. } | ScandalStorage::ObjectStore { .. } => {
                        let (io_driver, obj_specs) =
                            register_storage_objects(&self.storage, &scheduler, coalesce)
                                .map_err(vortex_to_df_err)?;
                        let pump = SharedIoPump::new(
                            Arc::clone(&scheduler),
                            io_driver,
                            self.config.io_pump_mode,
                        );
                        let open_futs =
                            obj_specs
                                .iter()
                                .enumerate()
                                .map(|(file_idx, &(obj_id, file_len))| {
                                    let sched = Arc::clone(&scheduler);
                                    let pmp = Arc::clone(&pump);
                                    let sess = self.vortex_session.clone();
                                    let bp = Arc::clone(&blueprint);
                                    let cols_for_open = open_cols.clone();
                                    let dyn_cols = zone_cols.clone();
                                    let cfg_morsel = self.config.target_morsel_rows;
                                    let fmt = self.format;
                                    let cached_item = self
                                        .cached_files
                                        .as_ref()
                                        .and_then(|arr| arr.get(file_idx).cloned());
                                    async move {
                                        let io_scope = sched.scope();
                                        let mut io_session = sched.session(&io_scope);
                                        let mut io_cx =
                                            IoCx::new(&sched, &mut io_session, Some(&io_scope));
                                        match fmt {
                                    ScandalFormat::Parquet => {
                                        let len = file_len.unwrap_or(0);
                                        let mut builder =
                                            ParquetPlanBuilder::new(sess.clone(), obj_id)
                                                .with_dict_pushdown_cols(
                                                    eligible_dict_pushdown_cols(&bp.conjuncts),
                                                );
                                        if one_zone {
                                            builder = builder.with_target_morsel_rows(Some(1));
                                        } else if let Some(rows) = cfg_morsel {
                                            builder = builder.with_target_morsel_rows(Some(rows));
                                        } else if is_cloud_coalesced {
                                            builder = builder.with_target_morsel_rows(None);
                                        }
                                        if let Some(CachedFileMetadata::Parquet {
                                            metadata,
                                            schema_map,
                                        }) = cached_item
                                        {
                                            drive_with_pump(
                                                build_parquet_from_cached(
                                                    builder,
                                                    obj_id,
                                                    len,
                                                    metadata,
                                                    schema_map,
                                                    &bp.conjuncts,
                                                    &sess,
                                                    &mut io_cx,
                                                ),
                                                &pmp,
                                            )
                                            .await
                                            .map_err(vortex_to_df_err)
                                        } else {
                                            drive_with_pump(
                                                builder.open_pruned(
                                                    len,
                                                    &cols_for_open,
                                                    &bp.conjuncts,
                                                    &mut io_cx,
                                                ),
                                                &pmp,
                                            )
                                            .await
                                            .map_err(vortex_to_df_err)
                                        }
                                    }
                                    ScandalFormat::Vortex => {
                                        let target_rows = match cfg_morsel {
                                            Some(rows) => Some(rows),
                                            None if is_cloud_coalesced => None,
                                            None => Some(DEFAULT_VORTEX_MORSEL_ROWS),
                                        };
                                        if let Some(CachedFileMetadata::Vortex {
                                            footer,
                                            zone_segments,
                                            decoded_zone_bounds,
                                        }) = cached_item
                                        {
                                            drive_with_pump(
                                                build_vortex_from_cached(
                                                    &footer,
                                                    &zone_segments,
                                                    Some(&decoded_zone_bounds),
                                                    obj_id,
                                                    &sess,
                                                    &bp.conjuncts,
                                                    &dyn_cols,
                                                    target_rows,
                                                    one_zone,
                                                    &mut io_cx,
                                                ),
                                                &pmp,
                                            )
                                            .await
                                            .map_err(vortex_to_df_err)
                                        } else {
                                            let builder =
                                                VortexPlanBuilder::new(sess.clone(), obj_id)
                                                    .with_target_morsel_rows(target_rows);
                                            let (footer, static_plan) = drive_with_pump(
                                                builder.open_pruned_sans_io(
                                                    file_len,
                                                    &bp.conjuncts,
                                                    &mut io_cx,
                                                ),
                                                &pmp,
                                            )
                                            .await
                                            .map_err(vortex_to_df_err)?;

                                            if dyn_cols.is_empty() || static_plan.row_count() == 0 {
                                                return Ok(static_plan);
                                            }

                                            drive_with_pump(
                                                wrap_vortex_dynamic_zones(
                                                    &footer,
                                                    &FxHashMap::default(),
                                                    None,
                                                    obj_id,
                                                    &sess,
                                                    &bp.conjuncts,
                                                    &dyn_cols,
                                                    target_rows,
                                                    one_zone,
                                                    &mut io_cx,
                                                ),
                                                &pmp,
                                            )
                                            .await
                                            .map_err(vortex_to_df_err)
                                        }
                                    }
                                    #[cfg(feature = "orc")]
                                    ScandalFormat::Orc => drive_with_pump(
                                        crate::orc::open_orc_stripe(
                                            obj_id,
                                            file_len,
                                            &bp.conjuncts,
                                            &mut io_cx,
                                        ),
                                        &pmp,
                                    )
                                    .await
                                    .map_err(vortex_to_df_err),
                                    #[cfg(feature = "iceberg")]
                                    ScandalFormat::Iceberg => Err(DataFusionError::Internal(
                                        "Iceberg partitions must use ScandalStorage::Mixed"
                                            .to_string(),
                                    )),
                                    ScandalFormat::Mixed => Err(DataFusionError::Internal(
                                        "Mixed format must use ScandalStorage::Mixed".to_string(),
                                    )),
                                }
                                    }
                                });
                        let plans = try_join_all(open_futs).await?;
                        (pump, plans)
                    }
                }
            };

        let fallback_dtype = all_file_plans
            .first()
            .and_then(|p| infer_plan_dtype(p).ok())
            .unwrap_or_else(|| schema_fallback_dtype.clone());
        let mut live_file_plans: Vec<Arc<Plan>> = all_file_plans
            .into_iter()
            .filter(|p| p.row_count() > 0)
            .collect();
        let mut root_plan = if live_file_plans.is_empty() {
            Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
                dtype: fallback_dtype,
            })))
        } else if live_file_plans.len() == 1
            && let Some(only) = live_file_plans.pop()
        {
            only
        } else {
            let total_plan_rows: u64 = live_file_plans.iter().map(|p| p.row_count()).sum();
            let dtype = live_file_plans
                .first()
                .and_then(|p| infer_plan_dtype(p).ok())
                .unwrap_or(fallback_dtype);
            Arc::new(Plan::Concat {
                row_count: total_plan_rows,
                dtype,
                children: live_file_plans,
            })
        };

        if let Ok(actual_dtype) = infer_plan_dtype(&root_plan)
            && actual_dtype != schema_fallback_dtype
        {
            let rebound_filter =
                PushedPredicate::bind_conjunction(&self.pushed_predicates, &actual_dtype)
                    .map_err(vortex_to_df_err)?;
            blueprint = Arc::new(
                Blueprint::compile(&actual_dtype, rebound_filter, proj_mask)
                    .map_err(vortex_to_df_err)?,
            );
        }

        if let Some((sort_col, sort_opts)) = self.zone_sort_order {
            root_plan =
                reorder_plan_zones_for_topk(root_plan, sort_col, sort_opts, &scheduler, &pump)
                    .await;
        }

        Ok((
            root_plan,
            blueprint,
            open_cols,
            scheduler,
            pump,
            is_cloud_coalesced,
        ))
    }

    #[expect(clippy::too_many_arguments)]
    async fn expand_lazy_files_bounded(
        &self,
        scheduler: &Arc<IoScheduler>,
        coalesce: Option<scandal::io::CoalesceConfig>,
        blueprint: &Arc<Blueprint>,
        open_cols: &ColMask,
        zone_cols: &[FieldId],
        one_zone: bool,
        is_cloud_coalesced: bool,
        schema_fallback_dtype: &DType,
    ) -> DFResult<(Arc<SharedIoPump>, Vec<Arc<Plan>>)> {
        let max_conc = self.config.lazy_footer_concurrency.max(1);
        match &self.storage {
            ScandalStorage::ObjectStore { store, objects } => {
                let rt_handle = tokio::runtime::Handle::try_current().ok();
                let driver = Arc::new(scandal::host::ObjectStoreDriver::new(
                    Arc::clone(store),
                    rt_handle,
                ));
                let io_driver: Arc<dyn scandal::host::HostIoDriver> =
                    Arc::clone(&driver) as Arc<dyn scandal::host::HostIoDriver>;
                let pump =
                    SharedIoPump::new(Arc::clone(scheduler), io_driver, self.config.io_pump_mode);

                let total = objects.len();
                let mut ordered: Vec<Option<Arc<Plan>>> = vec![None; total];
                let mut futs = FuturesUnordered::new();
                let mut next_idx = 0usize;

                while next_idx < total || !futs.is_empty() {
                    while next_idx < total && futs.len() < max_conc {
                        let idx = next_idx;
                        next_idx += 1;
                        let entry = objects[idx].clone();
                        let st = Arc::clone(store);
                        let drv = Arc::clone(&driver);
                        let sched = Arc::clone(scheduler);
                        let pmp = Arc::clone(&pump);
                        let sess = self.vortex_session.clone();
                        let bp = Arc::clone(blueprint);
                        let cols = open_cols.clone();
                        let z_cols = zone_cols.to_vec();
                        let fmt = self.format;
                        let fb_dt = schema_fallback_dtype.clone();
                        let cfg_morsel = self.config.target_morsel_rows;
                        futs.push(async move {
                            let resolved_len = match entry.size {
                                Some(sz) => Some(sz),
                                None if fmt == ScandalFormat::Parquet => {
                                    let meta = st
                                        .head(&entry.path)
                                        .await
                                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                                    Some(meta.size)
                                }
                                None => None,
                            };
                            let obj_id = sched.register(ObjectSpec::new(
                                ObjectIdentity::named(entry.path.as_ref()),
                                128,
                                coalesce,
                                resolved_len,
                            ));
                            drv.register_path(obj_id, entry.path);
                            let plan = expand_single_lazy_file(
                                fmt,
                                obj_id,
                                resolved_len,
                                &sched,
                                &pmp,
                                &sess,
                                &bp,
                                &cols,
                                &z_cols,
                                cfg_morsel,
                                one_zone,
                                is_cloud_coalesced,
                                &fb_dt,
                            )
                            .await?;
                            Ok::<(usize, Arc<Plan>), DataFusionError>((idx, plan))
                        });
                    }
                    if let Some(res) = futs.next().await {
                        let (idx, plan) = res?;
                        ordered[idx] = Some(plan);
                    }
                }
                let plans = ordered.into_iter().flatten().collect();
                Ok((pump, plans))
            }
            ScandalStorage::LocalFiles { files } => {
                let (io_driver, obj_specs) =
                    register_storage_objects(&self.storage, scheduler, coalesce)
                        .map_err(vortex_to_df_err)?;
                let pump =
                    SharedIoPump::new(Arc::clone(scheduler), io_driver, self.config.io_pump_mode);
                let total = obj_specs.len().min(files.len());
                let mut ordered: Vec<Option<Arc<Plan>>> = vec![None; total];
                let mut futs = FuturesUnordered::new();
                let mut next_idx = 0usize;

                while next_idx < total || !futs.is_empty() {
                    while next_idx < total && futs.len() < max_conc {
                        let idx = next_idx;
                        next_idx += 1;
                        let (obj_id, file_len) = obj_specs[idx];
                        let sched = Arc::clone(scheduler);
                        let pmp = Arc::clone(&pump);
                        let sess = self.vortex_session.clone();
                        let bp = Arc::clone(blueprint);
                        let cols = open_cols.clone();
                        let z_cols = zone_cols.to_vec();
                        let fmt = self.format;
                        let fb_dt = schema_fallback_dtype.clone();
                        let cfg_morsel = self.config.target_morsel_rows;
                        futs.push(async move {
                            let plan = expand_single_lazy_file(
                                fmt,
                                obj_id,
                                file_len,
                                &sched,
                                &pmp,
                                &sess,
                                &bp,
                                &cols,
                                &z_cols,
                                cfg_morsel,
                                one_zone,
                                is_cloud_coalesced,
                                &fb_dt,
                            )
                            .await?;
                            Ok::<(usize, Arc<Plan>), DataFusionError>((idx, plan))
                        });
                    }
                    if let Some(res) = futs.next().await {
                        let (idx, plan) = res?;
                        ordered[idx] = Some(plan);
                    }
                }
                let plans = ordered.into_iter().flatten().collect();
                Ok((pump, plans))
            }
            ScandalStorage::Mixed { .. } => Err(DataFusionError::Plan(
                "Lazy small-file expansion is supported on ObjectStore and LocalFiles".to_string(),
            )),
        }
    }

    async fn init_shared_state(&self) -> DFResult<SharedScanState> {
        let dyn_field_ids = extract_dynamic_field_ids(
            &self.dynamic_filters,
            &self.projection,
            self.table_schema.as_ref(),
        );
        let (root_plan, blueprint, open_cols, scheduler, pump, is_cloud_coalesced) =
            self.open_plan_with_zone_cols(&dyn_field_ids, false).await?;

        let should_announce = (is_cloud_coalesced || self.format == ScandalFormat::Parquet)
            && self.limit.is_none()
            && self.zone_sort_order.is_none();
        let announce_scope = if should_announce {
            let scope = scheduler.scope();
            let mut announce_session = scheduler.session(&scope);
            let _ = match self.format {
                ScandalFormat::Vortex => VortexPlanBuilder::announce_plan_reads(
                    &root_plan,
                    &open_cols,
                    &scheduler,
                    &mut announce_session,
                    &scope,
                ),
                _ => announce_generic_plan_reads(
                    &root_plan,
                    &open_cols,
                    &scheduler,
                    &mut announce_session,
                    &scope,
                ),
            };
            Some(scope)
        } else {
            None
        };

        let mut scan = Scan::open_with_scheduler(
            root_plan,
            blueprint,
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        )
        .with_session(self.vortex_session.clone());
        if let Some(lim) = self.limit {
            scan = scan.with_row_limit(u64::try_from(lim).unwrap_or(u64::MAX));
        }
        let scan = Arc::new(scan);

        let hook = if self.dynamic_filters.is_empty() {
            None
        } else {
            let raw_dyn: Vec<Arc<dyn PhysicalExpr>> =
                self.dynamic_filters.iter().map(Arc::clone).collect();
            let proj_arc: Arc<[usize]> = Arc::from(self.projection.as_slice());
            let h = build_dynamic_filter_hook_with_bounds(
                raw_dyn,
                proj_arc,
                Arc::clone(&self.table_schema),
                Arc::clone(&self.file_int_bounds),
            );
            h(scan.runtime_filter());
            Some(h)
        };

        Ok(SharedScanState {
            scan,
            pump,
            hook,
            _announce_scope: announce_scope,
        })
    }
}

impl DisplayAs for ScandalExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalExec: format={:?}, files={}, partitions={}, projection=[",
            self.format,
            self.storage.num_files(),
            self.output_partitions,
        )?;
        for (i, &col_idx) in self.projection.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            if let Some(field) = self.table_schema.fields().get(col_idx) {
                write!(f, "{}", field.name())?;
            } else {
                write!(f, "{col_idx}")?;
            }
        }
        write!(f, "]")?;
        if !self.pushed_predicates.is_empty() {
            write!(f, ", filters={}", self.pushed_predicates.len())?;
        }
        if !self.dynamic_filters.is_empty() {
            write!(f, ", dynamic_filters={}", self.dynamic_filters.len())?;
        }
        if let Some(lim) = self.limit {
            write!(f, ", fetch={lim}")?;
        }
        if self.lazy_files {
            write!(f, ", lazy=true")?;
        }
        if let Some((col, opts)) = self.zone_sort_order {
            let dir = if opts.descending { "DESC" } else { "ASC" };
            if let Some(field) = self.table_schema.fields().get(col.0) {
                write!(f, ", zone_order={}({dir})", field.name())?;
            } else {
                write!(f, ", zone_order=#{}({dir})", col.0)?;
            }
        }
        Ok(())
    }
}

impl ExecutionPlan for ScandalExec {
    fn name(&self) -> &'static str {
        "ScandalExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        apply_expression_roots(&self.dynamic_filters, f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
            ));
        }
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.fresh_clone()))
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        _config: &ConfigOptions,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let next_p = target_partitions.max(1);
        if next_p == self.output_partitions {
            return Ok(None);
        }
        if self.storage.is_local()
            && self.total_bytes > 0
            && self.total_bytes < 512 * 1024
            && next_p > self.output_partitions
        {
            return Ok(None);
        }
        let mut copy = self.fresh_clone();
        copy.output_partitions = next_p;
        copy.cache = Arc::new(build_plan_properties(&copy.projected_schema, next_p));
        Ok(Some(Arc::new(copy)))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        if limit.is_some() && (self.has_inexact_pushed_filter || !self.dynamic_filters.is_empty()) {
            return None;
        }
        let mut copy = self.fresh_clone();
        copy.limit = limit;
        Some(Arc::new(copy))
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DFResult<FilterDescription> {
        Ok(FilterDescription::all_unsupported(&parent_filters, &[]))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if child_pushdown_result.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        let mut updated = self.fresh_clone();
        let mut changed = false;
        let mut results = Vec::with_capacity(child_pushdown_result.parent_filters.len());

        for item in child_pushdown_result.parent_filters {
            let expr = item.filter;
            if contains_dynamic_filter(&expr) {
                if updated.limit.is_none()
                    && remap_physical_expr_to_table(
                        &expr,
                        &updated.projection,
                        updated.table_schema.as_ref(),
                    )
                    .is_some()
                {
                    updated.dynamic_filters.push(expr);
                    changed = true;
                }
                results.push(PushedDown::No);
                continue;
            }

            match translate_physical_expr(
                &expr,
                &updated.projection,
                updated.table_schema.as_ref(),
                &updated.vortex_session,
            ) {
                TranslatedFilter::Exact(pred) => {
                    if !updated.pushed_predicates.contains(&pred) {
                        updated.pushed_predicates.push(pred);
                    }
                    changed = true;
                    results.push(PushedDown::Yes);
                }
                TranslatedFilter::Inexact(pred) if updated.limit.is_none() => {
                    if !updated.pushed_predicates.contains(&pred) {
                        updated.pushed_predicates.push(pred);
                    }
                    updated.has_inexact_pushed_filter = true;
                    changed = true;
                    results.push(PushedDown::No);
                }
                TranslatedFilter::Inexact(_) | TranslatedFilter::Unsupported => {
                    results.push(PushedDown::No);
                }
            }
        }

        let mut prop = FilterPushdownPropagation::with_parent_pushdown_result(results);
        if changed {
            prop = prop.with_updated_node(Arc::new(updated) as Arc<dyn ExecutionPlan>);
        }
        Ok(prop)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        if let Some(p) = args.partition() {
            if p >= self.output_partitions {
                return Err(DataFusionError::Internal(format!(
                    "Partition index {p} out of bounds for {} partitions",
                    self.output_partitions
                )));
            }
            if self.output_partitions > 1 {
                return Ok(Arc::new(Statistics::new_unknown(&self.projected_schema)));
            }
        }

        if self.lazy_files {
            return Ok(Arc::new(Statistics::new_unknown(&self.projected_schema)));
        }

        let has_del = self.storage.has_deletes();
        let is_inexact =
            !self.pushed_predicates.is_empty() || !self.dynamic_filters.is_empty() || has_del;
        let mut stats = build_schema_statistics(
            self.projected_schema.as_ref(),
            Some(&self.projection),
            self.total_rows,
            &self.file_int_bounds,
            has_del,
            is_inexact,
        );
        if self.limit.is_some() {
            stats = stats.with_fetch(self.limit, 0, 1)?;
        }
        Ok(Arc::new(stats))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        if let Some(state) = self.shared_state.get() {
            self.global_counters
                .sync_from(&state.scan.telemetry(), &state.pump.metrics());
        }
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.output_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalExec with {} partitions",
                self.output_partitions
            )));
        }

        // When `TopKZoneOrderRule` reorders zones best-first (`zone_sort_order.is_some()`),
        // Partition 0 scans the ordered zones sequentially so `SortExec`'s shared TopK
        // `DynamicFilterPhysicalExpr` tightens on the very first batch and prunes remaining zones
        // in 0 leaf I/O instead of concurrent partitions bisect-stealing unpruned tail zones!
        if self.zone_sort_order.is_some() && partition > 0 {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.projected_schema),
                futures::stream::empty(),
            )));
        }

        let exec_clone = Self {
            format: self.format,
            storage: self.storage.clone(),
            table_schema: Arc::clone(&self.table_schema),
            projected_schema: Arc::clone(&self.projected_schema),
            projection: self.projection.clone(),
            col_perm: Arc::clone(&self.col_perm),
            is_identity_perm: self.is_identity_perm,
            pushed_predicates: self.pushed_predicates.clone(),
            has_inexact_pushed_filter: self.has_inexact_pushed_filter,
            dynamic_filters: self.dynamic_filters.iter().map(Arc::clone).collect(),
            limit: self.limit,
            output_partitions: self.output_partitions,
            total_rows: self.total_rows,
            total_bytes: self.total_bytes,
            lazy_files: self.lazy_files,
            zone_sort_order: self.zone_sort_order,
            file_int_bounds: Arc::clone(&self.file_int_bounds),
            cached_files: self.cached_files.as_ref().map(Arc::clone),
            config: self.config.clone(),
            vortex_session: self.vortex_session.clone(),
            cache: Arc::clone(&self.cache),
            shared_state: Arc::clone(&self.shared_state),
            metrics: self.metrics.clone(),
            global_counters: Arc::clone(&self.global_counters),
        };

        let out_schema = Arc::clone(&self.projected_schema);
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let counters = Arc::clone(&self.global_counters);

        let stream_fut = async move {
            let state = exec_clone
                .shared_state
                .get_or_try_init(|| exec_clone.init_shared_state())
                .await?;
            let mut ps = PartitionStream::new(Arc::clone(&state.scan), Arc::clone(&state.pump));
            if exec_clone.is_identity_perm && !exec_clone.projected_schema.fields().is_empty() {
                ps = ps.with_schema(Arc::clone(&exec_clone.projected_schema));
            }
            if let Some(ref hook) = state.hook {
                ps = ps.with_on_poll_hook(Arc::clone(hook));
            }
            Ok::<ScandalDfPartitionStream, DataFusionError>(ScandalDfPartitionStream {
                inner: ps,
                projected_schema: Arc::clone(&exec_clone.projected_schema),
                col_perm: Arc::clone(&exec_clone.col_perm),
                is_identity_perm: exec_clone.is_identity_perm,
                baseline,
                counters,
                done: false,
            })
        };

        let flattened = futures::stream::once(stream_fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema, flattened,
        )))
    }
}

struct ScandalDfPartitionStream {
    inner: PartitionStream,
    projected_schema: SchemaRef,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    baseline: BaselineMetrics,
    counters: Arc<GlobalScanCounters>,
    done: bool,
}

impl Stream for ScandalDfPartitionStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.done = true;
                this.counters
                    .sync_from(&this.inner.telemetry(), &this.inner.pump_metrics());
                this.baseline.done();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                this.done = true;
                this.counters
                    .sync_from(&this.inner.telemetry(), &this.inner.pump_metrics());
                Poll::Ready(Some(Err(vortex_to_df_err(err))))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let reconciled = reconcile_batch(
                    batch,
                    &this.projected_schema,
                    &this.col_perm,
                    this.is_identity_perm,
                );
                if let Ok(ref rb) = reconciled {
                    this.baseline.output_rows().add(rb.num_rows());
                }
                Poll::Ready(Some(reconciled))
            }
        }
    }
}

impl RecordBatchStream for ScandalDfPartitionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }
}

impl Drop for ScandalDfPartitionStream {
    fn drop(&mut self) {
        self.counters
            .sync_from(&self.inner.telemetry(), &self.inner.pump_metrics());
    }
}

#[expect(clippy::too_many_arguments)]
async fn build_parquet_from_cached(
    builder: ParquetPlanBuilder,
    object_id: ObjectId,
    file_len: u64,
    metadata: Arc<parquet::file::metadata::ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    conjuncts: &[CompiledConjunct],
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Arc<Plan>> {
    let tier1_rgs =
        ParquetStatsExtractor::prune_row_groups(&metadata, &schema_map, conjuncts, session)?;
    if tier1_rgs.is_empty() {
        return builder
            .with_file_len(file_len)
            .with_surviving_row_groups(Vec::new())
            .build_with_schema_map(metadata, schema_map);
    }
    let bloom_store = ParquetBloomStore::new(object_id, Arc::clone(&metadata));
    let surviving_rgs = bloom_store
        .prune_row_groups(&tier1_rgs, conjuncts, &schema_map, io)
        .await?;
    builder
        .with_file_len(file_len)
        .with_surviving_row_groups(surviving_rgs)
        .with_conjuncts(conjuncts.to_vec())
        .build_pruned_with_schema_map(metadata, schema_map, io)
        .await
}

#[expect(clippy::too_many_arguments)]
async fn build_vortex_from_cached(
    footer: &Footer,
    zone_segments: &FxHashMap<u32, BufferHandle>,
    decoded_cache: Option<&Arc<RwLock<CachedVortexZoneBounds>>>,
    object_id: ObjectId,
    session: &VortexSession,
    conjuncts: &[CompiledConjunct],
    dyn_cols: &[FieldId],
    target_morsel_rows: Option<u64>,
    one_zone_per_morsel: bool,
    io: &mut IoCx<'_>,
) -> VortexResult<Arc<Plan>> {
    if !dyn_cols.is_empty() {
        return wrap_vortex_dynamic_zones(
            footer,
            zone_segments,
            decoded_cache,
            object_id,
            session,
            conjuncts,
            dyn_cols,
            target_morsel_rows,
            one_zone_per_morsel,
            io,
        )
        .await;
    }

    let root = footer.layout();
    let full_rows = root.row_count();
    #[expect(clippy::single_range_in_vec_init)]
    let surviving_windows = if conjuncts.is_empty() {
        vec![0..full_rows]
    } else {
        VortexZonePruner::prune_windows(footer, conjuncts, zone_segments, object_id, session, io)
            .await?
    };

    if surviving_windows.is_empty() {
        return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
            dtype: root.dtype().clone(),
        }))));
    }

    let registry = VortexLowererRegistry::with_builtins();
    let shared_state = Arc::new(VortexSharedState::new());
    let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableVortexSegSource);
    let next_share_id = Arc::new(AtomicU64::new(1));
    let base_cx = VortexLowerCx::new(
        &registry,
        segments,
        Arc::clone(footer.segment_map()),
        session,
        object_id,
        next_share_id,
    )
    .with_target_morsel_rows(target_morsel_rows)
    .with_window_and_state(None, shared_state);

    if surviving_windows.len() == 1 && surviving_windows[0] == (0..full_rows) {
        let data_plan = registry.lower(root, &base_cx)?;
        if conjuncts.is_empty() {
            return Ok(Arc::new(Plan::Indexed {
                data: data_plan,
                evidence: Arc::new(VortexFileZoneSource::new(
                    full_rows,
                    footer.statistics().cloned().map(Arc::new),
                    root.dtype().clone(),
                )),
            }));
        }
        return Ok(data_plan);
    }

    let raw_surv_rows: u64 = surviving_windows
        .iter()
        .map(|w| w.end.saturating_sub(w.start))
        .sum();
    let mut morsel_windows = Vec::new();
    for win in surviving_windows {
        if let Some(target) = target_morsel_rows
            && target > 0
            && raw_surv_rows > 65_536
        {
            let mut pos = win.start;
            while pos < win.end {
                let next = (pos + target).min(win.end);
                morsel_windows.push(pos..next);
                pos = next;
            }
        } else {
            morsel_windows.push(win);
        }
    }

    let mut children = Vec::with_capacity(morsel_windows.len());
    let mut total_surv_rows = 0_u64;
    for win in morsel_windows {
        total_surv_rows = total_surv_rows.saturating_add(win.end.saturating_sub(win.start));
        children.push(base_cx.with_row_window(Some(win)).lower(root)?);
    }
    if children.len() == 1
        && let Some(only) = children.pop()
    {
        return Ok(only);
    }
    Ok(Arc::new(Plan::Concat {
        row_count: total_surv_rows,
        dtype: root.dtype().clone(),
        children,
    }))
}

pub(crate) fn reconcile_batch(
    batch: RecordBatch,
    projected_schema: &SchemaRef,
    col_perm: &[usize],
    is_identity_perm: bool,
) -> DFResult<RecordBatch> {
    let target_fields = projected_schema.fields();
    if target_fields.is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(projected_schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(DataFusionError::from);
    }

    if is_identity_perm {
        if batch.num_columns() != target_fields.len() {
            return Err(DataFusionError::Internal(format!(
                "ScandalExec column count mismatch: batch has {} columns, projected schema has {}",
                batch.num_columns(),
                target_fields.len()
            )));
        }
        let mut needs_rebuild = false;
        for (i, field) in target_fields.iter().enumerate() {
            if batch.column(i).data_type() != field.data_type() {
                needs_rebuild = true;
                break;
            }
        }
        if !needs_rebuild && batch.schema().as_ref() == projected_schema.as_ref() {
            return Ok(batch);
        }
    }

    let mut cols: Vec<ArrowArrayRef> = Vec::with_capacity(target_fields.len());
    for (i, field) in target_fields.iter().enumerate() {
        let &src_idx = col_perm.get(i).ok_or_else(|| {
            DataFusionError::Internal(format!("Missing column permutation entry for slot {i}"))
        })?;
        if src_idx >= batch.num_columns() {
            return Err(DataFusionError::Internal(format!(
                "Column permutation index {src_idx} out of bounds for batch with {} columns",
                batch.num_columns()
            )));
        }
        let col = batch.column(src_idx);
        if col.data_type() == field.data_type() {
            cols.push(Arc::clone(col));
        } else {
            let casted =
                arrow_cast::cast(col.as_ref(), field.data_type()).map_err(DataFusionError::from)?;
            cols.push(casted);
        }
    }
    RecordBatch::try_new(Arc::clone(projected_schema), cols).map_err(DataFusionError::from)
}

fn build_plan_properties(schema: &SchemaRef, partitions: usize) -> PlanProperties {
    PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(schema)),
        Partitioning::UnknownPartitioning(partitions.max(1)),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}

fn eligible_dict_pushdown_cols(conjuncts: &[CompiledConjunct]) -> ColMask {
    let cols: Vec<FieldId> = conjuncts
        .iter()
        .filter_map(|c| match c.dict_pushdown() {
            DictPushdownEligibility::Eligible(col) => Some(col),
            DictPushdownEligibility::Ineligible(_) => None,
        })
        .collect();
    ColMask::from_indices(cols)
}

pub(crate) fn infer_plan_dtype(plan: &Plan) -> VortexResult<DType> {
    match plan {
        Plan::Leaf(l) => Ok(l.dtype().clone()),
        Plan::Struct { fields, .. } => Ok(fields.dtype().clone()),
        Plan::Concat { dtype, .. } => Ok(dtype.clone()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => infer_plan_dtype(data),
        Plan::Dict { values, .. } => infer_plan_dtype(values),
        Plan::Nested(node) => Ok(node.dtype().clone()),
        Plan::Lazy(_) => Err(vortex_err!("Plan::Lazy has no synchronous DType")),
    }
}

fn announce_generic_plan_reads(
    plan: &Plan,
    cols: &ColMask,
    scheduler: &IoScheduler,
    session: &mut scandal::io::IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    let mut reqs = Vec::new();
    collect_generic_plan_targets(plan, cols, &mut reqs)?;
    if reqs.is_empty() {
        return Ok(0);
    }
    let mut seen = FxHashSet::default();
    let mut staged = 0usize;
    for req in reqs {
        if seen.insert(req.target) {
            let _ = session.submit(req.target, IoIntent::Announce);
            staged += 1;
        }
    }
    scheduler.flush(session, Some(scope));
    Ok(staged)
}

fn collect_generic_plan_targets(
    plan: &Plan,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let n = leaf.row_count();
            if n > 0 {
                leaf.reads(&RowSet::from_range(0..n), out);
            }
            Ok(())
        }
        Plan::Dict { codes, values, .. } => {
            collect_generic_plan_targets(values, &ColMask::all(), out)?;
            collect_generic_plan_targets(codes, &ColMask::all(), out)
        }
        Plan::Struct { fields, .. } => {
            let masks = cols.to_field_masks(fields.dtype());
            for (_idx, child) in fields.fields(&masks)? {
                collect_generic_plan_targets(&child, &ColMask::all(), out)?;
            }
            Ok(())
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_generic_plan_targets(child, cols, out)?;
            }
            Ok(())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_generic_plan_targets(data, cols, out)
        }
        Plan::Nested(_) | Plan::Lazy(_) => Ok(()),
    }
}

#[derive(Debug)]
pub(crate) struct UnreachableVortexSegSource;

impl SegmentSource for UnreachableVortexSegSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        Box::pin(async move { vortex_error::vortex_bail!("Unreachable SegmentSource for {id:?}") })
    }
}

#[derive(Debug)]
struct EmptyVortexLeaf {
    dtype: DType,
}

impl LeafNode for EmptyVortexLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut scandal::plan::EvalCx<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_array::Canonical::try_empty(&self.dtype).map(vortex_array::IntoArray::into_array)
    }
}

#[derive(Clone, Debug)]
struct VortexWindowZoneStats {
    bounds: ZoneBounds,
    zone_offset: usize,
    struct_dtype: DType,
    cols: Arc<FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>>,
}

impl EvidenceSource for VortexWindowZoneStats {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(fp) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let col_idx = match fp.parts() {
            [Field::Name(name)] => self
                .struct_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name)),
            [] if !self.struct_dtype.is_struct() => Some(0),
            _ => None,
        };
        let Some(idx) = col_idx else {
            return Box::pin(async { Ok(None) });
        };
        let Some(entries) = self.cols.get(&FieldId(idx)) else {
            return Box::pin(async { Ok(None) });
        };
        let nzones = self.bounds.len();
        let zones: Vec<Option<ZoneStats>> = (0..nzones)
            .map(|z| {
                entries
                    .get(self.zone_offset + z)
                    .map(|e| e.zone_stats.clone())
            })
            .collect();
        let res = ZoneStats::bind_stat_array(&zones, &self.bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let req = req.clone();
        let live_flags = live_zones.live.clone();
        let bounds = self.bounds.clone();
        let z_off = self.zone_offset;
        let col_bounds = req.top_field_id().and_then(|c| self.cols.get(&c).cloned());
        Box::pin(async move {
            let n = bounds.len();
            let col_dt = req.input.as_ref().map(BoundExpression::dtype);
            let mut out = Vec::with_capacity(n);
            for z in 0..n {
                if !live_flags.get(z).copied().unwrap_or(false) {
                    out.push(None);
                    continue;
                }
                let zone_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
                if req.is_row_count() {
                    out.push(req.try_satisfy_from_zone_stats(None, zone_rows, None));
                    continue;
                }
                let Some(ref entries) = col_bounds else {
                    out.push(None);
                    continue;
                };
                let Some(e) = entries.get(z_off + z) else {
                    out.push(None);
                    continue;
                };
                let partial = if !e.has_nan
                    && e.null_count != Some(zone_rows)
                    && let Some(ref s) = e.sum
                {
                    if req.func.is::<Sum>() {
                        Some(s.clone())
                    } else if req.func.is::<SumV2>()
                        && (e.null_count.is_some_and(|nc| nc < zone_rows) || e.min.is_some())
                    {
                        SumV2::partial_from_sum(s.clone(), false).ok()
                    } else {
                        req.try_satisfy_from_zone_stats(Some(&e.zone_stats), zone_rows, col_dt)
                    }
                } else {
                    req.try_satisfy_from_zone_stats(Some(&e.zone_stats), zone_rows, col_dt)
                };
                out.push(partial);
            }
            Ok(out)
        })
    }
}

#[expect(clippy::too_many_arguments)]
async fn wrap_vortex_dynamic_zones(
    footer: &Footer,
    preloaded_zones: &FxHashMap<u32, BufferHandle>,
    decoded_cache: Option<&Arc<RwLock<CachedVortexZoneBounds>>>,
    object_id: ObjectId,
    session: &VortexSession,
    conjuncts: &[CompiledConjunct],
    dyn_cols: &[FieldId],
    target_morsel_rows: Option<u64>,
    one_zone_per_morsel: bool,
    io: &mut IoCx<'_>,
) -> VortexResult<Arc<Plan>> {
    let root = footer.layout();
    let full_rows = root.row_count();
    #[expect(clippy::single_range_in_vec_init)]
    let surviving_windows = if conjuncts.is_empty() {
        vec![0..full_rows]
    } else {
        VortexZonePruner::prune_windows(footer, conjuncts, preloaded_zones, object_id, session, io)
            .await?
    };

    if surviving_windows.is_empty() {
        return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
            dtype: root.dtype().clone(),
        }))));
    }

    let mut finest_zone_len: Option<u64> = None;
    let mut decoded_cols: Vec<(FieldId, u64, Arc<[VortexZoneStatEntry]>)> = Vec::new();

    for &col in dyn_cols {
        if let Some(cache) = decoded_cache
            && let Some(cached_entry) = cache.read().get(&col).cloned()
        {
            if let Some((zl, arc_bounds)) = cached_entry {
                finest_zone_len = Some(finest_zone_len.map_or(zl, |cur| cur.min(zl)));
                decoded_cols.push((col, zl, arc_bounds));
            }
            continue;
        }

        let Some(field_layout) = (if root.dtype().is_struct() {
            root.slot(col.0 + 1)?
        } else if col.0 == 0 {
            Some(Arc::clone(root))
        } else {
            None
        }) else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let Some(zl) = field_layout
            .as_opt::<Zoned>()
            .map(|z| u64::try_from(z.zone_len()).unwrap_or(0))
            .filter(|&zl| zl > 0)
        else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let Some(stats_layout) = field_layout.slot(1)? else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let seg_ids = stats_layout.segment_ids();
        let Some(&seg_id) = seg_ids.first() else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let raw_seg_id = *seg_id;
        let seg_idx = usize::try_from(raw_seg_id).unwrap_or(usize::MAX);
        let Some(spec) = footer.segment_map().get(seg_idx) else {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        };
        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
        if nzones == 0 {
            if let Some(cache) = decoded_cache {
                cache.write().insert(col, None);
            }
            continue;
        }
        let handle = match preloaded_zones.get(&raw_seg_id) {
            Some(cached) => cached.clone(),
            None => {
                fetch_single_io_target(
                    io,
                    ReadTarget {
                        object: object_id,
                        read: ByteRead::Range {
                            offset: spec.offset,
                            len: spec.length,
                            alignment: spec.alignment,
                        },
                    },
                )
                .await?
            }
        };
        let parts = match flat.array_tree() {
            Some(tree) => SerializedArray::from_flatbuffer_and_segment(tree.clone(), handle)?,
            None => SerializedArray::try_from(handle)?,
        };
        let arr = parts.decode(stats_layout.dtype(), nzones, flat.array_ctx(), session)?;
        let mut ctx = session.create_execution_ctx();
        let st = arr.execute::<StructArray>(&mut ctx)?;

        let min_c = canon_stat_field(&st, Stat::Min, &mut ctx)?;
        let max_c = canon_stat_field(&st, Stat::Max, &mut ctx)?;
        let sum_c = canon_stat_field(&st, Stat::Sum, &mut ctx)?;
        let nc_c = canon_stat_field(&st, Stat::NullCount, &mut ctx)?;
        let nan_c = canon_stat_field(&st, Stat::NaNCount, &mut ctx)?;
        let min_trunc_c = canon_named_field(&st, MIN_IS_TRUNCATED, &mut ctx)?;
        let max_trunc_c = canon_named_field(&st, MAX_IS_TRUNCATED, &mut ctx)?;
        let is_float_col = field_layout.dtype().is_float();
        let is_nullable_col = field_layout.dtype().is_nullable();

        let mut bounds_vec = Vec::with_capacity(nzones);
        for z in 0..nzones {
            let min_trunc = min_trunc_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .and_then(|s| s.as_bool_opt()?.value())
                .unwrap_or(false);
            let max_trunc = max_trunc_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .and_then(|s| s.as_bool_opt()?.value())
                .unwrap_or(false);
            let lo = if min_trunc {
                None
            } else {
                min_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .filter(|s| !s.is_null() && !s.dtype().is_struct())
            };
            let hi = if max_trunc {
                None
            } else {
                max_c
                    .as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .filter(|s| !s.is_null() && !s.dtype().is_struct())
            };
            let sum = sum_c
                .as_ref()
                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                .filter(|s| !s.is_null() && !s.dtype().is_struct());
            let null_count = if !is_nullable_col {
                Some(0)
            } else {
                nc_c.as_ref()
                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                    .and_then(|s| scalar_to_u64_opt(&s))
            };
            let has_nan = if is_float_col {
                !matches!(
                    nan_c
                        .as_ref()
                        .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                        .and_then(|s| scalar_to_u64_opt(&s)),
                    Some(0)
                )
            } else {
                false
            };
            let zone_stats = ZoneStats {
                min: lo.as_ref().map(ZoneStats::widen_min_zero),
                max: hi.as_ref().map(ZoneStats::widen_max_zero),
                null_count,
                nan_count: (!has_nan).then_some(0),
                is_exact: !min_trunc && !max_trunc && lo.is_some() && hi.is_some(),
            };
            bounds_vec.push(VortexZoneStatEntry {
                min: lo,
                max: hi,
                sum,
                null_count,
                has_nan,
                zone_stats,
            });
        }
        let arc_bounds: Arc<[VortexZoneStatEntry]> = Arc::from(bounds_vec);
        if let Some(cache) = decoded_cache {
            cache
                .write()
                .insert(col, Some((zl, Arc::clone(&arc_bounds))));
        }
        finest_zone_len = Some(finest_zone_len.map_or(zl, |cur| cur.min(zl)));
        decoded_cols.push((col, zl, arc_bounds));
    }

    let registry = VortexLowererRegistry::with_builtins();
    let shared_state = Arc::new(VortexSharedState::new());
    let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableVortexSegSource);
    let next_share_id = Arc::new(AtomicU64::new(1));
    let base_cx = VortexLowerCx::new(
        &registry,
        segments,
        Arc::clone(footer.segment_map()),
        session,
        object_id,
        next_share_id,
    )
    .with_target_morsel_rows(target_morsel_rows)
    .with_window_and_state(None, shared_state);

    let base_zl = finest_zone_len.unwrap_or(8_192).max(1);
    let morsel_step = if one_zone_per_morsel {
        base_zl
    } else {
        let raw_morsel = target_morsel_rows
            .unwrap_or(DEFAULT_VORTEX_MORSEL_ROWS)
            .max(1);
        if raw_morsel >= base_zl {
            (raw_morsel / base_zl).max(1).saturating_mul(base_zl)
        } else {
            raw_morsel
        }
    };
    let all_uniform_zl = decoded_cols.iter().all(|&(_, col_zl, _)| col_zl == base_zl);
    let shared_uniform_cols: Option<Arc<FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>>> =
        all_uniform_zl.then(|| {
            let mut m: FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>> =
                FxHashMap::with_capacity_and_hasher(decoded_cols.len(), Default::default());
            for &(col, _, ref arc_b) in &decoded_cols {
                m.insert(col, Arc::clone(arc_b));
            }
            Arc::new(m)
        });

    let mut children = Vec::new();
    let mut total_surv_rows = 0_u64;

    for surv in surviving_windows {
        let mut pos = surv.start;
        while pos < surv.end {
            let morsel_end = ((pos / morsel_step) + 1)
                .saturating_mul(morsel_step)
                .min(surv.end);
            let win: Range<u64> = pos..morsel_end;
            let win_rows = morsel_end - pos;
            total_surv_rows = total_surv_rows.saturating_add(win_rows);

            let child_data = base_cx.with_row_window(Some(win)).lower(root)?;
            if decoded_cols.is_empty() {
                children.push(child_data);
            } else if let Some(ref shared_map) = shared_uniform_cols
                && pos.is_multiple_of(base_zl)
                && win_rows > 0
                && morsel_step >= base_zl
            {
                let z_off = usize::try_from(pos / base_zl).unwrap_or(0);
                children.push(Arc::new(Plan::Indexed {
                    data: child_data,
                    evidence: Arc::new(VortexWindowZoneStats {
                        bounds: ZoneBounds::Fixed {
                            zone_len: base_zl,
                            row_count: win_rows,
                        },
                        zone_offset: z_off,
                        struct_dtype: root.dtype().clone(),
                        cols: Arc::clone(shared_map),
                    }),
                }));
            } else {
                let mut sub_ranges: Vec<Range<u64>> = Vec::new();
                let mut per_col: FxHashMap<FieldId, Vec<VortexZoneStatEntry>> =
                    FxHashMap::default();
                let mut sub_pos = pos;
                while sub_pos < morsel_end {
                    let sub_end = ((sub_pos / base_zl) + 1)
                        .saturating_mul(base_zl)
                        .min(morsel_end);
                    sub_ranges.push((sub_pos - pos)..(sub_end - pos));
                    for &(col, col_zl, ref bounds_vec) in &decoded_cols {
                        let start_z = usize::try_from(sub_pos / col_zl).unwrap_or(usize::MAX);
                        let end_z = usize::try_from((sub_end - 1) / col_zl).unwrap_or(usize::MAX);
                        let entry = union_vortex_zone_bounds(bounds_vec, start_z, end_z)
                            .unwrap_or_else(|| VortexZoneStatEntry {
                                min: None,
                                max: None,
                                sum: None,
                                null_count: None,
                                has_nan: true,
                                zone_stats: ZoneStats {
                                    min: None,
                                    max: None,
                                    null_count: None,
                                    nan_count: None,
                                    is_exact: false,
                                },
                            });
                        per_col.entry(col).or_default().push(entry);
                    }
                    sub_pos = sub_end;
                }
                let bounds =
                    if pos.is_multiple_of(base_zl) && win_rows > 0 && morsel_step >= base_zl {
                        ZoneBounds::Fixed {
                            zone_len: base_zl,
                            row_count: win_rows,
                        }
                    } else {
                        ZoneBounds::Ragged(Arc::from(sub_ranges))
                    };
                let mut col_map: FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>> =
                    FxHashMap::with_capacity_and_hasher(per_col.len(), Default::default());
                for (col, vec_entries) in per_col {
                    col_map.insert(col, Arc::from(vec_entries));
                }
                children.push(Arc::new(Plan::Indexed {
                    data: child_data,
                    evidence: Arc::new(VortexWindowZoneStats {
                        bounds,
                        zone_offset: 0,
                        struct_dtype: root.dtype().clone(),
                        cols: Arc::new(col_map),
                    }),
                }));
            }
            pos = morsel_end;
        }
    }

    if children.len() == 1
        && let Some(only) = children.pop()
    {
        return Ok(only);
    }
    Ok(Arc::new(Plan::Concat {
        row_count: total_surv_rows,
        dtype: root.dtype().clone(),
        children,
    }))
}

async fn fetch_single_io_target(
    io: &mut IoCx<'_>,
    target: ReadTarget,
) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(Ok(mut bufs)) => match bufs.pop() {
            Some(h) => Poll::Ready(Ok(h)),
            None => Poll::Ready(Err(vortex_err!("empty ReadBatch result"))),
        },
        ReadBatchStep::Ready(Err(err)) => Poll::Ready(Err(vortex_err!("{err}"))),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
}

fn scalar_to_u64_opt(s: &Scalar) -> Option<u64> {
    let prim = s.as_primitive_opt()?;
    match prim.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}

#[expect(clippy::too_many_arguments)]
async fn expand_single_lazy_file(
    format: ScandalFormat,
    object_id: ObjectId,
    file_len: Option<u64>,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
    session: &VortexSession,
    blueprint: &Arc<Blueprint>,
    open_cols: &ColMask,
    zone_cols: &[FieldId],
    cfg_morsel: Option<u64>,
    one_zone: bool,
    is_cloud_coalesced: bool,
    fallback_dtype: &DType,
) -> DFResult<Arc<Plan>> {
    let io_scope = scheduler.scope();
    let mut io_session = scheduler.session(&io_scope);
    let mut io_cx = IoCx::new(scheduler, &mut io_session, Some(&io_scope));
    match format {
        ScandalFormat::Parquet => {
            let len = file_len.unwrap_or(0);
            if zone_cols.is_empty() && !one_zone && cfg_morsel.is_none() && !is_cloud_coalesced {
                let loader = ParquetMetadataLoader::new(object_id, len);
                let lazy_node = Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                    loader,
                    1,
                    fallback_dtype.clone(),
                    Arc::from(blueprint.conjuncts.as_slice()),
                    session.clone(),
                )));
                let Plan::Lazy(ref node) = lazy_node else {
                    return Err(DataFusionError::Internal("expected Plan::Lazy".to_string()));
                };
                let open_masks = open_cols.to_field_masks(fallback_dtype);
                drive_with_pump(node.expand(&open_masks, &mut io_cx), pump)
                    .await
                    .map_err(vortex_to_df_err)
            } else {
                let mut builder = ParquetPlanBuilder::new(session.clone(), object_id)
                    .with_dict_pushdown_cols(eligible_dict_pushdown_cols(&blueprint.conjuncts));
                if one_zone {
                    builder = builder.with_target_morsel_rows(Some(1));
                } else if let Some(rows) = cfg_morsel {
                    builder = builder.with_target_morsel_rows(Some(rows));
                } else if is_cloud_coalesced {
                    builder = builder.with_target_morsel_rows(None);
                }
                drive_with_pump(
                    builder.open_pruned(len, open_cols, &blueprint.conjuncts, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)
            }
        }
        ScandalFormat::Vortex => {
            let target_rows = match cfg_morsel {
                Some(rows) => Some(rows),
                None if is_cloud_coalesced => None,
                None => Some(DEFAULT_VORTEX_MORSEL_ROWS),
            };
            if zone_cols.is_empty() && blueprint.conjuncts.is_empty() && !one_zone {
                let builder = VortexPlanBuilder::new(session.clone(), object_id)
                    .with_target_morsel_rows(target_rows);
                let lazy_node = Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                    builder,
                    1,
                    fallback_dtype.clone(),
                    file_len,
                )));
                let Plan::Lazy(ref node) = lazy_node else {
                    return Err(DataFusionError::Internal("expected Plan::Lazy".to_string()));
                };
                let open_masks = open_cols.to_field_masks(fallback_dtype);
                drive_with_pump(node.expand(&open_masks, &mut io_cx), pump)
                    .await
                    .map_err(vortex_to_df_err)
            } else {
                let builder = VortexPlanBuilder::new(session.clone(), object_id)
                    .with_target_morsel_rows(target_rows);
                let (footer, static_plan) = drive_with_pump(
                    builder.open_pruned_sans_io(file_len, &blueprint.conjuncts, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)?;
                if (zone_cols.is_empty() && !one_zone) || static_plan.row_count() == 0 {
                    return Ok(static_plan);
                }
                drive_with_pump(
                    wrap_vortex_dynamic_zones(
                        &footer,
                        &FxHashMap::default(),
                        None,
                        object_id,
                        session,
                        &blueprint.conjuncts,
                        zone_cols,
                        target_rows,
                        one_zone,
                        &mut io_cx,
                    ),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)
            }
        }
        other => Err(DataFusionError::Plan(format!(
            "Unsupported lazy file format: {other:?}"
        ))),
    }
}

async fn reorder_plan_zones_for_topk(
    plan: Arc<Plan>,
    sort_col: FieldId,
    opts: SortOptions,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
) -> Arc<Plan> {
    fn collect_leaf_plans(p: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
        match p.as_ref() {
            Plan::Concat { children, .. } => {
                for c in children {
                    collect_leaf_plans(c, out);
                }
            }
            _ => out.push(Arc::clone(p)),
        }
    }

    let mut units = Vec::new();
    collect_leaf_plans(&plan, &mut units);
    if units.len() <= 1 {
        return plan;
    }

    let scope = scheduler.scope();
    let mut sess = scheduler.session(&scope);
    let mut io_cx = IoCx::new(scheduler, &mut sess, Some(&scope));

    let mut keyed: Vec<(Option<DynamicValue>, bool, usize, Arc<Plan>)> =
        Vec::with_capacity(units.len());
    for (orig_idx, unit) in units.into_iter().enumerate() {
        let mut extreme: Option<DynamicValue> = None;
        let mut may_have_null = false;
        if let Plan::Indexed { data, evidence } = unit.as_ref() {
            let nzones = evidence.zone_bounds().len();
            if nzones > 0 {
                let mask = ZoneMask {
                    live: vec![true; nzones],
                };
                let unit_dtype = infer_plan_dtype(data).unwrap_or(DType::Null);
                let bound_fn = if opts.descending {
                    Max.bind(NumericalAggregateOpts::default())
                } else {
                    Min.bind(NumericalAggregateOpts::default())
                };
                if let Ok(req) = AggRequest::top_field(&unit_dtype, sort_col, bound_fn)
                    && let Ok(partials) =
                        drive_with_pump(evidence.eval_aggregate(&req, &mask, &mut io_cx), pump)
                            .await
                {
                    for sc in partials.into_iter().flatten() {
                        let dv_opt = if let Some(ext) = sc.as_extension_opt() {
                            DynamicValue::from_scalar(&ext.to_storage_scalar())
                        } else {
                            DynamicValue::from_scalar(&sc)
                        };
                        if let Some(dv) = dv_opt {
                            extreme = Some(match extreme {
                                None => dv,
                                Some(cur) => {
                                    let better = if opts.descending {
                                        dv.partial_cmp_value(&cur)
                                            == Some(std::cmp::Ordering::Greater)
                                    } else {
                                        dv.partial_cmp_value(&cur) == Some(std::cmp::Ordering::Less)
                                    };
                                    if better { dv } else { cur }
                                }
                            });
                        }
                    }
                }
                if opts.nulls_first {
                    if let Ok(nc_req) = AggRequest::top_field(
                        &unit_dtype,
                        sort_col,
                        NullCount.bind(AggregateEmptyOptions),
                    ) {
                        if let Ok(cnts) = drive_with_pump(
                            evidence.eval_aggregate(&nc_req, &mask, &mut io_cx),
                            pump,
                        )
                        .await
                        {
                            for cs in &cnts {
                                match cs {
                                    Some(sc) => {
                                        if scalar_to_u64_opt(sc) != Some(0) {
                                            may_have_null = true;
                                        }
                                    }
                                    None => may_have_null = true,
                                }
                            }
                        } else {
                            may_have_null = true;
                        }
                    } else {
                        may_have_null = true;
                    }
                }
            }
        }
        keyed.push((extreme, may_have_null, orig_idx, unit));
    }

    keyed.sort_by(|a, b| {
        if opts.nulls_first && a.1 != b.1 {
            return if a.1 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
        }
        match (&a.0, &b.0) {
            // Zones with unknown bounds must come first so we never skip potential TopK winners!
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (None, None) => a.2.cmp(&b.2),
            (Some(va), Some(vb)) => {
                let cmp = va
                    .partial_cmp_value(vb)
                    .unwrap_or(std::cmp::Ordering::Equal);
                let dir_cmp = if opts.descending { cmp.reverse() } else { cmp };
                dir_cmp.then_with(|| a.2.cmp(&b.2))
            }
        }
    });

    let sorted_children: Vec<Arc<Plan>> = keyed.into_iter().map(|(_, _, _, u)| u).collect();
    let total_rows: u64 = sorted_children.iter().map(|c| c.row_count()).sum();
    let dtype = infer_plan_dtype(&plan).unwrap_or(DType::Null);
    Arc::new(Plan::Concat {
        row_count: total_rows,
        dtype,
        children: sorted_children,
    })
}

fn union_vortex_zone_bounds(
    bounds_vec: &[VortexZoneStatEntry],
    start_z: usize,
    end_z: usize,
) -> Option<VortexZoneStatEntry> {
    if start_z > end_z || end_z >= bounds_vec.len() {
        return None;
    }
    if start_z == end_z {
        return bounds_vec.get(start_z).cloned();
    }
    let mut acc_lo: Option<(Scalar, DynamicValue)> = None;
    let mut acc_hi: Option<(Scalar, DynamicValue)> = None;
    let mut all_have_lo = true;
    let mut all_have_hi = true;
    let mut any_nan = false;
    let mut total_nc: Option<u64> = Some(0);

    let mut all_exact = true;

    for entry in &bounds_vec[start_z..=end_z] {
        if !entry.zone_stats.is_exact {
            all_exact = false;
        }
        if entry.has_nan {
            any_nan = true;
        }
        total_nc = match (total_nc, entry.null_count) {
            (Some(acc), Some(nc)) => Some(acc.saturating_add(nc)),
            _ => None,
        };
        match entry
            .min
            .as_ref()
            .and_then(|s| DynamicValue::from_scalar(s).map(|dv| (s, dv)))
        {
            Some((sc, dv)) => {
                acc_lo = Some(match acc_lo {
                    None => (sc.clone(), dv),
                    Some((cur_sc, cur_dv)) => {
                        if dv.partial_cmp_value(&cur_dv) == Some(std::cmp::Ordering::Less) {
                            (sc.clone(), dv)
                        } else {
                            (cur_sc, cur_dv)
                        }
                    }
                });
            }
            None => all_have_lo = false,
        }
        match entry
            .max
            .as_ref()
            .and_then(|s| DynamicValue::from_scalar(s).map(|dv| (s, dv)))
        {
            Some((sc, dv)) => {
                acc_hi = Some(match acc_hi {
                    None => (sc.clone(), dv),
                    Some((cur_sc, cur_dv)) => {
                        if dv.partial_cmp_value(&cur_dv) == Some(std::cmp::Ordering::Greater) {
                            (sc.clone(), dv)
                        } else {
                            (cur_sc, cur_dv)
                        }
                    }
                });
            }
            None => all_have_hi = false,
        }
    }

    let min_out = if all_have_lo {
        acc_lo.map(|(s, _)| s)
    } else {
        None
    };
    let max_out = if all_have_hi {
        acc_hi.map(|(s, _)| s)
    } else {
        None
    };
    let zone_stats = ZoneStats {
        min: min_out.as_ref().map(ZoneStats::widen_min_zero),
        max: max_out.as_ref().map(ZoneStats::widen_max_zero),
        null_count: total_nc,
        nan_count: (!any_nan).then_some(0),
        is_exact: all_exact && min_out.is_some() && max_out.is_some(),
    };
    Some(VortexZoneStatEntry {
        min: min_out,
        max: max_out,
        sum: None,
        null_count: total_nc,
        has_nan: any_nan,
        zone_stats,
    })
}

fn canon_stat_field(
    st: &StructArray,
    stat: Stat,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    let field = stat
        .aggregate_fn()
        .and_then(|f| st.unmasked_field_by_name_opt(f.to_string()))
        .or_else(|| st.unmasked_field_by_name_opt(stat.name()));
    match field {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}

fn canon_named_field(
    st: &StructArray,
    name: &str,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Option<vortex_array::ArrayRef>> {
    match st.unmasked_field_by_name_opt(name) {
        Some(c) => c
            .clone()
            .execute::<vortex_array::Canonical>(ctx)
            .map(|can| Some(vortex_array::IntoArray::into_array(can))),
        None => Ok(None),
    }
}
