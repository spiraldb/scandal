//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::{DataType, Field as ArrowField, Schema, SchemaRef, SortOptions};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    ChildrenPropertiesMode, ReplaceChildrenOptions, apply_expression_roots,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::future::try_join_all;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::compile::Blueprint;
use scandal::host::{PartitionStream, SharedIoPump};
use scandal::io::{IoIntent, IoLimits, IoScheduler, ObjectSpec};
use scandal::kernel::RowSet;
use scandal::plan::{ColMask, FieldId, FieldMask, FieldPath, IoCx, Plan, ScanQuery};
use scandal::scan::{OrderMode, Scan};
use scandal::{ScanKvCache, ScanOptions, ScanRuntime};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::{DEFAULT_VORTEX_MORSEL_ROWS, VortexPlanBuilder};
use tokio::sync::OnceCell;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::exact_index::{
    ExactRowIndexProvider, FileManifestBounds, LazyFooterLoader, SubsetExactRowIndex,
    SubsetLazyFooterLoader, intersect_range_slices, truncate_ranges_to_limit,
};
use crate::expr::{
    OpenTimeDynamicPruning, PushedPredicate, TranslatedFilter, contains_dynamic_filter,
    convert_dynamic_filter_prefix_to_vortex, convert_dynamic_filter_to_vortex_with_prefix_flag, extract_dynamic_field_ids,
    extract_open_time_dynamic_pruning_opts, remap_physical_expr_to_table, translate_physical_expr,
};
use crate::provider::{
    CachedFileMetadata, RegisteredMixedPartition, ScandalFormat, ScandalStorage,
    ScandalTableConfig, build_schema_statistics, drive_with_pump, object_identity_from_meta,
    predicate_touches_struct_col, register_mixed_partitions,
    register_mixed_partitions_with_runtime, register_storage_objects,
    register_storage_objects_with_runtime, vortex_to_df_err,
};

// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].

mod announce;
mod shared;
mod stream;

use announce::*;
pub(crate) use announce::{UnreachableVortexSegSource, infer_plan_dtype};
pub use shared::ScandalExecTelemetry;
pub(crate) use shared::{ExecStreamTicket, GlobalScanCounters, SharedScanState, StreamSlotTracker};
pub(crate) use stream::reconcile_batch;
use stream::*;
pub(crate) use stream::{
    build_plan_properties, can_construct_placeholder_field, reconcile_column_array,
};

#[derive(Clone, Debug)]
pub(crate) struct OrderedScanSpec {
    pub(crate) lead_col: FieldId,
    pub(crate) page_granular_parquet: bool,
    pub(crate) verify_intra_zone: bool,
    pub(crate) output_ordering: LexOrdering,
}

#[derive(Debug)]
pub struct ScandalExec {
    format: ScandalFormat,
    storage: ScandalStorage,
    table_schema: SchemaRef,
    projected_schema: SchemaRef,
    sorted_projected_schema: SchemaRef,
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
    order_mode: OrderMode,
    ordered_sort_spec: Option<OrderedScanSpec>,
    with_row_address: bool,
    runtime_bloom: Option<Arc<crate::rules::RuntimeBloomAttachment>>,
    zone_sort_order: Option<(FieldId, SortOptions)>,
    nested_field_masks: Option<Arc<[FieldMask]>>,
    pushed_output_exprs: Option<Arc<[(String, vortex_expr::Expression)]>>,
    projected_expr: Option<Expression>,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
    cached_files: Option<Arc<[CachedFileMetadata]>>,
    file_row_ranges: Option<Arc<[Option<Vec<Range<u64>>>]>>,
    file_deleted_rows: Option<Arc<[Option<RowSet>]>>,
    exact_row_index: Option<Arc<dyn ExactRowIndexProvider>>,
    lazy_footer_loader: Option<Arc<dyn LazyFooterLoader>>,
    file_manifest_bounds: Option<Arc<FileManifestBounds>>,
    kv_cache: Option<Arc<ScanKvCache>>,
    config: ScandalTableConfig,
    vortex_session: VortexSession,
    cache: Arc<PlanProperties>,
    shared_state: Arc<Mutex<Arc<OnceCell<SharedScanState>>>>,
    init_exec: Arc<std::sync::OnceLock<Arc<Self>>>,
    cached_static_blueprint: Arc<std::sync::OnceLock<Arc<Blueprint>>>,
    last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
    stream_slots: Arc<StreamSlotTracker>,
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
        let sorted_projected_schema = if is_identity_perm {
            Arc::clone(&projected_schema)
        } else {
            let mut sorted_fields = Vec::with_capacity(sorted_unique.len());
            for &idx in &sorted_unique {
                if let Some(field) = table_schema.fields().get(idx) {
                    sorted_fields.push(Arc::clone(field));
                }
            }
            Arc::new(Schema::new_with_metadata(
                sorted_fields,
                table_schema.metadata().clone(),
            ))
        };
        let partitions = output_partitions.max(1);
        let cache = Arc::new(build_plan_properties(&projected_schema, partitions));
        let metrics = ExecutionPlanMetricsSet::new();
        let global_counters = Arc::new(GlobalScanCounters::new(&metrics));

        let kv_cache = config
            .kv_cache
            .as_ref()
            .or_else(|| config.runtime.as_ref().and_then(|rt| rt.kv_cache()))
            .map(Arc::clone);

        Ok(Self {
            format,
            storage,
            table_schema,
            projected_schema,
            sorted_projected_schema,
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
            order_mode: OrderMode::Unordered,
            ordered_sort_spec: None,
            with_row_address: false,
            runtime_bloom: None,
            zone_sort_order: None,
            nested_field_masks: None,
            pushed_output_exprs: None,
            projected_expr: None,
            file_int_bounds: Arc::new(FxHashMap::default()),
            cached_files: None,
            file_row_ranges: None,
            file_deleted_rows: None,
            exact_row_index: None,
            lazy_footer_loader: None,
            file_manifest_bounds: None,
            kv_cache,
            config,
            vortex_session,
            cache,
            shared_state: Arc::new(Mutex::new(Arc::new(OnceCell::new()))),
            init_exec: Arc::new(std::sync::OnceLock::new()),
            cached_static_blueprint: Arc::new(std::sync::OnceLock::new()),
            last_telemetry: Arc::new(Mutex::new(None)),
            stream_slots: Arc::new(StreamSlotTracker::default()),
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

    /// Attaches per-file sorted disjoint surviving row ranges (e.g. from external n-gram/secondary
    /// index block pruning). Each file's surviving zone windows are intersected with its ranges.
    #[must_use]
    pub fn with_file_row_ranges(
        mut self,
        file_row_ranges: Option<Arc<[Option<Vec<Range<u64>>>]>>,
    ) -> Self {
        self.file_row_ranges = file_row_ranges;
        self
    }

    /// Attaches per-file deleted row positions in file-local coordinates (e.g. external deletion
    /// vectors), applied as window-local `Plan::Deleted` nodes.
    #[must_use]
    pub fn with_file_deleted_rows(
        mut self,
        file_deleted_rows: Option<Arc<[Option<RowSet>]>>,
    ) -> Self {
        self.file_deleted_rows = file_deleted_rows;
        self
    }

    /// Attaches a format-agnostic exact secondary row index (e.g. compact token postings).
    #[must_use]
    pub fn with_exact_row_index(
        mut self,
        exact_row_index: Option<Arc<dyn ExactRowIndexProvider>>,
    ) -> Self {
        self.exact_row_index = exact_row_index;
        self
    }

    /// Attaches an on-demand file footer loader so scans open only the files they actually touch.
    #[must_use]
    pub fn with_lazy_footer_loader(
        mut self,
        lazy_footer_loader: Option<Arc<dyn LazyFooterLoader>>,
    ) -> Self {
        self.lazy_footer_loader = lazy_footer_loader;
        self
    }

    /// Attaches per-file manifest `[min, max]` bounds known without opening file footers.
    #[must_use]
    pub fn with_file_manifest_bounds(
        mut self,
        file_manifest_bounds: Option<Arc<FileManifestBounds>>,
    ) -> Self {
        self.file_manifest_bounds = file_manifest_bounds;
        self
    }

    /// Returns the attached exact secondary row index, if any.
    #[must_use]
    pub fn exact_row_index(&self) -> Option<&Arc<dyn ExactRowIndexProvider>> {
        self.exact_row_index.as_ref()
    }

    /// Returns the attached lazy footer loader, if any.
    #[must_use]
    pub fn lazy_footer_loader(&self) -> Option<&Arc<dyn LazyFooterLoader>> {
        self.lazy_footer_loader.as_ref()
    }

    /// Returns per-file manifest bounds, if any.
    #[must_use]
    pub fn file_manifest_bounds(&self) -> Option<&Arc<FileManifestBounds>> {
        self.file_manifest_bounds.as_ref()
    }

    /// Returns per-file surviving row ranges, if any.
    #[must_use]
    pub fn file_row_ranges(&self) -> Option<&Arc<[Option<Vec<Range<u64>>>]>> {
        self.file_row_ranges.as_ref()
    }

    /// Clones this `ScandalExec` with additional runtime dynamic filters.
    #[must_use]
    pub fn with_dynamic_filters_vec(mut self, dynamic_filters: Vec<Arc<dyn PhysicalExpr>>) -> Self {
        self.dynamic_filters = dynamic_filters;
        self
    }

    /// Returns `true` iff any file carries an external surviving row-range restriction.
    #[must_use]
    pub fn has_file_row_ranges(&self) -> bool {
        self.file_row_ranges
            .as_ref()
            .is_some_and(|ranges| ranges.iter().any(Option::is_some))
    }

    /// Marks this scan as backed by unopened lazy small files (`Plan::Lazy` footer expansion).
    #[must_use]
    pub const fn with_lazy_files(mut self, lazy_files: bool) -> Self {
        self.lazy_files = lazy_files;
        self
    }

    /// Attaches a shared process-wide [`ScanRuntime`] to this `ScandalExec`.
    #[must_use]
    pub fn with_runtime(mut self, runtime: Arc<ScanRuntime>) -> Self {
        self.config = self.config.with_runtime(runtime);
        self
    }

    /// Returns the attached shared [`ScanRuntime`], if configured.
    #[must_use]
    pub const fn runtime(&self) -> Option<&Arc<ScanRuntime>> {
        self.config.runtime()
    }

    /// Attaches a pluggable [`ScanKvCache`] forwarded directly to core `scandal`.
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(Arc::clone(&kv_cache));
        self.config = self.config.with_kv_cache(kv_cache);
        self
    }

    /// Returns the attached [`ScanKvCache`], if configured.
    #[must_use]
    pub const fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.kv_cache.as_ref()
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
        let shared_state = Arc::clone(&self.shared_state.lock());
        let Some(state) = shared_state.get() else {
            if let Some(last) = self.last_telemetry.lock().clone() {
                self.global_counters.sync_from(&last.scan, &last.pump);
                return last;
            }
            return ScandalExecTelemetry::default();
        };
        let scan = state.telemetry();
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

    /// Output [`OrderMode`] (`Unordered`, `RowOrdered`, or `Reverse`).
    #[must_use]
    pub const fn order_mode(&self) -> OrderMode {
        self.order_mode
    }

    /// Declared physical output [`LexOrdering`] when rewritten by [`ZonemapSortEliminationRule`](crate::ZonemapSortEliminationRule).
    #[must_use]
    pub fn output_ordering(&self) -> Option<&LexOrdering> {
        self.ordered_sort_spec.as_ref().map(|s| &s.output_ordering)
    }

    /// Clones this `ScandalExec` configured for a single-partition ordered (`RowOrdered` or `Reverse`)
    /// scan eliminating `SortExec`.
    #[must_use]
    pub fn clone_with_ordered_scan(
        &self,
        order_mode: OrderMode,
        lead_col: FieldId,
        page_granular_parquet: bool,
        verify_intra_zone: bool,
        output_ordering: LexOrdering,
        limit: Option<usize>,
    ) -> Self {
        let mut next = self.fresh_clone();
        next.order_mode = order_mode;
        next.zone_sort_order = None;
        next.output_partitions = 1;
        next.limit = limit;
        next.cache = Arc::new(build_plan_properties_with_ordering(
            &next.projected_schema,
            1,
            Some(&output_ordering),
        ));
        next.ordered_sort_spec = Some(OrderedScanSpec {
            lead_col,
            page_granular_parquet,
            verify_intra_zone,
            output_ordering,
        });
        next
    }

    /// Returns `true` if virtual `(__scandal_file_id, __scandal_row_idx)` columns are appended.
    #[must_use]
    pub const fn has_row_address(&self) -> bool {
        self.with_row_address
    }

    /// Clones this `ScandalExec` with a narrowed `projection` and optional trailing virtual
    /// `(__scandal_file_id: UInt32, __scandal_row_idx: UInt64)` columns (`TopKLateMaterializeProbeRule`).
    pub fn clone_with_projection_and_row_address(
        &self,
        projection: Vec<usize>,
        with_row_address: bool,
    ) -> DFResult<Self> {
        let extra = usize::from(with_row_address) * 2;
        let mut proj_fields = Vec::with_capacity(projection.len() + extra);
        for &idx in &projection {
            let field = self.table_schema.fields().get(idx).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Projection index {idx} out of bounds for schema with {} fields",
                    self.table_schema.fields().len()
                ))
            })?;
            proj_fields.push(Arc::clone(field));
        }
        let mut sorted_unique = projection.clone();
        sorted_unique.sort_unstable();
        sorted_unique.dedup();
        let mut perm_vec = Vec::with_capacity(projection.len() + extra);
        for &idx in &projection {
            let pos = sorted_unique.binary_search(&idx).unwrap_or(0);
            perm_vec.push(pos);
        }
        if with_row_address {
            let base = sorted_unique.len();
            proj_fields.push(Arc::new(ArrowField::new(
                crate::rules::topk_probe::ROW_ADDR_FILE_ID_COL,
                DataType::UInt32,
                false,
            )));
            proj_fields.push(Arc::new(ArrowField::new(
                crate::rules::topk_probe::ROW_ADDR_ROW_IDX_COL,
                DataType::UInt64,
                false,
            )));
            perm_vec.push(base);
            perm_vec.push(base + 1);
        }
        let is_identity_perm = (projection.len() + extra) == (sorted_unique.len() + extra)
            && perm_vec.iter().enumerate().all(|(i, &p)| i == p);
        let projected_schema = Arc::new(Schema::new_with_metadata(
            proj_fields,
            self.table_schema.metadata().clone(),
        ));
        let sorted_projected_schema = if is_identity_perm {
            Arc::clone(&projected_schema)
        } else {
            let mut sorted_fields = Vec::with_capacity(sorted_unique.len() + extra);
            for &idx in &sorted_unique {
                if let Some(field) = self.table_schema.fields().get(idx) {
                    sorted_fields.push(Arc::clone(field));
                }
            }
            if with_row_address {
                sorted_fields.push(Arc::new(ArrowField::new(
                    crate::rules::topk_probe::ROW_ADDR_FILE_ID_COL,
                    DataType::UInt32,
                    false,
                )));
                sorted_fields.push(Arc::new(ArrowField::new(
                    crate::rules::topk_probe::ROW_ADDR_ROW_IDX_COL,
                    DataType::UInt64,
                    false,
                )));
            }
            Arc::new(Schema::new_with_metadata(
                sorted_fields,
                self.table_schema.metadata().clone(),
            ))
        };

        let mut next = self.fresh_clone();
        next.projection = projection;
        next.projected_schema = projected_schema;
        next.sorted_projected_schema = sorted_projected_schema;
        next.col_perm = Arc::from(perm_vec);
        next.is_identity_perm = is_identity_perm;
        next.with_row_address = with_row_address;
        next.ordered_sort_spec = None;
        next.order_mode = OrderMode::Unordered;
        next.cache = Arc::new(build_plan_properties(
            &next.projected_schema,
            next.output_partitions,
        ));
        Ok(next)
    }

    /// Returns the attached [`RuntimeBloomAttachment`](crate::rules::RuntimeBloomAttachment), if configured.
    #[must_use]
    pub const fn runtime_bloom(&self) -> Option<&Arc<crate::rules::RuntimeBloomAttachment>> {
        self.runtime_bloom.as_ref()
    }

    /// Clones this `ScandalExec` with a [`RuntimeBloomAttachment`](crate::rules::RuntimeBloomAttachment).
    #[must_use]
    pub fn clone_with_runtime_bloom(
        &self,
        attachment: Arc<crate::rules::RuntimeBloomAttachment>,
    ) -> Self {
        let mut next = self.fresh_clone();
        next.runtime_bloom = Some(attachment);
        next
    }

    /// Optional narrowed nested [`FieldMask`]s pushed down by [`NestedFieldProjectionRule`](crate::NestedFieldProjectionRule).
    #[must_use]
    pub fn nested_field_masks(&self) -> Option<&[FieldMask]> {
        self.nested_field_masks.as_deref()
    }

    /// Clones this `ScandalExec` with narrowed nested [`FieldMask`]s while preserving its exact
    /// output `SchemaRef` (`StructArray` sibling fields are padded without I/O in `reconcile_batch`).
    #[must_use]
    pub fn clone_with_nested_field_masks(&self, masks: Vec<FieldMask>) -> Self {
        let mut next = self.fresh_clone();
        next.nested_field_masks = Some(Arc::from(masks));
        next
    }

    /// Optional pushed output expressions (`Emit::Project(pack(...))`) from [`ScandalProjectionPushdownRule`](crate::optimizer::ScandalProjectionPushdownRule).
    #[must_use]
    pub fn pushed_output_exprs(&self) -> Option<&[(String, vortex_expr::Expression)]> {
        self.pushed_output_exprs.as_deref()
    }

    /// Clones this `ScandalExec` with pushed Vortex output projection expressions and target Arrow schema.
    #[must_use]
    pub fn clone_with_pushed_output_exprs(
        &self,
        exprs: Vec<(String, vortex_expr::Expression)>,
        output_schema: SchemaRef,
    ) -> Self {
        let mut next = self.fresh_clone();
        let n = exprs.len();
        next.pushed_output_exprs = Some(Arc::from(exprs));
        next.projected_expr = None;
        next.projected_schema = Arc::clone(&output_schema);
        next.sorted_projected_schema = Arc::clone(&output_schema);
        next.col_perm = Arc::from((0..n).collect::<Vec<_>>());
        next.is_identity_perm = true;
        next.nested_field_masks = None;
        next.cache = Arc::new(build_plan_properties(
            &output_schema,
            self.output_partitions,
        ));
        next
    }

    /// Optional pushed-down `Emit::Project` Vortex expression (e.g. `try_variant_get` projections).
    #[must_use]
    pub fn projected_expr(&self) -> Option<&Expression> {
        self.projected_expr.as_ref()
    }

    /// Clones this `ScandalExec` with a pushed-down `Emit::Project` expression and output schema
    /// (preserving `self.projection` so already-attached `dynamic_filters` stay aligned).
    #[must_use]
    pub fn clone_with_projected_expr(&self, expr: Expression, output_schema: SchemaRef) -> Self {
        let n = output_schema.fields().len();
        let identity: Vec<usize> = (0..n).collect();
        let mut next = self.fresh_clone();
        next.projected_expr = Some(expr);
        next.pushed_output_exprs = None;
        next.projected_schema = Arc::clone(&output_schema);
        next.sorted_projected_schema = Arc::clone(&output_schema);
        next.col_perm = Arc::from(identity.as_slice());
        next.is_identity_perm = true;
        next.cache = Arc::new(build_plan_properties(
            &output_schema,
            self.output_partitions,
        ));
        next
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

    /// Returns `true` iff any backing file or partition carries row-level delete vectors.
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.storage.has_deletes()
            || self.config.has_deletes
            || self
                .file_deleted_rows
                .as_ref()
                .is_some_and(|d| d.iter().any(Option::is_some))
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

    /// Exact non-null integer `[min, max]` file bounds per table column, if cached.
    #[must_use]
    pub(crate) const fn file_int_bounds(&self) -> &Arc<FxHashMap<FieldId, (i64, i64)>> {
        &self.file_int_bounds
    }

    /// Clones this `ScandalExec` over the full `table_schema` (`0..N`) with `pushed_predicates`
    /// and `dynamic_filters` (in `table_schema` coordinates), used by [`ScandalUnnestExec`](crate::ScandalUnnestExec).
    #[must_use]
    pub(crate) fn clone_with_table_filters(
        &self,
        pushed_predicates: Vec<PushedPredicate>,
        dynamic_filters: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        let n = self.table_schema.fields().len();
        let identity: Vec<usize> = (0..n).collect();
        let col_perm: Arc<[usize]> = Arc::from(identity.as_slice());
        let mut next = self.fresh_clone();
        next.projected_schema = Arc::clone(&self.table_schema);
        next.sorted_projected_schema = Arc::clone(&self.table_schema);
        next.projection = identity;
        next.col_perm = col_perm;
        next.is_identity_perm = true;
        next.pushed_predicates = pushed_predicates;
        next.dynamic_filters = dynamic_filters;
        next.limit = None;
        next.zone_sort_order = None;
        next.nested_field_masks = None;
        next.pushed_output_exprs = None;
        next.projected_expr = None;
        next
    }

    fn fresh_clone(&self) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        let global_counters = Arc::new(GlobalScanCounters::new(&metrics));
        Self {
            format: self.format,
            storage: self.storage.clone(),
            table_schema: Arc::clone(&self.table_schema),
            projected_schema: Arc::clone(&self.projected_schema),
            sorted_projected_schema: Arc::clone(&self.sorted_projected_schema),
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
            order_mode: self.order_mode,
            ordered_sort_spec: self.ordered_sort_spec.clone(),
            with_row_address: self.with_row_address,
            runtime_bloom: self.runtime_bloom.as_ref().map(Arc::clone),
            zone_sort_order: self.zone_sort_order,
            nested_field_masks: self.nested_field_masks.as_ref().map(Arc::clone),
            pushed_output_exprs: self.pushed_output_exprs.as_ref().map(Arc::clone),
            projected_expr: self.projected_expr.clone(),
            file_int_bounds: Arc::clone(&self.file_int_bounds),
            cached_files: self.cached_files.as_ref().map(Arc::clone),
            file_row_ranges: self.file_row_ranges.as_ref().map(Arc::clone),
            file_deleted_rows: self.file_deleted_rows.as_ref().map(Arc::clone),
            exact_row_index: self.exact_row_index.as_ref().map(Arc::clone),
            lazy_footer_loader: self.lazy_footer_loader.as_ref().map(Arc::clone),
            file_manifest_bounds: self.file_manifest_bounds.as_ref().map(Arc::clone),
            kv_cache: self.kv_cache.as_ref().map(Arc::clone),
            config: self.config.clone(),
            vortex_session: self.vortex_session.clone(),
            cache: Arc::clone(&self.cache),
            shared_state: Arc::new(Mutex::new(Arc::new(OnceCell::new()))),
            init_exec: Arc::new(std::sync::OnceLock::new()),
            cached_static_blueprint: Arc::new(std::sync::OnceLock::new()),
            last_telemetry: Arc::new(Mutex::new(None)),
            stream_slots: Arc::new(StreamSlotTracker::default()),
            metrics,
            global_counters,
        }
    }

    #[expect(dead_code)]
    pub(crate) fn cached_file_count(&self) -> usize {
        self.cached_files.as_ref().map_or(0, |c| c.len())
    }

    fn subset_storage_by_indices(&self, indices: &[usize]) -> ScandalStorage {
        match &self.storage {
            ScandalStorage::LocalFiles { files } => {
                let sub: Vec<_> = indices
                    .iter()
                    .filter_map(|&i| files.get(i).cloned())
                    .collect();
                ScandalStorage::LocalFiles {
                    files: Arc::from(sub),
                }
            }
            ScandalStorage::ObjectStore { store, objects } => {
                let sub: Vec<_> = indices
                    .iter()
                    .filter_map(|&i| objects.get(i).cloned())
                    .collect();
                ScandalStorage::ObjectStore {
                    store: Arc::clone(store),
                    objects: Arc::from(sub),
                }
            }
            ScandalStorage::Mixed { store, partitions } => {
                let sub: Vec<_> = indices
                    .iter()
                    .filter_map(|&i| partitions.get(i).cloned())
                    .collect();
                ScandalStorage::Mixed {
                    store: Arc::clone(store),
                    partitions: Arc::from(sub),
                }
            }
        }
    }

    pub(crate) fn with_selected_files(&self, selected: &[usize]) -> Self {
        let mut clone = self.fresh_clone();
        let n = self.storage.num_files();
        if n == 0 {
            return clone;
        }
        let valid: Vec<usize> = selected.iter().copied().filter(|&i| i < n).collect();
        clone.storage = self.subset_storage_by_indices(&valid);
        if let Some(ref cf) = self.cached_files {
            let sub_cf: Vec<_> = valid.iter().filter_map(|&i| cf.get(i).cloned()).collect();
            clone.cached_files = Some(Arc::from(sub_cf));
        }
        if let Some(ref fr) = self.file_row_ranges {
            let sub_fr: Vec<_> = valid
                .iter()
                .map(|&i| fr.get(i).cloned().flatten())
                .collect();
            clone.file_row_ranges = Some(Arc::from(sub_fr));
        }
        if let Some(ref fd) = self.file_deleted_rows {
            let sub_fd: Vec<_> = valid
                .iter()
                .map(|&i| fd.get(i).cloned().flatten())
                .collect();
            clone.file_deleted_rows = Some(Arc::from(sub_fd));
        }
        if let Some(ref bounds) = self.file_manifest_bounds {
            clone.file_manifest_bounds = Some(Arc::new(bounds.subset(&valid)));
        }
        if let Some(ref idx) = self.exact_row_index {
            clone.exact_row_index = Some(Arc::new(SubsetExactRowIndex::new(
                Arc::clone(idx),
                valid.clone(),
            )));
        }
        if let Some(ref loader) = self.lazy_footer_loader {
            clone.lazy_footer_loader = Some(Arc::new(SubsetLazyFooterLoader::new(
                Arc::clone(loader),
                valid,
            )));
        }
        clone
    }

    /// On-demand hydration of cached Vortex footers and `ZonedV2` segments for `expr` via
    /// [`LazyFooterLoader`] when `cached_files` was left `None` for zero-eager-footer planning.
    pub(crate) async fn ensure_cached_vortex_metadata(
        &self,
        expr: &vortex_expr::Expression,
    ) -> DFResult<Option<Self>> {
        if self.cached_files.is_some()
            || self.format != ScandalFormat::Vortex
            || self.with_row_address
            || self.exact_row_index.is_some()
        {
            return Ok(None);
        }
        let Some(loader) = self.lazy_footer_loader.as_ref() else {
            return Ok(None);
        };
        let n = self.storage.num_files();
        if n == 0 {
            return Ok(None);
        }
        let mut needed_cols: Vec<FieldId> = Vec::new();
        let mut variant_targets = Vec::new();
        scandal_vortex::collect_promoted_variant_targets_unbound(expr, &mut variant_targets);
        for t in &variant_targets {
            if let Ok(idx) = self.table_schema.index_of(t.0.as_ref()) {
                let fid = FieldId(idx);
                if !needed_cols.contains(&fid) {
                    needed_cols.push(fid);
                }
            }
        }
        if needed_cols.is_empty()
            && let Some(col_name) = expr
                .as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
                .filter(|_| expr.children().len() == 1 && expr.child(0).is_root())
            && let Ok(idx) = self.table_schema.index_of(col_name.as_ref())
        {
            needed_cols.push(FieldId(idx));
        }
        let all_files: Vec<usize> = (0..n).collect();
        let loaded = loader.load_files(&all_files, &needed_cols).await?;
        Ok(Some(
            self.fresh_clone()
                .with_cached_metadata(Some(Arc::from(loaded))),
        ))
    }

    /// Reads whole-file `min` (or `max`) `i64` bounds for `val_expr` directly from cached Vortex
    /// footers and preloaded `Zoned` segments in memory (zero I/O). Supports both top-level
    /// columns (`get_item`) and completely-shredded `variant_get` leaves.
    pub(crate) fn cached_vortex_file_i64_bounds(
        &self,
        val_expr: &vortex_expr::Expression,
        is_max: bool,
    ) -> Option<Vec<(Option<i64>, usize)>> {
        use vortex_array::VortexSessionExecute as _;
        use vortex_array::arrays::StructArray;
        use vortex_array::serde::SerializedArray;
        use vortex_array::stats::Stat;
        use vortex_layout::layouts::file_stats::FileStats;
        use vortex_layout::layouts::flat::Flat;
        use vortex_layout::layouts::zoned::Zoned;

        if self.format != ScandalFormat::Vortex
            || self.with_row_address
            || self.exact_row_index.is_some()
        {
            return None;
        }
        let cached = self.cached_files.as_ref()?;
        if cached.is_empty() {
            return None;
        }

        // Parse either `get_item(root, col)` or `variant_get(get_item(root, col), path, dtype)`.
        let mut variant_targets = Vec::new();
        scandal_vortex::collect_promoted_variant_targets_unbound(val_expr, &mut variant_targets);
        let direct_col: Option<String> = if variant_targets.is_empty() {
            val_expr
                .as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
                .filter(|_| val_expr.children().len() == 1 && val_expr.child(0).is_root())
                .map(|n| n.as_ref().to_string())
        } else {
            None
        };
        if variant_targets.len() != 1 && direct_col.is_none() {
            return None;
        }

        let stat = if is_max { Stat::Max } else { Stat::Min };
        let trunc_name = if is_max {
            "max_is_truncated"
        } else {
            "min_is_truncated"
        };
        let mut ctx = self.vortex_session.create_execution_ctx();
        let mut out = Vec::with_capacity(cached.len());

        for (file_idx, item) in cached.iter().enumerate() {
            // Skip files explicitly excluded by existing file_row_ranges.
            if let Some(ref fr) = self.file_row_ranges
                && let Some(Some(ranges)) = fr.get(file_idx)
                && ranges.is_empty()
            {
                continue;
            }
            let CachedFileMetadata::Vortex {
                footer,
                zone_segments,
                ..
            } = item
            else {
                return None;
            };

            let field_layout_opt = if let Some((src_col, path, dt)) = variant_targets.first() {
                scandal_vortex::resolve_complete_shredded_leaf(footer.layout(), src_col, path, dt)
                    .ok()
                    .flatten()
            } else if let Some(ref col_name) = direct_col {
                let mut root = Arc::clone(footer.layout());
                while let Some(fs) = root.as_opt::<FileStats>() {
                    root = match fs.child() {
                        Ok(c) => c,
                        Err(_) => break,
                    };
                }
                root.dtype()
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.find(col_name.as_str()))
                    .and_then(|idx| root.slot(idx + 1).ok().flatten())
            } else {
                None
            };

            let mut bound: Option<i64> = None;
            if let Some(mut fl) = field_layout_opt {
                while let Some(fs) = fl.as_opt::<FileStats>() {
                    fl = match fs.child() {
                        Ok(c) => c,
                        Err(_) => break,
                    };
                }
                if let Some(zoned) = fl.as_opt::<Zoned>() {
                    // Pick the coarsest zone map (largest zone_len, typically 1-row whole-file `zones_0`).
                    if let Some((slot_idx, _)) = zoned
                        .zone_maps()
                        .iter()
                        .enumerate()
                        .filter(|(_, zm)| !zm.aggregate_fns().is_empty())
                        .filter_map(|(idx, zm)| {
                            let zl = u64::try_from(zm.zone_len()).ok()?;
                            (zl > 0).then_some((idx + 1, zl))
                        })
                        .max_by_key(|&(_, zl)| zl)
                        && let Ok(Some(stats_layout)) = fl.slot(slot_idx)
                        && let Some(flat) = stats_layout.as_opt::<Flat>()
                        && let Some(&seg_id) = stats_layout.segment_ids().first()
                        && let Some(handle) = zone_segments.get(&(*seg_id))
                    {
                        let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
                        if nzones > 0
                            && let Ok(parts) = match flat.array_tree() {
                                Some(tree) => SerializedArray::from_flatbuffer_and_segment(
                                    tree.clone(),
                                    handle.clone(),
                                ),
                                None => SerializedArray::try_from(handle.clone()),
                            }
                            && let Ok(arr) = parts.decode(
                                stats_layout.dtype(),
                                nzones,
                                flat.array_ctx(),
                                &self.vortex_session,
                            )
                            && let Ok(st) = arr.execute::<StructArray>(&mut ctx)
                            && let Ok(Some(stat_col)) = canon_stat_field(&st, stat, &mut ctx)
                        {
                            let trunc_col =
                                canon_named_field(&st, trunc_name, &mut ctx).ok().flatten();
                            let mut all_known = true;
                            for z in 0..nzones {
                                let is_trunc = trunc_col
                                    .as_ref()
                                    .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                                    .and_then(|s| s.as_bool_opt()?.value())
                                    .unwrap_or(false);
                                if is_trunc {
                                    all_known = false;
                                    break;
                                }
                                let val_opt = stat_col
                                    .execute_scalar(z, &mut ctx)
                                    .ok()
                                    .and_then(|s| s.as_primitive_opt()?.as_::<i64>());
                                let Some(v) = val_opt else {
                                    all_known = false;
                                    break;
                                };
                                bound = Some(match bound {
                                    None => v,
                                    Some(cur) => {
                                        if is_max {
                                            cur.max(v)
                                        } else {
                                            cur.min(v)
                                        }
                                    }
                                });
                            }
                            if !all_known {
                                bound = None;
                            }
                        }
                    }
                }
            }
            out.push((bound, file_idx));
        }

        Some(out)
    }

    /// Clones this [`ScandalExec`] narrowing scanning strictly to the specified `(file_idx, ranges)`
    /// pairs (all other files receive empty row ranges and are skipped with zero I/O).
    pub(crate) fn with_selected_file_ranges(&self, selected: &[(usize, Vec<Range<u64>>)]) -> Self {
        let mut clone = self.fresh_clone();
        let n = self.storage.num_files();
        if n == 0 {
            return clone;
        }
        let mut indices = Vec::with_capacity(selected.len());
        let mut ranges = Vec::with_capacity(selected.len());
        for (idx, rs) in selected {
            if *idx < n && !rs.is_empty() {
                indices.push(*idx);
                ranges.push(Some(rs.clone()));
            }
        }
        clone.storage = self.subset_storage_by_indices(&indices);
        if let Some(ref cf) = self.cached_files {
            let sub_cf: Vec<_> = indices.iter().filter_map(|&i| cf.get(i).cloned()).collect();
            clone.cached_files = Some(Arc::from(sub_cf));
        }
        clone.file_row_ranges = Some(Arc::from(ranges));
        if let Some(ref fd) = self.file_deleted_rows {
            let sub_fd: Vec<_> = indices
                .iter()
                .map(|&i| fd.get(i).cloned().flatten())
                .collect();
            clone.file_deleted_rows = Some(Arc::from(sub_fd));
        }
        if let Some(ref bounds) = self.file_manifest_bounds {
            clone.file_manifest_bounds = Some(Arc::new(bounds.subset(&indices)));
        }
        if let Some(ref idx) = self.exact_row_index {
            clone.exact_row_index = Some(Arc::new(SubsetExactRowIndex::new(
                Arc::clone(idx),
                indices.clone(),
            )));
        }
        if let Some(ref loader) = self.lazy_footer_loader {
            clone.lazy_footer_loader = Some(Arc::new(SubsetLazyFooterLoader::new(
                Arc::clone(loader),
                indices,
            )));
        }
        clone
    }

    /// Partitions all rows of cached Vortex files using finest-granularity `ZonedV2` per-zone
    /// `(min, max, null_count)` stats for a microsecond-timestamp `i64` expression into:
    /// - 24 constant-hour buckets (`hour_buckets[h]`: `(file_idx, coalesced_ranges)` where every
    ///   row is provably non-null and maps to UTC hour `h`), and
    /// - `mixed`: boundary/nullable/unknown zones requiring the timestamp column to be read.
    pub(crate) fn cached_vortex_zone_i64_hours(
        &self,
        ts_expr: &vortex_expr::Expression,
    ) -> Option<ZoneHourPartition> {
        use vortex_array::VortexSessionExecute as _;
        use vortex_array::arrays::StructArray;
        use vortex_array::serde::SerializedArray;
        use vortex_array::stats::Stat;
        use vortex_layout::layouts::file_stats::FileStats;
        use vortex_layout::layouts::flat::Flat;
        use vortex_layout::layouts::zoned::Zoned;

        const US_PER_HOUR: i64 = 3_600_000_000;

        if self.format != ScandalFormat::Vortex
            || self.with_row_address
            || self.exact_row_index.is_some()
        {
            return None;
        }
        let cached = self.cached_files.as_ref()?;
        if cached.is_empty() {
            return None;
        }

        let mut variant_targets = Vec::new();
        scandal_vortex::collect_promoted_variant_targets_unbound(ts_expr, &mut variant_targets);
        let direct_col: Option<String> = if variant_targets.is_empty() {
            ts_expr
                .as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
                .filter(|_| ts_expr.children().len() == 1 && ts_expr.child(0).is_root())
                .map(|n| n.as_ref().to_string())
        } else {
            None
        };
        if variant_targets.len() != 1 && direct_col.is_none() {
            return None;
        }

        fn push_coalesced(out: &mut Vec<Range<u64>>, r: Range<u64>) {
            if r.start >= r.end {
                return;
            }
            if let Some(last) = out.last_mut()
                && last.end == r.start
            {
                last.end = r.end;
            } else {
                out.push(r);
            }
        }

        fn intersect_with_existing(
            r: Range<u64>,
            existing: Option<&[Range<u64>]>,
            out: &mut Vec<Range<u64>>,
        ) {
            let Some(ex) = existing else {
                push_coalesced(out, r);
                return;
            };
            for er in ex {
                let s = r.start.max(er.start);
                let e = r.end.min(er.end);
                if s < e {
                    push_coalesced(out, s..e);
                }
            }
        }

        let mut ctx = self.vortex_session.create_execution_ctx();
        let mut hour_buckets: [Vec<(usize, Vec<Range<u64>>)>; 24] =
            std::array::from_fn(|_| Vec::new());
        let mut mixed: Vec<(usize, Vec<Range<u64>>)> = Vec::new();
        let mut constant_rows = 0u64;
        let mut total_rows = 0u64;

        for (file_idx, item) in cached.iter().enumerate() {
            let existing_ranges: Option<&[Range<u64>]> = self
                .file_row_ranges
                .as_ref()
                .and_then(|fr| fr.get(file_idx))
                .and_then(|opt| opt.as_deref());
            if let Some(ex) = existing_ranges
                && ex.is_empty()
            {
                continue;
            }
            let CachedFileMetadata::Vortex {
                footer,
                zone_segments,
                ..
            } = item
            else {
                return None;
            };

            let file_rows = footer.layout().row_count();
            if file_rows == 0 {
                continue;
            }

            let field_layout_opt = if let Some((src_col, path, dt)) = variant_targets.first() {
                scandal_vortex::resolve_complete_shredded_leaf(footer.layout(), src_col, path, dt)
                    .ok()
                    .flatten()
            } else if let Some(ref col_name) = direct_col {
                let mut root = Arc::clone(footer.layout());
                while let Some(fs) = root.as_opt::<FileStats>() {
                    root = match fs.child() {
                        Ok(c) => c,
                        Err(_) => break,
                    };
                }
                root.dtype()
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.find(col_name.as_str()))
                    .and_then(|idx| root.slot(idx + 1).ok().flatten())
            } else {
                None
            };

            let mut file_hours: [Vec<Range<u64>>; 24] = std::array::from_fn(|_| Vec::new());
            let mut file_mixed: Vec<Range<u64>> = Vec::new();
            let mut handled = false;

            if let Some(mut fl) = field_layout_opt {
                while let Some(fs) = fl.as_opt::<FileStats>() {
                    fl = match fs.child() {
                        Ok(c) => c,
                        Err(_) => break,
                    };
                }
                if let Some(zoned) = fl.as_opt::<Zoned>()
                    && let Some((slot_idx, zone_len)) = zoned
                        .zone_maps()
                        .iter()
                        .enumerate()
                        .filter(|(_, zm)| !zm.aggregate_fns().is_empty())
                        .filter_map(|(idx, zm)| {
                            let zl = u64::try_from(zm.zone_len()).ok()?;
                            (zl > 0).then_some((idx + 1, zl))
                        })
                        .min_by_key(|&(_, zl)| zl)
                    && let Ok(Some(stats_layout)) = fl.slot(slot_idx)
                    && let Some(flat) = stats_layout.as_opt::<Flat>()
                    && let Some(&seg_id) = stats_layout.segment_ids().first()
                    && let Some(handle) = zone_segments.get(&(*seg_id))
                {
                    let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
                    if nzones > 0
                        && let Ok(parts) = match flat.array_tree() {
                            Some(tree) => SerializedArray::from_flatbuffer_and_segment(
                                tree.clone(),
                                handle.clone(),
                            ),
                            None => SerializedArray::try_from(handle.clone()),
                        }
                        && let Ok(arr) = parts.decode(
                            stats_layout.dtype(),
                            nzones,
                            flat.array_ctx(),
                            &self.vortex_session,
                        )
                        && let Ok(st) = arr.execute::<StructArray>(&mut ctx)
                        && let Ok(Some(min_col)) = canon_stat_field(&st, Stat::Min, &mut ctx)
                        && let Ok(Some(max_col)) = canon_stat_field(&st, Stat::Max, &mut ctx)
                        && let Ok(Some(nc_col)) = canon_stat_field(&st, Stat::NullCount, &mut ctx)
                    {
                        let min_trunc = canon_named_field(&st, "min_is_truncated", &mut ctx)
                            .ok()
                            .flatten();
                        let max_trunc = canon_named_field(&st, "max_is_truncated", &mut ctx)
                            .ok()
                            .flatten();

                        let mut covered_end = 0u64;
                        for z in 0..nzones {
                            let start = (z as u64).saturating_mul(zone_len);
                            if start >= file_rows {
                                break;
                            }
                            let end = start.saturating_add(zone_len).min(file_rows);
                            covered_end = end;

                            let is_mt = min_trunc
                                .as_ref()
                                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                                .and_then(|s| s.as_bool_opt()?.value())
                                .unwrap_or(false);
                            let is_xt = max_trunc
                                .as_ref()
                                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                                .and_then(|s| s.as_bool_opt()?.value())
                                .unwrap_or(false);
                            let nc_opt = nc_col
                                .execute_scalar(z, &mut ctx)
                                .ok()
                                .and_then(|s| s.as_primitive_opt()?.as_::<u64>());
                            let mn_opt = min_col
                                .execute_scalar(z, &mut ctx)
                                .ok()
                                .and_then(|s| s.as_primitive_opt()?.as_::<i64>());
                            let mx_opt = max_col
                                .execute_scalar(z, &mut ctx)
                                .ok()
                                .and_then(|s| s.as_primitive_opt()?.as_::<i64>());

                            if !is_mt
                                && !is_xt
                                && nc_opt == Some(0)
                                && let (Some(mn), Some(mx)) = (mn_opt, mx_opt)
                            {
                                let h_min = mn.div_euclid(US_PER_HOUR);
                                let h_max = mx.div_euclid(US_PER_HOUR);
                                if h_min == h_max {
                                    let h = h_min.rem_euclid(24) as usize;
                                    intersect_with_existing(
                                        start..end,
                                        existing_ranges,
                                        &mut file_hours[h],
                                    );
                                    continue;
                                }
                            }
                            intersect_with_existing(start..end, existing_ranges, &mut file_mixed);
                        }
                        if covered_end < file_rows {
                            intersect_with_existing(
                                covered_end..file_rows,
                                existing_ranges,
                                &mut file_mixed,
                            );
                        }
                        handled = true;
                    }
                }
            }

            if !handled {
                intersect_with_existing(0..file_rows, existing_ranges, &mut file_mixed);
            }

            for h in 0..24 {
                if !file_hours[h].is_empty() {
                    let rows_h: u64 = file_hours[h].iter().map(|r| r.end - r.start).sum();
                    constant_rows += rows_h;
                    total_rows += rows_h;
                    hour_buckets[h].push((file_idx, std::mem::take(&mut file_hours[h])));
                }
            }
            if !file_mixed.is_empty() {
                let rows_m: u64 = file_mixed.iter().map(|r| r.end - r.start).sum();
                total_rows += rows_m;
                mixed.push((file_idx, file_mixed));
            }
        }

        Some(ZoneHourPartition {
            hour_buckets,
            mixed,
            constant_rows,
            total_rows,
        })
    }

    /// Fast in-memory extraction of per-file whole-column `i64` `(min, max)` bounds from cached
    /// Vortex `ZonedV2` `zones_0` segments (zero disk I/O), returning `(Option<(min, max)>, file_idx)`
    /// for every active file.
    pub(crate) fn cached_vortex_file_i64_min_max(
        &self,
        val_expr: &vortex_expr::Expression,
    ) -> Option<Vec<(Option<(i64, i64)>, usize)>> {
        use vortex_array::VortexSessionExecute as _;
        use vortex_array::arrays::StructArray;
        use vortex_array::serde::SerializedArray;
        use vortex_array::stats::Stat;
        use vortex_layout::layouts::file_stats::FileStats;
        use vortex_layout::layouts::flat::Flat;
        use vortex_layout::layouts::zoned::Zoned;

        if self.format != ScandalFormat::Vortex
            || self.with_row_address
            || self.exact_row_index.is_some()
        {
            return None;
        }
        let cached = self.cached_files.as_ref()?;
        if cached.is_empty() {
            return None;
        }

        let mut variant_targets = Vec::new();
        scandal_vortex::collect_promoted_variant_targets_unbound(val_expr, &mut variant_targets);
        let direct_col: Option<String> = if variant_targets.is_empty() {
            val_expr
                .as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
                .filter(|_| val_expr.children().len() == 1 && val_expr.child(0).is_root())
                .map(|n| n.as_ref().to_string())
        } else {
            None
        };
        if variant_targets.len() != 1 && direct_col.is_none() {
            return None;
        }

        let mut ctx = self.vortex_session.create_execution_ctx();
        let mut out = Vec::with_capacity(cached.len());

        for (file_idx, item) in cached.iter().enumerate() {
            if let Some(ref fr) = self.file_row_ranges
                && let Some(Some(ranges)) = fr.get(file_idx)
                && ranges.is_empty()
            {
                continue;
            }
            let CachedFileMetadata::Vortex {
                footer,
                zone_segments,
                ..
            } = item
            else {
                return None;
            };

            let field_layout_opt = if let Some((src_col, path, dt)) = variant_targets.first() {
                scandal_vortex::resolve_complete_shredded_leaf(footer.layout(), src_col, path, dt)
                    .ok()
                    .flatten()
            } else if let Some(ref col_name) = direct_col {
                let mut root = Arc::clone(footer.layout());
                while let Some(fs) = root.as_opt::<FileStats>() {
                    root = match fs.child() {
                        Ok(c) => c,
                        Err(_) => break,
                    };
                }
                root.dtype()
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.find(col_name.as_str()))
                    .and_then(|idx| root.slot(idx + 1).ok().flatten())
            } else {
                None
            };

            let mut bounds: Option<(i64, i64)> = None;
            if let Some(mut fl) = field_layout_opt {
                while let Some(fs) = fl.as_opt::<FileStats>() {
                    fl = match fs.child() {
                        Ok(c) => c,
                        Err(_) => break,
                    };
                }
                if let Some(zoned) = fl.as_opt::<Zoned>()
                    && let Some((slot_idx, _)) = zoned
                        .zone_maps()
                        .iter()
                        .enumerate()
                        .filter(|(_, zm)| !zm.aggregate_fns().is_empty())
                        .filter_map(|(idx, zm)| {
                            let zl = u64::try_from(zm.zone_len()).ok()?;
                            (zl > 0).then_some((idx + 1, zl))
                        })
                        .max_by_key(|&(_, zl)| zl)
                    && let Ok(Some(stats_layout)) = fl.slot(slot_idx)
                    && let Some(flat) = stats_layout.as_opt::<Flat>()
                    && let Some(&seg_id) = stats_layout.segment_ids().first()
                    && let Some(handle) = zone_segments.get(&(*seg_id))
                {
                    let nzones = usize::try_from(stats_layout.row_count()).unwrap_or(0);
                    if nzones > 0
                        && let Ok(parts) = match flat.array_tree() {
                            Some(tree) => SerializedArray::from_flatbuffer_and_segment(
                                tree.clone(),
                                handle.clone(),
                            ),
                            None => SerializedArray::try_from(handle.clone()),
                        }
                        && let Ok(arr) = parts.decode(
                            stats_layout.dtype(),
                            nzones,
                            flat.array_ctx(),
                            &self.vortex_session,
                        )
                        && let Ok(st) = arr.execute::<StructArray>(&mut ctx)
                        && let Ok(Some(min_col)) = canon_stat_field(&st, Stat::Min, &mut ctx)
                        && let Ok(Some(max_col)) = canon_stat_field(&st, Stat::Max, &mut ctx)
                    {
                        let min_trunc = canon_named_field(&st, "min_is_truncated", &mut ctx)
                            .ok()
                            .flatten();
                        let max_trunc = canon_named_field(&st, "max_is_truncated", &mut ctx)
                            .ok()
                            .flatten();
                        let mut all_known = true;
                        for z in 0..nzones {
                            let is_mt = min_trunc
                                .as_ref()
                                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                                .and_then(|s| s.as_bool_opt()?.value())
                                .unwrap_or(false);
                            let is_xt = max_trunc
                                .as_ref()
                                .and_then(|c| c.execute_scalar(z, &mut ctx).ok())
                                .and_then(|s| s.as_bool_opt()?.value())
                                .unwrap_or(false);
                            if is_mt || is_xt {
                                all_known = false;
                                break;
                            }
                            let mn_opt = min_col
                                .execute_scalar(z, &mut ctx)
                                .ok()
                                .and_then(|s| s.as_primitive_opt()?.as_::<i64>());
                            let mx_opt = max_col
                                .execute_scalar(z, &mut ctx)
                                .ok()
                                .and_then(|s| s.as_primitive_opt()?.as_::<i64>());
                            let (Some(mn), Some(mx)) = (mn_opt, mx_opt) else {
                                all_known = false;
                                break;
                            };
                            bounds = Some(match bounds {
                                None => (mn, mx),
                                Some((cmn, cmx)) => (cmn.min(mn), cmx.max(mx)),
                            });
                        }
                        if !all_known {
                            bounds = None;
                        }
                    }
                }
            }
            out.push((bounds, file_idx));
        }

        Some(out)
    }

    /// Lowers all backing files/partitions into a root [`Plan`] + [`IoScheduler`] + [`SharedIoPump`],
    /// attaching per-zone statistics for `extra_zone_cols` and optionally using 1-zone morsels.
    #[cfg(test)]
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
        let (root_plan, blueprint, open_cols, scheduler, pump, is_cloud_coalesced, _) = self
            .open_plan_with_zone_cols_and_dyn_pruning(
                extra_zone_cols,
                &[],
                one_zone_per_morsel,
                &OpenTimeDynamicPruning::default(),
                None,
                None,
            )
            .await?;
        Ok((
            root_plan,
            blueprint,
            open_cols,
            scheduler,
            pump,
            is_cloud_coalesced,
        ))
    }

    /// Lowers all backing files/partitions into a root [`Plan`] + [`Blueprint`] + [`IoScheduler`] +
    /// [`SharedIoPump`] using a custom `compile_bp` closure (e.g. `Emit::GroupBy` or `Emit::Unnest`),
    /// forwarding `ScanQuery` into Vortex layout lowerers and `extra_dict_cols` into Parquet dict
    /// pushdown.
    pub(crate) async fn open_plan_for_custom_blueprint<F>(
        &self,
        extra_zone_cols: &[FieldId],
        extra_dict_cols: &[FieldId],
        one_zone_per_morsel: bool,
        open_dyn: &OpenTimeDynamicPruning,
        compile_bp: F,
    ) -> DFResult<(
        Arc<Plan>,
        Arc<Blueprint>,
        ColMask,
        Arc<IoScheduler>,
        Arc<SharedIoPump>,
        bool,
        u64,
    )>
    where
        F: Fn(&DType, &[PushedPredicate]) -> DFResult<Arc<Blueprint>> + Send + Sync,
    {
        self.open_plan_with_zone_cols_and_dyn_pruning(
            extra_zone_cols,
            extra_dict_cols,
            one_zone_per_morsel,
            open_dyn,
            Some(&compile_bp),
            None,
        )
        .await
    }

    #[expect(clippy::type_complexity)]
    pub(crate) async fn open_plan_for_custom_blueprint_with_emit_zone<F>(
        &self,
        emit_zone_col: Option<usize>,
        one_zone_per_morsel: bool,
        open_dyn: &OpenTimeDynamicPruning,
        compile_bp: F,
    ) -> DFResult<(
        Arc<Plan>,
        Arc<Blueprint>,
        ColMask,
        Arc<IoScheduler>,
        Arc<SharedIoPump>,
        bool,
        u64,
    )>
    where
        F: Fn(&DType, &[PushedPredicate]) -> DFResult<Arc<Blueprint>> + Send + Sync,
    {
        self.open_plan_with_zone_cols_and_dyn_pruning(
            &[],
            &[],
            one_zone_per_morsel,
            open_dyn,
            Some(&compile_bp),
            emit_zone_col,
        )
        .await
    }

    #[expect(clippy::type_complexity)]
    async fn open_plan_with_zone_cols_and_dyn_pruning(
        &self,
        extra_zone_cols: &[FieldId],
        extra_dict_cols: &[FieldId],
        one_zone_per_morsel: bool,
        open_dyn: &OpenTimeDynamicPruning,
        custom_compile_bp: Option<
            &(dyn Fn(&DType, &[PushedPredicate]) -> DFResult<Arc<Blueprint>> + Send + Sync),
        >,
        emit_zone_col: Option<usize>,
    ) -> DFResult<(
        Arc<Plan>,
        Arc<Blueprint>,
        ColMask,
        Arc<IoScheduler>,
        Arc<SharedIoPump>,
        bool,
        u64,
    )> {
        let mut zone_cols = extra_zone_cols.to_vec();
        if let Some((sort_col, _)) = self.zone_sort_order
            && !zone_cols.contains(&sort_col)
        {
            zone_cols.push(sort_col);
        }
        if let Some(ref ord_spec) = self.ordered_sort_spec
            && !zone_cols.contains(&ord_spec.lead_col)
        {
            zone_cols.push(ord_spec.lead_col);
        }
        if let Some(ref rb) = self.runtime_bloom {
            for col in rb.monitored_cols() {
                if !zone_cols.contains(&col) {
                    zone_cols.push(col);
                }
            }
        }
        zone_cols.sort_unstable();
        zone_cols.dedup();

        let zone_sort_order_opt = self.zone_sort_order;
        let is_topk_zone_order = zone_sort_order_opt.is_some();
        let output_partitions_val = self.output_partitions;
        let is_ordered_scan = self.ordered_sort_spec.is_some();
        let ordered_lead_col = self.ordered_sort_spec.as_ref().map(|s| s.lead_col);
        let ordered_page_pq = self
            .ordered_sort_spec
            .as_ref()
            .is_some_and(|s| s.page_granular_parquet);
        let with_row_addr = self.with_row_address;
        let runtime_bloom_opt = self.runtime_bloom.clone();
        let vx_bloom_idx_opt = self.config.vortex_bloom_index.clone();
        let has_runtime_bloom = runtime_bloom_opt.is_some() || vx_bloom_idx_opt.is_some();
        let one_zone = one_zone_per_morsel || is_ordered_scan || has_runtime_bloom;

        let base_table_dtype = self
            .vortex_session
            .arrow()
            .from_arrow_schema(self.table_schema.as_ref())
            .unwrap_or(DType::Null);
        let schema_fallback_dtype = if with_row_addr {
            crate::rules::topk_probe::extend_dtype_with_row_address(&base_table_dtype)
        } else {
            base_table_dtype
        };

        let mut all_preds = self.pushed_predicates.clone();
        for dyn_expr in &self.dynamic_filters {
            let has_prefix = if let Some(prefix_pred) = convert_dynamic_filter_prefix_to_vortex(
                dyn_expr,
                &self.projection,
                &self.table_schema,
                &self.vortex_session,
            ) {
                all_preds.push(prefix_pred);
                true
            } else {
                false
            };
            if let Some(pred) = convert_dynamic_filter_to_vortex_with_prefix_flag(
                dyn_expr,
                &self.projection,
                &self.table_schema,
                &self.projected_schema,
                &self.vortex_session,
                has_prefix,
            ) {
                all_preds.push(pred);
            }
        }
        if let Some(ref rb) = runtime_bloom_opt {
            for pred in rb.build_dynamic_predicates(&self.table_schema, &self.vortex_session) {
                all_preds.push(pred);
            }
        }
        let mut proj_ids: Vec<FieldId> = self.projection.iter().copied().map(FieldId).collect();
        if with_row_addr {
            let n_tbl = self.table_schema.fields().len();
            proj_ids.push(FieldId(n_tbl));
            proj_ids.push(FieldId(n_tbl + 1));
        }
        let proj_mask = ColMask::from_indices(proj_ids);
        let compile_default_bp = |dt: &vortex_array::dtype::DType,
                                  preds: &[PushedPredicate],
                                  skip_unselective: bool|
         -> DFResult<Arc<Blueprint>> {
            let f = PushedPredicate::bind_conjunction(preds, dt).map_err(vortex_to_df_err)?;
            if let Some(ref out_exprs) = self.pushed_output_exprs {
                let packed = vortex_expr::pack(
                    out_exprs.iter().map(|(n, e)| {
                        (vortex_array::dtype::FieldName::from(n.as_str()), e.clone())
                    }),
                    vortex_array::dtype::Nullability::NonNullable,
                )
                .bind(dt)
                .and_then(|b| b.optimize_recursive())
                .map_err(vortex_to_df_err)?;
                let mut bp = Blueprint::compile_emit_with_session(
                    f,
                    scandal::plan::Emit::Project(packed),
                    &self.vortex_session,
                );
                if skip_unselective {
                    bp = bp.with_skip_unselective_dynamic(true);
                }
                Ok(Arc::new(bp))
            } else if let Some(ref proj_expr) = self.projected_expr {
                let bound_proj = proj_expr
                    .bind(dt)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                let mut bp = Blueprint::compile_emit_with_session(
                    f,
                    scandal::plan::Emit::Project(bound_proj),
                    &self.vortex_session,
                );
                if skip_unselective {
                    bp = bp.with_skip_unselective_dynamic(true);
                }
                Ok(Arc::new(bp))
            } else if let Some(ref masks) = self.nested_field_masks {
                let mut bp = Blueprint::compile_masks(dt, f, masks).map_err(vortex_to_df_err)?;
                if skip_unselective {
                    bp = bp.with_skip_unselective_dynamic(true);
                }
                Ok(Arc::new(bp))
            } else {
                let mut bp =
                    Blueprint::compile(dt, f, proj_mask.clone()).map_err(vortex_to_df_err)?;
                if skip_unselective {
                    bp = bp.with_skip_unselective_dynamic(true);
                }
                Ok(Arc::new(bp))
            }
        };

        let is_static_unmasked = custom_compile_bp.is_none()
            && all_preds.len() == self.pushed_predicates.len()
            && self.nested_field_masks.is_none()
            && self.pushed_output_exprs.is_none()
            && self.projected_expr.is_none();

        let mut blueprint = if let Some(compile_fn) = custom_compile_bp {
            compile_fn(&schema_fallback_dtype, &all_preds)?
        } else if is_static_unmasked {
            if let Some(cached) = self.cached_static_blueprint.get() {
                Arc::clone(cached)
            } else {
                let compiled = compile_default_bp(&schema_fallback_dtype, &all_preds, true)?;
                let _ = self.cached_static_blueprint.set(Arc::clone(&compiled));
                compiled
            }
        } else {
            compile_default_bp(&schema_fallback_dtype, &all_preds, true)?
        };

        let mut static_bp = if is_static_unmasked {
            Arc::clone(&blueprint)
        } else if let Some(compile_fn) = custom_compile_bp {
            if all_preds.len() == self.pushed_predicates.len() && self.nested_field_masks.is_none()
            {
                Arc::clone(&blueprint)
            } else {
                compile_fn(&schema_fallback_dtype, &self.pushed_predicates)?
            }
        } else {
            compile_default_bp(&schema_fallback_dtype, &self.pushed_predicates, false)?
        };
        let mut open_pruning_bp: Arc<Blueprint> = if open_dyn.predicates.is_empty() {
            Arc::clone(&static_bp)
        } else {
            let mut merged_preds = self.pushed_predicates.clone();
            for p in &open_dyn.predicates {
                if !merged_preds.contains(p) {
                    merged_preds.push(p.clone());
                }
            }
            if let Some(compile_fn) = custom_compile_bp {
                compile_fn(&schema_fallback_dtype, &merged_preds)
                    .unwrap_or_else(|_| Arc::clone(&blueprint))
            } else {
                compile_default_bp(&schema_fallback_dtype, &merged_preds, false)
                    .unwrap_or_else(|_| Arc::clone(&blueprint))
            }
        };
        // Virtual Shredded Variant Column Promotion:
        // Promote completely-shredded `variant_get(col, path, T)` leaves into first-class virtual
        // columns in each Vortex file's root StructLayout so SegmentCache, Plan::Dict pushdown,
        // 2-phase late materialization, ZonedV2/FileStats pruning, and Dict GroupBy fire natively.
        let mut effective_dtype = schema_fallback_dtype.clone();
        let mut promoted_footers: Option<Arc<[vortex_file::Footer]>> = None;
        if self.format == ScandalFormat::Vortex
            && !with_row_addr
            && !matches!(blueprint.emit, scandal::plan::Emit::Aggregate(_))
            && let Some(ref cached) = self.cached_files
        {
            let mut targets = Vec::new();
            collect_bp_variant_targets(&blueprint, &mut targets);
            collect_bp_variant_targets(&open_pruning_bp, &mut targets);
            if !targets.is_empty() {
                let mut vx_footers = Vec::with_capacity(cached.len());
                let mut all_vortex = true;
                for item in cached.iter() {
                    if let CachedFileMetadata::Vortex { footer, .. } = item {
                        vx_footers.push(footer);
                    } else {
                        all_vortex = false;
                        break;
                    }
                }
                if all_vortex
                    && !vx_footers.is_empty()
                    && let Ok(Some((promoted, aug_dt, aug_footers))) =
                        scandal_vortex::try_promote_shredded_variants(&vx_footers, &targets)
                    && let Ok(new_bp) = rewrite_bp_with_promoted_variants(
                        &blueprint,
                        &promoted,
                        &aug_dt,
                        &self.vortex_session,
                        true,
                    )
                    && let Ok(new_static_bp) = rewrite_bp_with_promoted_variants(
                        &static_bp,
                        &promoted,
                        &aug_dt,
                        &self.vortex_session,
                        false,
                    )
                    && let Ok(new_open_bp) = rewrite_bp_with_promoted_variants(
                        &open_pruning_bp,
                        &promoted,
                        &aug_dt,
                        &self.vortex_session,
                        false,
                    )
                {
                    blueprint = new_bp;
                    static_bp = new_static_bp;
                    open_pruning_bp = new_open_bp;
                    if let Some(sf) = aug_dt.as_struct_fields_opt() {
                        for p in &promoted {
                            let src_in_zone_cols = sf
                                .find(p.source_col.as_ref())
                                .is_some_and(|src_idx| zone_cols.contains(&FieldId(src_idx)));
                            if src_in_zone_cols
                                && let Some(v_idx) = sf.find(p.virtual_name.as_ref())
                            {
                                let v_fid = FieldId(v_idx);
                                if !zone_cols.contains(&v_fid) {
                                    zone_cols.push(v_fid);
                                }
                            }
                        }
                        zone_cols.sort_unstable();
                        zone_cols.dedup();
                    }
                    effective_dtype = aug_dt;
                    promoted_footers = Some(Arc::from(aug_footers));
                }
            }
        }

        if let Some(ec) = emit_zone_col
            && let scandal::plan::Emit::Project(ref packed) = blueprint.emit
            && let Some(child) = packed.children().get(ec)
            && let Some(name) =
                child.as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
            && child.children().len() == 1
            && child.child(0).is_root()
            && let Some(sf) = effective_dtype.as_struct_fields_opt()
            && let Some(idx) = sf.find(name.as_ref())
        {
            let fid = FieldId(idx);
            if !zone_cols.contains(&fid) {
                zone_cols.push(fid);
                zone_cols.sort_unstable();
                zone_cols.dedup();
            }
        }

        let vortex_scan_query = Some(Arc::new(ScanQuery::from_blueprint(
            &blueprint,
            &effective_dtype,
        )));
        let has_open_dyn_preds = !open_dyn.predicates.is_empty();
        let dyn_pruned_counter = Arc::new(AtomicU64::new(0));

        let mut open_cols = blueprint.masks.total_cols.clone();
        if !zone_cols.is_empty() {
            if let Some(existing) = open_cols.indices() {
                let mut merged = existing.to_vec();
                merged.extend_from_slice(&zone_cols);
                open_cols = ColMask::from_indices(merged);
            } else if let Some(existing_masks) = open_cols.field_masks() {
                let mut merged_masks = existing_masks.to_vec();
                for &zf in &zone_cols {
                    if let Some(field) = self.table_schema.fields().get(zf.0) {
                        merged_masks.push(FieldMask::Prefix(FieldPath::from_name(
                            field.name().as_str(),
                        )));
                    }
                }
                open_cols = ColMask::from_masks(merged_masks);
            }
        }

        let coalesce = if self.with_row_address
            && self.config.coalesce.is_none()
            && matches!(self.storage, ScandalStorage::LocalFiles { .. })
        {
            Some(scandal::io::CoalesceConfig::point_probe())
        } else {
            self.config.effective_coalesce(&self.storage)
        };
        let is_cloud_coalesced = coalesce.is_some_and(|c| c.distance >= 256 * 1024);
        let rt_opt = self.config.runtime.clone();
        let _rt_guard = rt_opt.as_ref().map(|rt| rt.acquire_io_guard());

        let scheduler = if let Some(ref rt) = rt_opt {
            Arc::clone(rt.scheduler())
        } else {
            let effective_limits = if let Some(limits) = self.config.io_limits {
                limits
            } else if self.storage.is_local() {
                IoLimits::unlimited()
            } else {
                let nfiles = self.storage.num_files().max(1);
                if nfiles > 1 {
                    let bdp_bytes = (nfiles.min(32) * 32 * 1024 * 1024).max(128 * 1024 * 1024);
                    IoLimits::new(bdp_bytes, 192)
                } else {
                    IoLimits::default()
                }
            };
            Arc::new(IoScheduler::new(
                effective_limits,
                self.config.build_budget(),
            ))
        };

        if open_dyn.always_false {
            let pump = if let Some(ref rt) = rt_opt {
                Arc::clone(rt.pump())
            } else {
                let (io_driver, _) = register_storage_objects(&self.storage, &scheduler, coalesce)
                    .map_err(vortex_to_df_err)?;
                SharedIoPump::new(Arc::clone(&scheduler), io_driver)
            };
            let empty_plan = Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
                dtype: schema_fallback_dtype,
            })));
            let pruned_est = if self.total_rows == 0 {
                0
            } else {
                self.total_rows.div_ceil(8192).max(1)
            };
            return Ok((
                empty_plan,
                blueprint,
                open_cols,
                scheduler,
                pump,
                is_cloud_coalesced,
                pruned_est,
            ));
        }

        let (pump, all_file_plans) = if self.lazy_files {
            self.expand_lazy_files_bounded(
                &scheduler,
                coalesce,
                &blueprint,
                &open_cols,
                &zone_cols,
                extra_dict_cols,
                vortex_scan_query.clone(),
                one_zone,
                is_cloud_coalesced,
                &schema_fallback_dtype,
            )
            .await?
        } else {
            match &self.storage {
                ScandalStorage::Mixed { store, partitions } => {
                    let (pump, reg_parts) = if let Some(ref rt) = rt_opt {
                        let reg =
                            register_mixed_partitions_with_runtime(store, partitions, rt, coalesce);
                        (Arc::clone(rt.pump()), reg)
                    } else {
                        let (io_driver, reg_parts) =
                            register_mixed_partitions(store, partitions, &scheduler, coalesce);
                        let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);
                        (pump, reg_parts)
                    };
                    let filter_mask = eligible_dict_pushdown_cols_with_extra(
                        &blueprint.conjuncts,
                        extra_dict_cols,
                    );
                    let open_futs = reg_parts.into_iter().map(|reg| {
                        let sched = Arc::clone(&scheduler);
                        let pmp = Arc::clone(&pump);
                        let sess = self.vortex_session.clone();
                        let bp = Arc::clone(&blueprint);
                        let cols_for_open = open_cols.clone();
                        let f_mask = filter_mask.clone();
                        let sq = vortex_scan_query.clone();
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
                                RegisteredMixedPartition::Parquet {
                                    object_id,
                                    size,
                                    object_identity,
                                } => {
                                    let builder = ParquetPlanBuilder::new(sess, object_id)
                                        .with_object_identity(object_identity)
                                        .with_dict_pushdown_cols(f_mask)
                                        .with_projected_cols(cols_for_open.clone())
                                        .with_expected_workers(output_partitions_val)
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
                                RegisteredMixedPartition::Vortex {
                                    object_id,
                                    size,
                                    object_identity,
                                } => {
                                    let builder = VortexPlanBuilder::new(sess, object_id)
                                        .with_object_identity(object_identity)
                                        .with_expected_workers(output_partitions_val)
                                        .with_target_morsel_rows(target_rows)
                                        .with_scan_query(sq);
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
                                    data_identity,
                                    dv_object_id,
                                } => drive_with_pump(
                                    crate::iceberg::open_iceberg_partition(
                                        &entry,
                                        data_object_id,
                                        data_size,
                                        data_identity,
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
                                #[cfg(feature = "duckdb")]
                                RegisteredMixedPartition::DuckDb {
                                    entry,
                                    object_id,
                                    size,
                                } => {
                                    if let Some((ref table, ref meta_store)) = entry.cached {
                                        crate::duckdb::DuckDbFormatBridge::build_cached_plan(
                                            object_id, table, meta_store,
                                        )
                                        .map_err(vortex_to_df_err)
                                    } else {
                                        let (plan, _) = drive_with_pump(
                                            crate::duckdb::DuckDbFormatBridge::open_table_plan(
                                                object_id,
                                                size,
                                                &entry.table_name,
                                                true,
                                                &bp.conjuncts,
                                                &bp.conjuncts,
                                                false,
                                                &sess,
                                                &mut io_cx,
                                            ),
                                            &pmp,
                                        )
                                        .await
                                        .map_err(vortex_to_df_err)?;
                                        Ok(plan)
                                    }
                                }
                            }
                        }
                    });
                    let plans = try_join_all(open_futs).await?;
                    (pump, plans)
                }
                ScandalStorage::LocalFiles { .. } | ScandalStorage::ObjectStore { .. } => {
                    let (pump, obj_specs) = if let Some(ref rt) = rt_opt {
                        let specs =
                            register_storage_objects_with_runtime(&self.storage, rt, coalesce)
                                .map_err(vortex_to_df_err)?;
                        (Arc::clone(rt.pump()), specs)
                    } else {
                        let (io_driver, obj_specs) =
                            register_storage_objects(&self.storage, &scheduler, coalesce)
                                .map_err(vortex_to_df_err)?;
                        let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);
                        (pump, obj_specs)
                    };
                    let is_cloud_storage = !self.storage.is_local();
                    let _ = is_cloud_storage;
                    let all_file_indices: Vec<usize> = (0..obj_specs.len()).collect();
                        let mut lazy_zone_cols = zone_cols.clone();
                        for pred in &all_preds {
                            for &c in pred.referenced_cols() {
                                if !lazy_zone_cols.contains(&c) {
                                    lazy_zone_cols.push(c);
                                }
                            }
                        }
                        let (lazy_runs_all, lazy_footers_all) = if self.exact_row_index.is_some()
                            || (self.cached_files.is_none() && self.lazy_footer_loader.is_some())
                        {
                            let r_fut = async {
                                if let Some(ref idx) = self.exact_row_index {
                                    Ok(Some(idx.eval_runs(&all_file_indices).await?))
                                } else {
                                    Ok::<_, DataFusionError>(None)
                                }
                            };
                            let f_fut = async {
                                if self.cached_files.is_none()
                                    && let Some(ref loader) = self.lazy_footer_loader
                                {
                                    Ok(Some(loader.load_files(&all_file_indices, &lazy_zone_cols).await?))
                                } else {
                                    Ok::<_, DataFusionError>(None)
                                }
                            };
                            futures::future::try_join(r_fut, f_fut).await?
                        } else {
                            (None, None)
                        };
                        let lazy_runs_ref = lazy_runs_all.as_deref();
                        let lazy_footers_ref = lazy_footers_all.as_deref();
                    let open_futs = obj_specs
                            .iter()
                            .enumerate()
                            .map(|(file_idx, &(obj_id, file_len, ref obj_ident))| {
                                let sched = Arc::clone(&scheduler);
                                let pmp = Arc::clone(&pump);
                                let sess = self.vortex_session.clone();
                                let obj_ident = obj_ident.clone();
                                let bp = Arc::clone(&blueprint);
                                let st_bp = Arc::clone(&static_bp);
                                let open_bp = Arc::clone(&open_pruning_bp);
                                let dyn_counter = Arc::clone(&dyn_pruned_counter);
                                let cols_for_open = open_cols.clone();
                                let dyn_cols = zone_cols.clone();
                                let dict_extra = extra_dict_cols.to_vec();
                                let sq = vortex_scan_query.clone();
                                let cfg_morsel = self.config.target_morsel_rows;
                                let fmt = self.format;
                                #[cfg(feature = "duckdb")]
                                let duck_tbl = self.config.duckdb_table.clone();
                                let rb_for_file = runtime_bloom_opt.clone();
                                let vx_idx_for_file = vx_bloom_idx_opt.clone();
                                let cached_item = self
                                    .cached_files
                                    .as_ref()
                                    .and_then(|arr| arr.get(file_idx).cloned())
                                    .or_else(|| lazy_footers_ref.and_then(|arr| arr.get(file_idx).cloned()));
                                let promoted_footer_item = promoted_footers
                                    .as_ref()
                                    .and_then(|arr| arr.get(file_idx).cloned());
                                let base_ranges = self
                                    .file_row_ranges
                                    .as_ref()
                                    .and_then(|arr| arr.get(file_idx).cloned())
                                    .flatten();
                                let idx_ranges = lazy_runs_ref.and_then(|arr| arr.get(file_idx).cloned());
                                let (allowed_ranges_item, empty_by_exact_index) = match (base_ranges, idx_ranges) {
                                    (None, None) => (None, false),
                                    (Some(r), None) => {
                                        let empty = r.is_empty();
                                        (Some(r), empty)
                                    }
                                    (None, Some(r)) => {
                                        let empty = r.is_empty();
                                        (Some(r), empty)
                                    }
                                    (Some(a), Some(b)) => {
                                        let inter = intersect_range_slices(&a, &b);
                                        let empty = inter.is_empty();
                                        (Some(inter), empty)
                                    }
                                };
                                let deleted_rows_item = self
                                    .file_deleted_rows
                                    .as_ref()
                                    .and_then(|arr| arr.get(file_idx).cloned())
                                    .flatten();
                                let empty_dtype = schema_fallback_dtype.clone();
                                async move {
                                    if empty_by_exact_index {
                                        let dtype = if with_row_addr {
                                            crate::rules::topk_probe::extend_dtype_with_row_address(
                                                &empty_dtype,
                                            )
                                        } else {
                                            empty_dtype
                                        };
                                        return Ok::<_, DataFusionError>(Arc::new(Plan::Leaf(
                                            Arc::new(EmptyVortexLeaf { dtype }),
                                        )));
                                    }
                                    let io_scope = sched.scope();
                                    let mut io_session = sched.session(&io_scope);
                                    let mut io_cx =
                                        IoCx::new(&sched, &mut io_session, Some(&io_scope));
                                    match fmt {
                                        ScandalFormat::Parquet => {
                                            let len = file_len.unwrap_or(0);
                                            let skip_runtime_zones = dyn_cols.is_empty()
                                                && rb_for_file.is_none()
                                                && !is_topk_zone_order
                                                && !one_zone
                                                && !with_row_addr
                                                && !bp.is_aggregate();
                                            let mut builder =
                                                ParquetPlanBuilder::new(sess.clone(), obj_id)
                                                    .with_object_identity(obj_ident)
                                                    .with_projected_cols(cols_for_open.clone())
                                                    .with_expected_workers(output_partitions_val)
                                                    .with_dict_pushdown_cols(
                                                        eligible_dict_pushdown_cols_with_extra(
                                                            &bp.conjuncts,
                                                            &dict_extra,
                                                        ),
                                                    )
                                                    .with_dynamic_zone_cols(dyn_cols)
                                                    .with_skip_runtime_zone_index(
                                                        skip_runtime_zones,
                                                    );
                                            let multi_rg_cached = matches!(
                                                cached_item,
                                                Some(CachedFileMetadata::Parquet {
                                                    ref metadata,
                                                    ..
                                                }) if metadata.num_row_groups() > 1
                                            );
                                            if is_ordered_scan {
                                                if ordered_page_pq
                                                    && let Some(lead) = ordered_lead_col
                                                {
                                                    builder = builder.with_sorted_key_col(lead);
                                                } else {
                                                    builder = builder.with_target_morsel_rows(None);
                                                }
                                            } else if is_topk_zone_order && !multi_rg_cached {
                                                builder = builder.with_target_morsel_rows(Some(1));
                                            } else if one_zone {
                                                builder = builder.with_target_morsel_rows(None);
                                            } else if let Some(rows) = cfg_morsel {
                                                builder =
                                                    builder.with_target_morsel_rows(Some(rows));
                                            } else if is_cloud_coalesced {
                                                builder = builder.with_target_morsel_rows(None);
                                            }
                                            let raw_plan = if with_row_addr {
                                                if let Some(CachedFileMetadata::Parquet {
                                                    metadata,
                                                    schema_map,
                                                }) = cached_item.clone()
                                                {
                                                    builder
                                                        .with_file_len(len)
                                                        .build_with_schema_map(metadata, schema_map)
                                                        .map_err(vortex_to_df_err)?
                                                } else {
                                                    drive_with_pump(
                                                        builder.open_pruned(
                                                            len,
                                                            &cols_for_open,
                                                            &[],
                                                            &mut io_cx,
                                                        ),
                                                        &pmp,
                                                    )
                                                    .await
                                                    .map_err(vortex_to_df_err)?
                                                }
                                            } else if let Some(CachedFileMetadata::Parquet {
                                                metadata,
                                                schema_map,
                                            }) = cached_item.clone()
                                            {
                                                let (plan, dyn_pruned) = drive_with_pump(
                                                    build_parquet_from_cached(
                                                        builder,
                                                        obj_id,
                                                        len,
                                                        metadata,
                                                        schema_map,
                                                        &st_bp.conjuncts,
                                                        &open_bp.conjuncts,
                                                        has_open_dyn_preds,
                                                        one_zone && !is_ordered_scan && !has_runtime_bloom,
                                                        &sess,
                                                        &mut io_cx,
                                                    ),
                                                    &pmp,
                                                )
                                                .await
                                                .map_err(vortex_to_df_err)?;
                                                if dyn_pruned > 0 {
                                                    dyn_counter
                                                        .fetch_add(dyn_pruned, Ordering::Relaxed);
                                                }
                                                plan
                                            } else {
                                                let static_rows = if has_open_dyn_preds {
                                                    let mut st_scope = sched.scope();
                                                    let _ = &mut st_scope;
                                                    file_len
                                                } else {
                                                    None
                                                };
                                                let plan = drive_with_pump(
                                                    builder.open_pruned(
                                                        len,
                                                        &cols_for_open,
                                                        &open_bp.conjuncts,
                                                        &mut io_cx,
                                                    ),
                                                    &pmp,
                                                )
                                                .await
                                                .map_err(vortex_to_df_err)?;
                                                if static_rows.is_some() && plan.row_count() == 0 {
                                                    dyn_counter.fetch_add(1, Ordering::Relaxed);
                                                }
                                                plan
                                            };
                                            let bloom_plan = if let Some(ref rb) = rb_for_file {
                                                crate::rules::runtime_bloom::wrap_parquet_plan_with_sbbf_index(
                                                    raw_plan,
                                                    obj_id,
                                                    cached_item.as_ref(),
                                                    rb,
                                                )
                                            } else {
                                                raw_plan
                                            };
                                            if with_row_addr {
                                                let fid = u32::try_from(file_idx).map_err(|_| {
                                                    DataFusionError::Execution(
                                                        "file_idx exceeds u32".to_string(),
                                                    )
                                                })?;
                                                crate::rules::topk_probe::wrap_file_plan_with_row_address(
                                                    bloom_plan, fid,
                                                )
                                                .map_err(vortex_to_df_err)
                                            } else {
                                                Ok(bloom_plan)
                                            }
                                        }
                                        ScandalFormat::Vortex => {
                                            let target_rows = cfg_morsel;
                                            let want_one_zone_vx = is_topk_zone_order
                                                || is_ordered_scan
                                                || rb_for_file.is_some()
                                                || vx_idx_for_file.is_some();
                                            let vx_row_addr_fid: Option<u32> = if with_row_addr {
                                                Some(u32::try_from(file_idx).map_err(|_| {
                                                    DataFusionError::Execution(
                                                        "file_idx exceeds u32".to_string(),
                                                    )
                                                })?)
                                            } else {
                                                None
                                            };
                                            let mut vx_row_addr_applied = false;
                                            let raw_plan = if allowed_ranges_item
                                                .as_ref()
                                                .is_some_and(Vec::is_empty)
                                            {
                                                let empty_dt = promoted_footer_item
                                                    .as_ref()
                                                    .map(|f| f.layout().dtype().clone())
                                                    .or_else(|| {
                                                        if let Some(CachedFileMetadata::Vortex {
                                                            footer,
                                                            ..
                                                        }) = cached_item
                                                        {
                                                            Some(footer.layout().dtype().clone())
                                                        } else {
                                                            None
                                                        }
                                                    })
                                                    .unwrap_or(DType::Null);
                                                Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
                                                    dtype: empty_dt,
                                                })))
                                            } else if let Some(CachedFileMetadata::Vortex {
                                                footer,
                                                zone_segments,
                                                decoded_zone_bounds,
                                                decoded_zone_stats,
                                            }) = cached_item
                                            {
                                                let skip_eager_static =
                                                    with_row_addr || is_topk_zone_order;
                                                let st_conj: &[scandal::compile::CompiledConjunct] =
                                                    if skip_eager_static {
                                                        &[]
                                                    } else {
                                                        &st_bp.conjuncts
                                                    };
                                                let op_conj: &[scandal::compile::CompiledConjunct] =
                                                    if skip_eager_static {
                                                        &[]
                                                    } else {
                                                        &open_bp.conjuncts
                                                    };
                                                let active_footer = promoted_footer_item.as_ref().unwrap_or(&footer);
                                                if let Some((sort_col, sort_opts)) = zone_sort_order_opt
                                                    && output_partitions_val <= 1
                                                    && vx_idx_for_file.is_none()
                                                    && rb_for_file.is_none()
                                                    && let Ok(fid_u32) = u32::try_from(file_idx)
                                                    && let Some(lazy_plan) =
                                                        try_build_lazy_topk_vortex_file(
                                                            active_footer,
                                                            &zone_segments,
                                                            &decoded_zone_bounds,
                                                            &decoded_zone_stats,
                                                            obj_id,
                                                            obj_ident.clone(),
                                                            &sess,
                                                            &dyn_cols,
                                                            sq.clone(),
                                                            target_rows,
                                                            allowed_ranges_item.clone(),
                                                            deleted_rows_item.clone(),
                                                            with_row_addr,
                                                            fid_u32,
                                                            sort_col,
                                                            sort_opts,
                                                        )
                                                {
                                                    return Ok(lazy_plan);
                                                }
                                                let (plan, dyn_pruned) = drive_with_pump(
                                                    build_vortex_from_cached(
                                                        active_footer,
                                                        &zone_segments,
                                                        Some(&decoded_zone_bounds),
                                                        Some(&decoded_zone_stats),
                                                        obj_id,
                                                        obj_ident,
                                                        &sess,
                                                        st_conj,
                                                        op_conj,
                                                        has_open_dyn_preds && !with_row_addr,
                                                        &dyn_cols,
                                                        sq,
                                                        target_rows,
                                                        cfg_morsel.is_none() && !want_one_zone_vx,
                                                        want_one_zone_vx,
                                                        output_partitions_val,
                                                        allowed_ranges_item.as_deref(),
                                                        deleted_rows_item.as_ref(),
                                                        vx_row_addr_fid,
                                                        &mut io_cx,
                                                    ),
                                                    &pmp,
                                                )
                                                .await
                                                .map_err(vortex_to_df_err)?;
                                                if dyn_pruned > 0 {
                                                    dyn_counter
                                                        .fetch_add(dyn_pruned, Ordering::Relaxed);
                                                }
                                                vx_row_addr_applied = vx_row_addr_fid.is_some();
                                                plan
                                            } else {
                                                let builder =
                                                    VortexPlanBuilder::new(sess.clone(), obj_id)
                                                        .with_object_identity(obj_ident.clone())
                                                        .with_expected_workers(output_partitions_val)
                                                        .with_target_morsel_rows(target_rows)
                                                        .with_scan_query(sq.clone());
                                                let init_conj: &[scandal::compile::CompiledConjunct] =
                                                    if with_row_addr {
                                                        &[]
                                                    } else {
                                                        &open_bp.conjuncts
                                                    };
                                                let (footer, static_plan) = drive_with_pump(
                                                    builder.open_pruned_sans_io(
                                                        file_len,
                                                        init_conj,
                                                        &mut io_cx,
                                                    ),
                                                    &pmp,
                                                )
                                                .await
                                                .map_err(vortex_to_df_err)?;

                                                if has_open_dyn_preds && !with_row_addr {
                                                    let pruned_rows = footer
                                                        .layout()
                                                        .row_count()
                                                        .saturating_sub(static_plan.row_count());
                                                    let z = pruned_rows / 8192;
                                                    let add = if pruned_rows > 0 && z == 0 {
                                                        1
                                                    } else {
                                                        z
                                                    };
                                                    if add > 0 {
                                                        dyn_counter
                                                            .fetch_add(add, Ordering::Relaxed);
                                                    }
                                                }

                                                if (dyn_cols.is_empty()
                                                    && !want_one_zone_vx
                                                    && allowed_ranges_item.is_none()
                                                    && deleted_rows_item.is_none())
                                                    || static_plan.row_count() == 0
                                                {
                                                    static_plan
                                                } else if dyn_cols.is_empty()
                                                    && !want_one_zone_vx
                                                {
                                                    let (plan, _) = drive_with_pump(
                                                        build_vortex_from_cached(
                                                            &footer,
                                                            &FxHashMap::default(),
                                                            None,
                                                            None,
                                                            obj_id,
                                                            obj_ident,
                                                            &sess,
                                                            init_conj,
                                                            init_conj,
                                                            false,
                                                            &[],
                                                            sq,
                                                            target_rows,
                                                            cfg_morsel.is_none(),
                                                            false,
                                                            output_partitions_val,
                                                            allowed_ranges_item.as_deref(),
                                                            deleted_rows_item.as_ref(),
                                                            vx_row_addr_fid,
                                                            &mut io_cx,
                                                        ),
                                                        &pmp,
                                                    )
                                                    .await
                                                    .map_err(vortex_to_df_err)?;
                                                    vx_row_addr_applied = vx_row_addr_fid.is_some();
                                                    plan
                                                } else {
                                                    let wrap_conj: &[scandal::compile::CompiledConjunct] =
                                                        if with_row_addr {
                                                            &[]
                                                        } else {
                                                            &open_bp.conjuncts
                                                        };
                                                    let (plan, _) = drive_with_pump(
                                                        wrap_vortex_dynamic_zones(
                                                            &footer,
                                                            &FxHashMap::default(),
                                                            None,
                                                            None,
                                                            obj_id,
                                                            obj_ident,
                                                            &sess,
                                                            wrap_conj,
                                                            wrap_conj,
                                                            false,
                                                            &dyn_cols,
                                                            sq,
                                                            target_rows,
                                                            cfg_morsel.is_none()
                                                                && !want_one_zone_vx,
                                                            want_one_zone_vx,
                                                            allowed_ranges_item.as_deref(),
                                                            deleted_rows_item.as_ref(),
                                                            vx_row_addr_fid,
                                                            &mut io_cx,
                                                        ),
                                                        &pmp,
                                                    )
                                                    .await
                                                    .map_err(vortex_to_df_err)?;
                                                    vx_row_addr_applied = vx_row_addr_fid.is_some();
                                                    plan
                                                }
                                            };
                                            let bloom_plan = if vx_idx_for_file.is_some()
                                                || rb_for_file.is_some()
                                            {
                                                crate::rules::runtime_bloom::wrap_vortex_plan_with_bloom_index(
                                                    raw_plan,
                                                    file_idx,
                                                    vx_idx_for_file.as_ref(),
                                                    rb_for_file.as_deref(),
                                                )
                                            } else {
                                                raw_plan
                                            };
                                            if with_row_addr && !vx_row_addr_applied {
                                                let fid = u32::try_from(file_idx).map_err(|_| {
                                                    DataFusionError::Execution(
                                                        "file_idx exceeds u32".to_string(),
                                                    )
                                                })?;
                                                crate::rules::topk_probe::wrap_file_plan_with_row_address(
                                                    bloom_plan, fid,
                                                )
                                                .map_err(vortex_to_df_err)
                                            } else {
                                                Ok(bloom_plan)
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
                                        #[cfg(feature = "duckdb")]
                                        ScandalFormat::DuckDb => {
                                            let (plan, dyn_pruned) = if let Some(
                                                CachedFileMetadata::DuckDb {
                                                    ref table,
                                                    ref meta_store,
                                                    ..
                                                },
                                            ) = cached_item
                                            {
                                                crate::duckdb::DuckDbFormatBridge::build_pruned_plan(
                                                    obj_id,
                                                    table,
                                                    meta_store,
                                                    &bp.conjuncts,
                                                    &open_bp.conjuncts,
                                                    has_open_dyn_preds,
                                                    &mut io_cx,
                                                )
                                                .map_err(vortex_to_df_err)?
                                            } else {
                                                let tbl_name =
                                                    duck_tbl.as_deref().ok_or_else(|| {
                                                        DataFusionError::Plan(
                                                            "ScandalFormat::DuckDb requires config.duckdb_table"
                                                                .to_string(),
                                                        )
                                                    })?;
                                                drive_with_pump(
                                                    crate::duckdb::DuckDbFormatBridge::open_table_plan(
                                                        obj_id,
                                                        file_len,
                                                        tbl_name,
                                                        is_cloud_storage,
                                                        &bp.conjuncts,
                                                        &open_bp.conjuncts,
                                                        has_open_dyn_preds,
                                                        &sess,
                                                        &mut io_cx,
                                                    ),
                                                    &pmp,
                                                )
                                                .await
                                                .map_err(vortex_to_df_err)?
                                            };
                                            if dyn_pruned > 0 {
                                                dyn_counter.fetch_add(dyn_pruned, Ordering::Relaxed);
                                            }
                                            Ok(plan)
                                        }
                                        #[cfg(feature = "iceberg")]
                                        ScandalFormat::Iceberg => Err(DataFusionError::Internal(
                                            "Iceberg partitions must use ScandalStorage::Mixed"
                                                .to_string(),
                                        )),
                                        ScandalFormat::Mixed => Err(DataFusionError::Internal(
                                            "Mixed format must use ScandalStorage::Mixed"
                                                .to_string(),
                                        )),
                                    }
                                }
                            });
                    let plans = if obj_specs.len() >= 4 {
                        let handles: Vec<_> = open_futs.map(tokio::spawn).collect();
                        let mut out = Vec::with_capacity(handles.len());
                        for h in handles {
                            let plan = h.await.map_err(|e| {
                                DataFusionError::Execution(format!("file open task failed: {e}"))
                            })??;
                            out.push(plan);
                        }
                        out
                    } else {
                        try_join_all(open_futs).await?
                    };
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
            let children = if is_ordered_scan {
                flatten_multi_file_morsels(live_file_plans, false)
            } else if !one_zone {
                flatten_multi_file_morsels(
                    live_file_plans,
                    is_cloud_coalesced && self.limit.is_none(),
                )
            } else {
                live_file_plans
            };
            Arc::new(Plan::Concat {
                row_count: total_plan_rows,
                dtype,
                children,
            })
        };

        if promoted_footers.is_none()
            && let Ok(actual_dtype) = infer_plan_dtype(&root_plan)
            && actual_dtype != effective_dtype
        {
            if let Some(compile_fn) = custom_compile_bp {
                blueprint = compile_fn(&actual_dtype, &all_preds)?;
            } else {
                let rebound_filter = PushedPredicate::bind_conjunction(&all_preds, &actual_dtype)
                    .map_err(vortex_to_df_err)?;
                blueprint = if let Some(ref proj_expr) = self.projected_expr {
                    let bound_proj = proj_expr.bind(&actual_dtype).map_err(vortex_to_df_err)?;
                    Arc::new(
                        Blueprint::compile_project(rebound_filter, bound_proj)
                            .with_skip_unselective_dynamic(true),
                    )
                } else if let Some(ref masks) = self.nested_field_masks {
                    Arc::new(
                        Blueprint::compile_masks(&actual_dtype, rebound_filter, masks)
                            .map_err(vortex_to_df_err)?
                            .with_skip_unselective_dynamic(true),
                    )
                } else {
                    Arc::new(
                        Blueprint::compile(&actual_dtype, rebound_filter, proj_mask)
                            .map_err(vortex_to_df_err)?
                            .with_skip_unselective_dynamic(true),
                    )
                };
            }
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
            dyn_pruned_counter.load(Ordering::Acquire),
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
        extra_dict_cols: &[FieldId],
        scan_query: Option<Arc<ScanQuery>>,
        one_zone: bool,
        is_cloud_coalesced: bool,
        schema_fallback_dtype: &DType,
    ) -> DFResult<(Arc<SharedIoPump>, Vec<Arc<Plan>>)> {
        let max_conc = self.config.lazy_footer_concurrency.max(1);
        let rt_opt = self.config.runtime.clone();
        match &self.storage {
            ScandalStorage::ObjectStore { store, objects } => {
                let (pump, standalone_drv) = if let Some(ref rt) = rt_opt {
                    (Arc::clone(rt.pump()), None)
                } else {
                    let rt_handle = tokio::runtime::Handle::try_current().ok();
                    let driver = Arc::new(scandal::host::ObjectStoreDriver::new(
                        Arc::clone(store),
                        rt_handle,
                    ));
                    let io_driver: Arc<dyn scandal::host::HostIoDriver> =
                        Arc::clone(&driver) as Arc<dyn scandal::host::HostIoDriver>;
                    let pump = SharedIoPump::new(Arc::clone(scheduler), io_driver);
                    (pump, Some(driver))
                };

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
                        let drv_opt = standalone_drv.as_ref().map(Arc::clone);
                        let rt_inner = rt_opt.as_ref().map(Arc::clone);
                        let sched = Arc::clone(scheduler);
                        let pmp = Arc::clone(&pump);
                        let sess = self.vortex_session.clone();
                        let bp = Arc::clone(blueprint);
                        let cols = open_cols.clone();
                        let z_cols = zone_cols.to_vec();
                        let d_cols = extra_dict_cols.to_vec();
                        let sq = scan_query.clone();
                        let fmt = self.format;
                        let fb_dt = schema_fallback_dtype.clone();
                        let cfg_morsel = self.config.target_morsel_rows;
                        futs.push(async move {
                            let (resolved_len, obj_ident) = match (entry.size, &entry.version) {
                                (Some(sz), Some(_)) => (Some(sz), entry.object_identity()),
                                (Some(sz), None) => (Some(sz), entry.object_identity()),
                                (None, _) if fmt == ScandalFormat::Parquet => {
                                    let meta = st
                                        .head(&entry.path)
                                        .await
                                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                                    let id = if entry.version.is_some() {
                                        entry.object_identity()
                                    } else {
                                        object_identity_from_meta(&meta)
                                    };
                                    (Some(meta.size), id)
                                }
                                (None, _) => (None, entry.object_identity()),
                            };
                            let obj_id = if let Some(rt) = rt_inner {
                                if obj_ident.version.is_some() {
                                    rt.register_object_store_with_spec(
                                        ObjectSpec::new(
                                            obj_ident.clone(),
                                            128,
                                            coalesce,
                                            resolved_len,
                                        ),
                                        st,
                                        entry.path,
                                    )
                                } else {
                                    rt.register_object_store_path(
                                        st,
                                        entry.path,
                                        resolved_len,
                                        128,
                                        coalesce,
                                    )
                                }
                            } else {
                                let id = sched.register(ObjectSpec::new(
                                    obj_ident.clone(),
                                    128,
                                    coalesce,
                                    resolved_len,
                                ));
                                if let Some(drv) = drv_opt {
                                    drv.register_path(id, entry.path);
                                }
                                id
                            };
                            let plan = expand_single_lazy_file(
                                fmt,
                                obj_id,
                                obj_ident,
                                resolved_len,
                                &sched,
                                &pmp,
                                &sess,
                                &bp,
                                &cols,
                                &z_cols,
                                &d_cols,
                                sq,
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
                let (pump, obj_specs) = if let Some(ref rt) = rt_opt {
                    let specs = register_storage_objects_with_runtime(&self.storage, rt, coalesce)
                        .map_err(vortex_to_df_err)?;
                    (Arc::clone(rt.pump()), specs)
                } else {
                    let (io_driver, obj_specs) =
                        register_storage_objects(&self.storage, scheduler, coalesce)
                            .map_err(vortex_to_df_err)?;
                    let pump = SharedIoPump::new(Arc::clone(scheduler), io_driver);
                    (pump, obj_specs)
                };
                let total = obj_specs.len().min(files.len());
                let mut ordered: Vec<Option<Arc<Plan>>> = vec![None; total];
                let mut futs = FuturesUnordered::new();
                let mut next_idx = 0usize;

                while next_idx < total || !futs.is_empty() {
                    while next_idx < total && futs.len() < max_conc {
                        let idx = next_idx;
                        next_idx += 1;
                        let (obj_id, file_len, obj_ident) = obj_specs[idx].clone();
                        let sched = Arc::clone(scheduler);
                        let pmp = Arc::clone(&pump);
                        let sess = self.vortex_session.clone();
                        let bp = Arc::clone(blueprint);
                        let cols = open_cols.clone();
                        let z_cols = zone_cols.to_vec();
                        let d_cols = extra_dict_cols.to_vec();
                        let sq = scan_query.clone();
                        let fmt = self.format;
                        let fb_dt = schema_fallback_dtype.clone();
                        let cfg_morsel = self.config.target_morsel_rows;
                        futs.push(async move {
                            let plan = expand_single_lazy_file(
                                fmt,
                                obj_id,
                                obj_ident,
                                file_len,
                                &sched,
                                &pmp,
                                &sess,
                                &bp,
                                &cols,
                                &z_cols,
                                &d_cols,
                                sq,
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
        let has_runtime_bloom =
            self.runtime_bloom.is_some() || self.config.vortex_bloom_index.is_some();
        let raw_open_dyn = extract_open_time_dynamic_pruning_opts(
            &self.dynamic_filters,
            &self.projection,
            self.table_schema.as_ref(),
            &self.file_int_bounds,
            &self.vortex_session,
            !has_runtime_bloom,
        );
        // When `RuntimeBloomFilterPushdown` is active, preserve static / `[min, max]` open-time
        // range bounds from `raw_open_dyn` while deferring discrete-set / `IN`-list conjuncts to
        // runtime `Worker` -> two-factor Bloom ROI gate -> `EvidenceSource::eval_index`.
        let open_dyn = if has_runtime_bloom && !raw_open_dyn.always_false {
            OpenTimeDynamicPruning {
                predicates: raw_open_dyn.predicates,
                always_false: false,
                has_unresolved: true,
            }
        } else {
            raw_open_dyn
        };
        let (
            root_plan,
            blueprint,
            open_cols,
            scheduler,
            pump,
            is_cloud_coalesced,
            open_dyn_pruned_zones,
        ) = self
            .open_plan_with_zone_cols_and_dyn_pruning(
                &dyn_field_ids,
                &[],
                false,
                &open_dyn,
                None,
                None,
            )
            .await?;

        let should_announce = is_cloud_coalesced
            && self.limit.is_none()
            && self.zone_sort_order.is_none()
            && self.runtime_bloom.is_none()
            && self.config.vortex_bloom_index.is_none()
            && self.order_mode == OrderMode::Unordered;
        let should_cloud_prefetch_all = should_announce
            && is_cloud_coalesced
            && !open_dyn.has_unresolved
            && blueprint.conjuncts.is_empty()
            && self.config.runtime.is_none()
            && self.config.segment_budget_bytes.is_none();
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
            if should_cloud_prefetch_all {
                let staged = match self.format {
                    ScandalFormat::Vortex => VortexPlanBuilder::prefetch_plan_reads(
                        &root_plan,
                        &open_cols,
                        &scheduler,
                        &mut announce_session,
                        &scope,
                    )
                    .unwrap_or(0),
                    _ => stage_generic_plan_reads(
                        &root_plan,
                        &open_cols,
                        IoIntent::Prefetch,
                        &scheduler,
                        &mut announce_session,
                        &scope,
                    )
                    .unwrap_or(0),
                };
                if staged > 0 {
                    pump.kick();
                }
            }
            Some(scope)
        } else {
            None
        };

        let expected_workers = self.output_partitions.max(1);
        let mut scan_options = ScanOptions::new();
        if let Some(kv) = self.kv_cache.as_ref() {
            scan_options = scan_options.with_kv_cache(Arc::clone(kv));
        }
        let mut scan = Scan::open_with_scheduler(
            root_plan,
            blueprint,
            Arc::clone(&scheduler),
            self.order_mode,
        )
        .with_options(scan_options)
        .with_session(self.vortex_session.clone())
        .with_expected_workers(expected_workers);
        if self
            .ordered_sort_spec
            .as_ref()
            .is_some_and(|s| s.verify_intra_zone)
        {
            scan = scan.with_chunking(scandal::plan::Chunking::Aligned {
                max_rows: usize::MAX,
            });
        }
        if let Some(lim) = self.limit {
            scan = scan.with_row_limit(u64::try_from(lim).unwrap_or(u64::MAX));
        }
        if open_dyn_pruned_zones > 0 {
            scan.record_dynamic_zones_pruned(open_dyn_pruned_zones);
        }
        let scan = Arc::new(scan);

        Ok(SharedScanState {
            scan: Mutex::new(Some(scan)),
            final_telemetry: Mutex::new(None),
            pump,
            announce_scope: Mutex::new(announce_scope),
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
        if let Some(ref masks) = self.nested_field_masks {
            write!(f, ", nested_masks={}", masks.len())?;
        }
        if let Some(ref exprs) = self.pushed_output_exprs {
            write!(f, ", pushed_proj={}", exprs.len())?;
        }
        if self.projected_expr.is_some() {
            write!(f, ", projected_expr=true")?;
        }
        if self.order_mode != OrderMode::Unordered {
            write!(f, ", order_mode={:?}", self.order_mode)?;
        }
        if self.with_row_address {
            write!(f, ", row_address=true")?;
        }
        if self.runtime_bloom.is_some() {
            write!(f, ", runtime_bloom=true")?;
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
        if self.order_mode != OrderMode::Unordered {
            return Ok(None);
        }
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
        if limit.is_some()
            && (self.has_inexact_pushed_filter
                || !self.dynamic_filters.is_empty()
                || self
                    .ordered_sort_spec
                    .as_ref()
                    .is_some_and(|s| s.verify_intra_zone))
        {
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
                    results.push(PushedDown::No);
                } else {
                    results.push(PushedDown::No);
                }
                continue;
            }

            let decline_struct_preds =
                matches!(updated.format, ScandalFormat::Vortex | ScandalFormat::Mixed);
            match translate_physical_expr(
                &expr,
                &updated.projection,
                updated.table_schema.as_ref(),
                &updated.vortex_session,
            ) {
                TranslatedFilter::Exact(pred)
                    if !(decline_struct_preds
                        && predicate_touches_struct_col(&pred, updated.table_schema.as_ref())) =>
                {
                    if !updated.pushed_predicates.contains(&pred) {
                        updated.pushed_predicates.push(pred);
                    }
                    changed = true;
                    results.push(PushedDown::Yes);
                }
                TranslatedFilter::Inexact(pred)
                    if updated.limit.is_none()
                        && !(decline_struct_preds
                            && predicate_touches_struct_col(
                                &pred,
                                updated.table_schema.as_ref(),
                            )) =>
                {
                    if !updated.pushed_predicates.contains(&pred) {
                        updated.pushed_predicates.push(pred);
                    }
                    updated.has_inexact_pushed_filter = true;
                    changed = true;
                    results.push(PushedDown::No);
                }
                TranslatedFilter::Exact(_)
                | TranslatedFilter::Inexact(_)
                | TranslatedFilter::Unsupported => {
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

        let has_del = self.has_deletes() || self.has_file_row_ranges() || self.exact_row_index.is_some();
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
        let shared_state = Arc::clone(&self.shared_state.lock());
        if let Some(state) = shared_state.get() {
            self.global_counters
                .sync_from(&state.telemetry(), &state.pump.metrics());
        }
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.output_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalExec with {} partitions",
                self.output_partitions
            )));
        }

        let expected_streams = self.output_partitions.max(1);
        let shared_state = Arc::clone(&self.shared_state.lock());
        let ticket = ExecStreamTicket::acquire(
            Arc::clone(&self.stream_slots),
            Arc::clone(&self.shared_state),
            Arc::clone(&shared_state),
            Arc::clone(&self.last_telemetry),
            expected_streams,
        );

        let exec_for_init = if shared_state.get().is_some() {
            None
        } else {
            Some(Arc::clone(
                self.init_exec.get_or_init(|| Arc::new(self.fresh_clone())),
            ))
        };

        let out_schema = Arc::clone(&self.projected_schema);
        let projected_schema = Arc::clone(&self.projected_schema);
        let sorted_projected_schema = Arc::clone(&self.sorted_projected_schema);
        let has_nested_field_masks = self.nested_field_masks.is_some();
        let has_projected_expr = self.projected_expr.is_some();
        let col_perm = Arc::clone(&self.col_perm);
        let is_identity_perm = self.is_identity_perm;
        let intra_zone_sort = self
            .ordered_sort_spec
            .as_ref()
            .filter(|s| s.verify_intra_zone)
            .map(|s| s.output_ordering.clone());
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let counters = Arc::clone(&self.global_counters);

        // Wave-lazy LIMIT fast path: for small unordered LIMIT K (<= 1024) over lazy-footer /
        // exact-row-indexed scans, probe 1 file at a time (opening 0 other files!) and stop the
        // instant K rows are gathered.
        if let Some(limit_k) = self.limit
            && limit_k <= 1_024
            && self.order_mode == OrderMode::Unordered
            && !self.with_row_address
            && !self.has_deletes()
            && !self.has_inexact_pushed_filter
            && self.dynamic_filters.is_empty()
            && matches!(self.format, ScandalFormat::Vortex)
            && self.storage.num_files() > 1
            && (self.exact_row_index.is_some() || (self.cached_files.is_none() && self.lazy_footer_loader.is_some()))
        {
            if partition > 0 {
                return Ok(Box::pin(RecordBatchStreamAdapter::new(
                    out_schema,
                    futures::stream::empty(),
                )));
            }
            let exec_clone = self.fresh_clone();
            let wave_ctx = Arc::clone(&context);
            let wave_schema = Arc::clone(&out_schema);
            let wave_fut = async move {
                let n_files = exec_clone.storage.num_files();
                let mut collected_batches: Vec<arrow_array::RecordBatch> = Vec::new();
                let mut remaining = limit_k;
                let mut zone_cols = Vec::new();
                for pred in &exec_clone.pushed_predicates {
                    for &c in pred.referenced_cols() {
                        if !zone_cols.contains(&c) {
                            zone_cols.push(c);
                        }
                    }
                }
                for f_idx in 0..n_files {
                    if remaining == 0 {
                        break;
                    }
                    let r_fut = async {
                        if let Some(ref idx) = exec_clone.exact_row_index {
                            Ok(Some(idx.eval_runs(&[f_idx]).await?))
                        } else {
                            Ok::<_, DataFusionError>(None)
                        }
                    };
                    let f_fut = async {
                        if let Some(ref loader) = exec_clone.lazy_footer_loader {
                            Ok(Some(loader.load_files(&[f_idx], &zone_cols).await?))
                        } else if let Some(ref cached) = exec_clone.cached_files {
                            Ok(Some(vec![cached[f_idx].clone()]))
                        } else {
                            Ok::<_, DataFusionError>(None)
                        }
                    };
                    let (runs_opt, footers_opt) = futures::future::try_join(r_fut, f_fut).await?;
                    let mut merged_ranges = exec_clone
                        .file_row_ranges
                        .as_ref()
                        .and_then(|arr| arr.get(f_idx).cloned())
                        .flatten();
                    if let Some(mut wr) = runs_opt {
                        let r = wr.pop().unwrap_or_default();
                        if r.is_empty() {
                            continue;
                        }
                        merged_ranges = match merged_ranges {
                            None => Some(r),
                            Some(prev) => {
                                let inter = intersect_range_slices(&prev, &r);
                                if inter.is_empty() {
                                    continue;
                                }
                                Some(inter)
                            }
                        };
                    }
                    // When there are no residual predicates, truncate the exact index runs right
                    // here to `remaining` rows so we gather strictly `<= remaining` rows!
                    if exec_clone.pushed_predicates.is_empty()
                        && let Some(ref r) = merged_ranges
                    {
                        merged_ranges = Some(truncate_ranges_to_limit(r, remaining));
                    }
                    let sub_storage =
                        crate::rules::wave_topk::subset_storage(&exec_clone.storage, &[f_idx])?;
                    let sub_exec = ScandalExec::try_new(
                        exec_clone.format,
                        sub_storage,
                        Arc::clone(&exec_clone.table_schema),
                        exec_clone.projection.clone(),
                        exec_clone.pushed_predicates.clone(),
                        Some(remaining),
                        1,
                        exec_clone.total_rows,
                        exec_clone.total_bytes,
                        exec_clone.config.clone(),
                        exec_clone.vortex_session.clone(),
                    )?
                    .with_file_row_ranges(merged_ranges.map(|r| Arc::from(vec![Some(r)])))
                    .with_cached_metadata(footers_opt.map(Arc::from));

                    let mut sub_stream = sub_exec.execute(0, Arc::clone(&wave_ctx))?;
                    while let Some(batch) = sub_stream.try_next().await? {
                        let nr = batch.num_rows();
                        if nr == 0 {
                            continue;
                        }
                        if nr >= remaining {
                            let sliced = if nr > remaining {
                                batch.slice(0, remaining)
                            } else {
                                batch
                            };
                            baseline.record_output(sliced.num_rows());
                            collected_batches.push(sliced);
                            remaining = 0;
                            break;
                        }
                        baseline.record_output(nr);
                        remaining -= nr;
                        collected_batches.push(batch);
                    }
                }
                baseline.done();
                if collected_batches.is_empty() {
                    Ok(arrow_array::RecordBatch::new_empty(wave_schema))
                } else if collected_batches.len() == 1 {
                    Ok(collected_batches.pop().unwrap_or_else(|| arrow_array::RecordBatch::new_empty(wave_schema)))
                } else {
                    Ok(datafusion::common::arrow::compute::concat_batches(
                        &wave_schema,
                        &collected_batches,
                    )?)
                }
            };
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                futures::stream::once(wave_fut),
            )));
        }

        let stream_fut = async move {
            let state = shared_state
                .get_or_try_init(|| async move {
                    match exec_for_init {
                        Some(exec) => exec.init_shared_state().await,
                        None => Err(DataFusionError::Internal(
                            "ScandalExec shared_state uninitialized without exec_for_init".into(),
                        )),
                    }
                })
                .await?;
            let maybe_scan = state.scan.lock().clone();
            let inner = maybe_scan.map(|scan| {
                let mut ps = PartitionStream::new(scan, Arc::clone(&state.pump));
                if !has_nested_field_masks
                    && !has_projected_expr
                    && !sorted_projected_schema.fields().is_empty()
                {
                    ps = ps.with_schema(Arc::clone(&sorted_projected_schema));
                }
                ps
            });
            let done = inner.is_none();
            Ok::<ScandalDfPartitionStream, DataFusionError>(ScandalDfPartitionStream {
                inner,
                ticket,
                projected_schema,
                col_perm,
                is_identity_perm,
                intra_zone_sort,
                baseline,
                counters,
                done,
            })
        };

        let flattened = futures::stream::once(stream_fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema, flattened,
        )))
    }
}

fn collect_bp_variant_targets(bp: &Blueprint, out: &mut Vec<scandal_vortex::VariantGetTarget>) {
    for c in &bp.conjuncts {
        scandal_vortex::collect_promoted_variant_targets(&c.eval, out);
    }
    match &bp.emit {
        scandal::plan::Emit::Project(expr) => {
            scandal_vortex::collect_promoted_variant_targets(expr, out);
        }
        scandal::plan::Emit::Aggregate(reqs) => {
            for r in reqs {
                if let Some(ref inp) = r.input {
                    scandal_vortex::collect_promoted_variant_targets(inp, out);
                }
            }
        }
        scandal::plan::Emit::GroupBy { keys, aggs } => {
            for k in keys {
                scandal_vortex::collect_promoted_variant_targets(k, out);
            }
            for r in aggs {
                if let Some(ref inp) = r.input {
                    scandal_vortex::collect_promoted_variant_targets(inp, out);
                }
            }
        }
        scandal::plan::Emit::Unnest(_) => {}
    }
}

fn rewrite_bp_with_promoted_variants(
    bp: &Blueprint,
    promoted: &[scandal_vortex::PromotedVariantField],
    aug_dt: &vortex_array::dtype::DType,
    session: &VortexSession,
    skip_unselective: bool,
) -> vortex_error::VortexResult<Arc<Blueprint>> {
    use vortex_array::scalar_fn::ScalarFnVTableExt as _;
    use vortex_array::scalar_fn::builtin::boolean::Boolean;
    use vortex_array::scalar_fn::builtin::operators::BooleanOperator;

    let mut new_filter: Option<vortex_array::expr::BoundExpression> = None;
    for c in &bp.conjuncts {
        let rw =
            scandal_vortex::rewrite_bound_expr_with_promoted_variants(&c.eval, promoted, aug_dt)?
                .optimize_recursive()?;
        new_filter = Some(match new_filter {
            None => rw,
            Some(prev) => vortex_array::expr::BoundExpression::try_new(
                Boolean.bind(BooleanOperator::And),
                vec![prev, rw],
            )?,
        });
    }

    let new_emit = match &bp.emit {
        scandal::plan::Emit::Project(expr) => {
            let rw =
                scandal_vortex::rewrite_bound_expr_with_promoted_variants(expr, promoted, aug_dt)?
                    .optimize_recursive()?;
            scandal::plan::Emit::Project(rw)
        }
        scandal::plan::Emit::Aggregate(reqs) => {
            let mut new_reqs = Vec::with_capacity(reqs.len());
            for r in reqs {
                let new_inp = match &r.input {
                    Some(inp) => Some(
                        scandal_vortex::rewrite_bound_expr_with_promoted_variants(
                            inp, promoted, aug_dt,
                        )?
                        .optimize_recursive()?,
                    ),
                    None => None,
                };
                new_reqs.push(match new_inp {
                    Some(e) => scandal::plan::AggRequest::expr(e, r.func.clone()),
                    None => scandal::plan::AggRequest::row_count(),
                });
            }
            scandal::plan::Emit::Aggregate(new_reqs)
        }
        scandal::plan::Emit::GroupBy { keys, aggs } => {
            let mut new_keys = Vec::with_capacity(keys.len());
            for k in keys {
                new_keys.push(
                    scandal_vortex::rewrite_bound_expr_with_promoted_variants(k, promoted, aug_dt)?
                        .optimize_recursive()?,
                );
            }
            let mut new_aggs = Vec::with_capacity(aggs.len());
            for r in aggs {
                let new_inp = match &r.input {
                    Some(inp) => Some(
                        scandal_vortex::rewrite_bound_expr_with_promoted_variants(
                            inp, promoted, aug_dt,
                        )?
                        .optimize_recursive()?,
                    ),
                    None => None,
                };
                new_aggs.push(match new_inp {
                    Some(e) => scandal::plan::AggRequest::expr(e, r.func.clone()),
                    None => scandal::plan::AggRequest::row_count(),
                });
            }
            scandal::plan::Emit::GroupBy {
                keys: new_keys,
                aggs: new_aggs,
            }
        }
        scandal::plan::Emit::Unnest(spec) => scandal::plan::Emit::Unnest(spec.clone()),
    };

    let mut compiled = Blueprint::compile_emit_with_session(new_filter, new_emit, session);
    if skip_unselective {
        compiled = compiled.with_skip_unselective_dynamic(true);
    }
    Ok(Arc::new(compiled))
}

/// Per-zone UTC hour partition computed from in-memory `ZonedV2` statistics.
pub(crate) struct ZoneHourPartition {
    pub(crate) hour_buckets: [Vec<(usize, Vec<Range<u64>>)>; 24],
    pub(crate) mixed: Vec<(usize, Vec<Range<u64>>)>,
    pub(crate) constant_rows: u64,
    pub(crate) total_rows: u64,
}
