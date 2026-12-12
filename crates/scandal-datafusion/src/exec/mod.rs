//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use crate::rules::runtime_bloom::BoundSidecar;
use scandal_tokio::ScanRuntime;
use std::fmt;
use std::sync::Arc;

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
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use rustc_hash::FxHashMap;
use scandal::ScanKvCache;
use scandal::compile::Blueprint;
use scandal::format::{
    OrderedScanHint, PrunedZones, ScanNeeds, ScanRequest, ScanTuning, ZoneOrderHint,
};
use scandal::plan::{ColMask, FieldId, FieldMask, FieldPath, Plan};
use scandal::scan::{OrderMode, ScanAdmission};

use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use crate::expr::{
    OpenTimeDynamicPruning, PushedPredicate, TranslatedFilter, contains_dynamic_filter,
    convert_dynamic_filter_to_vortex, extract_dynamic_field_ids, extract_open_time_dynamic_pruning,
    rebind_columns, remap_physical_expr_to_table, translate_physical_expr,
};
use crate::provider::{
    ScandalStorage, ScandalTable, ScandalTableConfig, build_schema_statistics, vortex_to_df_err,
};

// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].

mod announce;
pub mod arrow_stream;
pub(crate) mod execution;
mod open_file;
mod opened_plan;
mod shared;
mod stream;
#[cfg(test)]
mod tests;

use announce::*;
use open_file::FilePlanner;
use opened_plan::{OpenedPlan, ScanInput};
pub use shared::ScandalExecTelemetry;
pub(crate) use shared::{ScanStreams, SharedScanState};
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

impl OrderedScanSpec {
    /// Whether the lead column sorts descending.
    fn descending(&self) -> bool {
        self.output_ordering.first().options.descending
    }
}

/// Compiles a scan's blueprint for rows of a type, filtered by pushed predicates.
type CompileBlueprint<'a> =
    dyn Fn(&DType, &[PushedPredicate]) -> DFResult<Arc<Blueprint>> + Send + Sync + 'a;

#[derive(Debug)]
pub struct ScandalExec {
    table: ScandalTable,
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
    rows_exact: bool,
    lazy_files: bool,
    order_mode: OrderMode,
    ordered_sort_spec: Option<OrderedScanSpec>,
    with_row_address: bool,
    runtime_bloom: Option<Arc<crate::rules::RuntimeBloomAttachment>>,
    zone_sort_order: Option<(FieldId, SortOptions)>,
    nested_field_masks: Option<Arc<[FieldMask]>>,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
    kv_cache: Option<Arc<ScanKvCache>>,
    config: ScandalTableConfig,
    vortex_session: VortexSession,
    cache: Arc<PlanProperties>,
    streams: ScanStreams,
    init_exec: Arc<std::sync::OnceLock<Arc<Self>>>,
    cached_static_blueprint: Arc<std::sync::OnceLock<Arc<Blueprint>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl ScandalExec {
    /// Constructs a [`ScandalExec`] over `table`, whose files are the objects of `storage` in
    /// order, with initial projection, filters, and limit.
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        table: ScandalTable,
        storage: ScandalStorage,
        table_schema: SchemaRef,
        projection: Vec<usize>,
        pushed_predicates: Vec<PushedPredicate>,
        limit: Option<usize>,
        output_partitions: usize,
        total_rows: u64,
        total_bytes: u64,
        mut config: ScandalTableConfig,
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
        let streams = ScanStreams::new(&metrics);

        // The external index addresses absolute table rows and field ordinals.
        if let Some(index) = &config.vortex_bloom_index
            && (!table.plan().has_exact_row_count() || !index.compatible_with(&table_schema))
        {
            config.vortex_bloom_index = None;
        }
        let kv_cache = config
            .kv_cache
            .as_ref()
            .or_else(|| config.runtime.as_ref().and_then(|rt| rt.kv_cache()))
            .map(Arc::clone);

        Ok(Self {
            table,
            storage: storage.bind(config.runtime.as_ref()),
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
            rows_exact: true,
            lazy_files: false,
            order_mode: OrderMode::Unordered,
            ordered_sort_spec: None,
            with_row_address: false,
            runtime_bloom: None,
            zone_sort_order: None,
            nested_field_masks: None,
            file_int_bounds: Arc::new(FxHashMap::default()),
            kv_cache,
            config,
            vortex_session,
            cache,
            streams,
            init_exec: Arc::new(std::sync::OnceLock::new()),
            cached_static_blueprint: Arc::new(std::sync::OnceLock::new()),
            metrics,
        })
    }

    /// Marks whether an initial filter pushed down via [`ScandalTableProvider`](crate::ScandalTableProvider)
    /// was inexact (preventing `with_fetch` from truncating rows before DataFusion's residual `FilterExec`).
    #[must_use]
    pub const fn with_has_inexact_pushed_filter(mut self, has_inexact: bool) -> Self {
        self.has_inexact_pushed_filter = has_inexact;
        self
    }

    /// Attaches exact non-null integer `[min, max]` bounds per column for scan statistics.
    #[must_use]
    pub fn with_file_int_bounds(mut self, bounds: Arc<FxHashMap<FieldId, (i64, i64)>>) -> Self {
        self.file_int_bounds = bounds;
        self
    }

    /// Marks whether `total_rows` counts the table's live rows exactly, rather than bounding
    /// them because a file may delete rows its metadata cannot count.
    #[must_use]
    pub const fn with_rows_exact(mut self, rows_exact: bool) -> Self {
        self.rows_exact = rows_exact;
        self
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
        if self.init_exec.get().is_some() {
            self = self.fresh_clone();
        }
        self.storage = self.storage.bind(Some(&runtime));
        self.kv_cache = self
            .config
            .kv_cache
            .clone()
            .or_else(|| runtime.kv_cache().cloned());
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
        if self.init_exec.get().is_some() {
            self = self.fresh_clone();
        }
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

    /// Samples active work and shared scheduler demand while this execution is live.
    #[must_use]
    pub fn admission(&self) -> Option<ScanAdmission> {
        self.streams.admission()
    }

    /// Returns a live [`ScandalExecTelemetry`] snapshot (`HostScanTelemetry` + `IoPumpMetrics`),
    /// or `Default` if execution has not yet started.
    #[must_use]
    pub fn telemetry(&self) -> ScandalExecTelemetry {
        self.streams.telemetry()
    }

    /// The scanned table, whose files are the objects of [`Self::storage`] in order.
    #[must_use]
    pub const fn table(&self) -> &ScandalTable {
        &self.table
    }

    /// The scanned files' format names, distinct, in file order (`"parquet+vortex"`).
    #[must_use]
    pub fn format_names(&self) -> &str {
        self.table.format_names()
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

    // Ordinal-only ordering and key probes need the same field at the
    // requested position. Named predicates and projections can still rebind.
    pub(crate) fn has_physical_column(&self, id: FieldId) -> bool {
        if self.table.requires_rebinding(id) {
            return false;
        }
        let Some(fields) = self.table.plan().dtype().as_struct_fields_opt() else {
            return false;
        };
        let Some(logical) = self.table_schema.fields().get(id.0) else {
            return false;
        };
        fields
            .field_name(id.0)
            .is_some_and(|physical| physical.as_ref() == logical.name().as_str())
            && self
                .vortex_session
                .arrow()
                .from_arrow_field(logical)
                .is_ok_and(|ty| {
                    fields
                        .field_by_index(id.0)
                        .is_some_and(|actual| actual == ty)
                })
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

    /// Returns `true` if the virtual `__scandal_row_idx` column, each row's table row number, is
    /// appended.
    #[must_use]
    pub const fn has_row_address(&self) -> bool {
        self.with_row_address
    }

    /// Clones this `ScandalExec` with a narrowed `projection` and an optional trailing virtual
    /// `__scandal_row_idx: UInt64` column, each row's table row number
    /// (`TopKLateMaterializeProbeRule`).
    pub fn clone_with_projection_and_row_address(
        &self,
        projection: Vec<usize>,
        with_row_address: bool,
    ) -> DFResult<Self> {
        let extra = usize::from(with_row_address);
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
            proj_fields.push(Arc::new(ArrowField::new(
                crate::rules::topk_probe::ROW_ADDR_ROW_IDX_COL,
                DataType::UInt64,
                false,
            )));
            perm_vec.push(sorted_unique.len());
        }
        let is_identity_perm = (projection.len() + extra) == (sorted_unique.len() + extra)
            && perm_vec.iter().enumerate().all(|(i, &p)| i == p);
        let projected_schema = Arc::new(Schema::new_with_metadata(
            proj_fields,
            self.table_schema.metadata().clone(),
        ));

        let mut next = self.fresh_clone();
        // Phase-one Top-K can move an already subscribed column to another slot.
        for expr in &mut next.dynamic_filters {
            *expr = rebind_columns(expr, &projected_schema, |slot| {
                let table_col = self.projection.get(slot)?;
                projection.iter().position(|col| col == table_col)
            })?;
        }
        next.projection = projection;
        next.projected_schema = projected_schema;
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

    /// Returns `true` iff any file may hold rows its plans delete, so its metadata (row counts,
    /// zone statistics) may describe rows a scan never returns.
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.config.has_deletes || self.table.may_have_deletes()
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
        next.projection = identity;
        next.col_perm = col_perm;
        next.is_identity_perm = true;
        next.pushed_predicates = pushed_predicates;
        next.dynamic_filters = dynamic_filters;
        next.limit = None;
        next.zone_sort_order = None;
        next.nested_field_masks = None;
        next
    }

    // DF treats any advertised fetch as tighten-able via with_fetch and
    // may discard LocalLimit. A shared budget is not a limit per partition.
    fn can_fuse_fetch(&self) -> bool {
        self.output_partitions == 1 && self.can_limit_output()
    }

    pub(crate) fn with_shared_budget(&self, rows: usize) -> Option<Self> {
        if self.order_mode != OrderMode::Unordered
            || !self.can_limit_output()
            || self.limit.is_some_and(|limit| limit <= rows)
        {
            return None;
        }
        let mut copy = self.fresh_clone();
        copy.limit = Some(rows);
        Some(copy)
    }

    fn can_limit_output(&self) -> bool {
        !self.has_inexact_pushed_filter
            && self.dynamic_filters.is_empty()
            && !self
                .ordered_sort_spec
                .as_ref()
                .is_some_and(|s| s.verify_intra_zone)
    }

    /// A new execution must not publish observations to the previous
    /// plan, even when this scan is embedded inside a pushdown operator.
    pub(crate) fn reset_scan(&self) -> Arc<Self> {
        let mut fresh = self.fresh_clone();
        fresh.runtime_bloom = self
            .runtime_bloom
            .as_ref()
            .map(|attachment| Arc::new(attachment.reset()));
        Arc::new(fresh)
    }

    fn fresh_clone(&self) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        let streams = ScanStreams::new(&metrics);
        Self {
            table: self.table.clone(),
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
            rows_exact: self.rows_exact,
            lazy_files: self.lazy_files,
            order_mode: self.order_mode,
            ordered_sort_spec: self.ordered_sort_spec.clone(),
            with_row_address: self.with_row_address,
            runtime_bloom: self.runtime_bloom.as_ref().map(Arc::clone),
            zone_sort_order: self.zone_sort_order,
            nested_field_masks: self.nested_field_masks.as_ref().map(Arc::clone),
            file_int_bounds: Arc::clone(&self.file_int_bounds),
            kv_cache: self.kv_cache.as_ref().map(Arc::clone),
            config: self.config.clone(),
            vortex_session: self.vortex_session.clone(),
            cache: Arc::clone(&self.cache),
            streams,
            init_exec: Arc::new(std::sync::OnceLock::new()),
            cached_static_blueprint: Arc::new(std::sync::OnceLock::new()),
            metrics,
        }
    }

    /// Plans the table for one scan with per-zone statistics for `extra_zone_cols`.
    #[cfg(test)]
    pub(crate) async fn open_plan_with_zone_cols(
        &self,
        extra_zone_cols: &[FieldId],
    ) -> DFResult<OpenedPlan> {
        self.open_plan_with_zone_cols_and_dyn_pruning(
            extra_zone_cols,
            &[],
            self.output_partitions,
            &OpenTimeDynamicPruning::default(),
            None,
        )
        .await
    }

    /// Plans the table for one scan of a blueprint `compile_bp` compiles (e.g. `Emit::GroupBy`
    /// or `Emit::Unnest`), forwarding `extra_dict_cols` into Parquet dict pushdown.
    pub(crate) async fn open_plan_for_custom_blueprint<F>(
        &self,
        extra_zone_cols: &[FieldId],
        extra_dict_cols: &[FieldId],
        workers: usize,
        open_dyn: &OpenTimeDynamicPruning,
        compile_bp: F,
    ) -> DFResult<OpenedPlan>
    where
        F: Fn(&DType, &[PushedPredicate]) -> DFResult<Arc<Blueprint>> + Send + Sync,
    {
        self.open_plan_with_zone_cols_and_dyn_pruning(
            extra_zone_cols,
            extra_dict_cols,
            workers,
            open_dyn,
            Some(&compile_bp),
        )
        .await
    }

    async fn open_plan_with_zone_cols_and_dyn_pruning(
        &self,
        extra_zone_cols: &[FieldId],
        extra_dict_cols: &[FieldId],
        workers: usize,
        open_dyn: &OpenTimeDynamicPruning,
        custom_compile_bp: Option<&CompileBlueprint<'_>>,
    ) -> DFResult<OpenedPlan> {
        let mut zone_cols = extract_dynamic_field_ids(
            &self.dynamic_filters,
            &self.projection,
            self.table_schema.as_ref(),
        );
        zone_cols.extend_from_slice(extra_zone_cols);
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
            for &col in rb.monitored_cols() {
                if !zone_cols.contains(&col) {
                    zone_cols.push(col);
                }
            }
        }
        zone_cols.sort_unstable();
        zone_cols.dedup();

        let is_ordered_scan = self.ordered_sort_spec.is_some();
        let with_row_addr = self.with_row_address;
        let preserve_sidecar_zones = self.config.vortex_bloom_index.is_some();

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
            if let Some(pred) = convert_dynamic_filter_to_vortex(
                dyn_expr,
                &self.projection,
                &self.table_schema,
                &self.projected_schema,
                &self.vortex_session,
            ) {
                all_preds.push(pred);
            }
        }
        let mut proj_ids: Vec<FieldId> = self.projection.iter().copied().map(FieldId).collect();
        if with_row_addr {
            let n_tbl = self.table_schema.fields().len();
            proj_ids.push(FieldId(n_tbl));
        }
        let proj_mask = ColMask::from_indices(proj_ids);
        let is_static_unmasked = custom_compile_bp.is_none()
            && all_preds.len() == self.pushed_predicates.len()
            && self.nested_field_masks.is_none();
        let compile = |dtype: &DType| -> DFResult<Arc<Blueprint>> {
            if let Some(compile_fn) = custom_compile_bp {
                return compile_fn(dtype, &all_preds);
            }
            let filter =
                PushedPredicate::bind_conjunction(&all_preds, dtype).map_err(vortex_to_df_err)?;
            let compiled = if let Some(ref masks) = self.nested_field_masks {
                Blueprint::compile_masks(dtype, filter, masks)
            } else if dtype != &schema_fallback_dtype {
                // Only the original table defines these ordinals. Bind
                // named output fields against the discovered physical type.
                let masks = proj_mask.to_field_masks(&schema_fallback_dtype);
                Blueprint::compile_masks(dtype, filter, &masks)
            } else {
                Blueprint::compile(dtype, filter, proj_mask.clone())
            }
            .map_err(vortex_to_df_err)?;
            Ok(Arc::new(compiled.with_skip_unselective_dynamic(true)))
        };
        let blueprint = if is_static_unmasked {
            if let Some(cached) = self.cached_static_blueprint.get() {
                Arc::clone(cached)
            } else {
                let compiled = compile(&schema_fallback_dtype)?;
                let _ = self.cached_static_blueprint.set(Arc::clone(&compiled));
                compiled
            }
        } else {
            compile(&schema_fallback_dtype)?
        };

        let pruned = Arc::new(PrunedZones::default());

        let mut open_cols = blueprint.masks().total_cols.clone();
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

        let coalesce =
            if self.with_row_address && self.config.coalesce.is_none() && self.storage.is_local() {
                Some(scandal::io::CoalesceConfig::point_probe())
            } else {
                self.config.effective_coalesce(&self.storage)
            };
        // Coalescing controls which address gaps the host can bridge. Use
        // the same backend classification as scheduler limits for defaults.
        let local = self.storage.is_local();
        let _rt_guard = self.config.runtime.as_ref().map(|rt| rt.acquire_io_guard());
        let io = self.storage.io(&self.config, coalesce);
        if open_dyn.always_false {
            let empty_plan = Arc::new(Plan::Empty {
                dtype: schema_fallback_dtype,
            });
            let pruned_est = if self.total_rows == 0 {
                0
            } else {
                self.total_rows.div_ceil(8192).max(1)
            };
            pruned.record(0, pruned_est);
            return Ok(OpenedPlan {
                input: ScanInput::Direct(empty_plan),
                parts: Vec::new(),
                predicates: all_preds,
                request: Arc::new(ScanRequest::new(blueprint).with_pruned(pruned)),
                open_cols,
                io,
            });
        }

        io.bind_custom_plan(&self.table)?;
        let mut file_request = ScanRequest::new(blueprint)
            .with_pruned(pruned)
            .with_table_dtype(schema_fallback_dtype.clone())
            .with_needs(ScanNeeds {
                dynamic_zone_cols: zone_cols.clone(),
                finest_zones: Vec::new(),
                ordered: self.ordered_sort_spec.as_ref().map(|spec| OrderedScanHint {
                    column: spec.lead_col,
                    descending: spec.descending(),
                    verify_within_zones: spec.verify_intra_zone,
                    fine_zones: spec.page_granular_parquet,
                }),
                zone_order: self.zone_sort_order.map(|(column, options)| ZoneOrderHint {
                    column,
                    descending: options.descending,
                    nulls_first: options.nulls_first,
                }),
                row_address: with_row_addr,
                preload_deletes: false,
            })
            .with_tuning(ScanTuning {
                expected_workers: workers,
                target_morsel_rows: self.config.target_morsel_rows,
                coarse_morsels: !local,
                random_access: false,
                zone_aggregation: false,
                dict_cols: extra_dict_cols.to_vec(),
            });
        if with_row_addr {
            // The row-address adapter annotates field tables synchronously.
            file_request = file_request.with_materialized_fields();
        }
        if let Some(attachment) = &self.runtime_bloom {
            file_request = file_request.with_index_probes(attachment.index_probes());
        }
        let sidecar = self.config.vortex_bloom_index.as_ref().map(|index| {
            let counters = file_request.index_probes.get_or_insert_with(Arc::default);
            Arc::new(BoundSidecar::new(
                Arc::clone(index),
                schema_fallback_dtype.clone(),
                Arc::clone(counters),
            ))
        });
        let file_request = Arc::new(file_request);
        let footer_budget = self.config.lazy_footer_concurrency.max(1);
        // These consumers still need placed parts to order or decorate in
        // table coordinates. Embedded membership indexes, per-file deletes
        // and runtime predicates are handled by ordinary worker discovery.
        let needs_parts = self.order_mode != OrderMode::Unordered
            || is_ordered_scan
            || self.zone_sort_order.is_some()
            || sidecar.is_some()
            || with_row_addr;
        if !needs_parts
            && let Some(root) = self.table.incremental_root()
            && root.dtype() == &schema_fallback_dtype
        {
            return Ok(OpenedPlan {
                input: ScanInput::Directory {
                    root: Arc::clone(root),
                    footer_budget,
                },
                parts: Vec::new(),
                predicates: all_preds,
                request: file_request,
                open_cols,
                io,
            });
        }
        let planner =
            FilePlanner::new(Arc::clone(&file_request), footer_budget).with_sidecar(sidecar);
        let all_file_plans = planner.plan(self.table.plan(), &io).await?;
        let fallback_dtype = all_file_plans
            .first()
            .map(|p| p.dtype().clone())
            .unwrap_or_else(|| schema_fallback_dtype.clone());
        let mut live_file_plans: Vec<Arc<Plan>> = all_file_plans
            .into_iter()
            .filter(|p| !p.is_proven_empty())
            .collect();
        let parts = live_file_plans.clone();
        let mut root_plan = if live_file_plans.is_empty() {
            Arc::new(Plan::Empty {
                dtype: fallback_dtype,
            })
        } else if file_request.blueprint().is_aggregate() {
            // The aggregate adapter consumes the original parts grouped by physical type.
            // Only the first type is needed here to bind its initial accumulator.
            Arc::clone(&live_file_plans[0])
        } else if live_file_plans.len() == 1
            && let Some(only) = live_file_plans.pop()
        {
            only
        } else {
            let dtype = live_file_plans
                .first()
                .map(|p| p.dtype().clone())
                .unwrap_or(fallback_dtype);
            let children = if is_ordered_scan {
                flatten_multi_file_morsels(live_file_plans, false)
            } else if !preserve_sidecar_zones {
                flatten_multi_file_morsels(live_file_plans, !local && self.limit.is_none())
            } else {
                live_file_plans
            };
            Plan::try_from_partitions(dtype, children).map_err(vortex_to_df_err)?
        };

        // A file can expose a different physical type from the table schema.
        // Rebind the same query once, keeping the request's execution bindings.
        let actual_dtype = root_plan.dtype();
        let request = if *actual_dtype != schema_fallback_dtype {
            Arc::new(
                (*file_request)
                    .clone()
                    .with_blueprint(compile(actual_dtype)?)
                    .with_table_dtype(actual_dtype.clone()),
            )
        } else {
            file_request
        };

        if let Some((sort_col, sort_opts)) = self.zone_sort_order {
            root_plan = reorder_plan_zones_for_topk(root_plan, sort_col, sort_opts, &io)
                .await
                .map_err(vortex_to_df_err)?;
        }

        Ok(OpenedPlan {
            input: ScanInput::Direct(root_plan),
            predicates: all_preds,
            parts,
            request,
            open_cols,
            io,
        })
    }

    async fn init_shared_state(&self) -> DFResult<SharedScanState> {
        let open_dyn = extract_open_time_dynamic_pruning(&self.dynamic_filters);
        let opened = self
            .open_plan_with_zone_cols_and_dyn_pruning(
                &[],
                &[],
                self.output_partitions,
                &open_dyn,
                None,
            )
            .await?;
        let root_plan = opened.input.root();
        let open_cols = &opened.open_cols;
        let should_announce = matches!(opened.input, ScanInput::Direct(_))
            && !self.storage.is_local()
            && self.limit.is_none()
            && self.zone_sort_order.is_none()
            && self.runtime_bloom.is_none()
            && self.config.vortex_bloom_index.is_none()
            && self.order_mode == OrderMode::Unordered;
        let should_cloud_prefetch_all = should_announce
            && !open_dyn.has_unresolved
            && opened.request.blueprint().conjuncts().is_empty()
            && self.config.runtime.is_none()
            && self.config.segment_budget_bytes.is_none();
        let announce_scope = if should_announce {
            let scope = opened.io.scope();
            let staged = announce_generic_plan_reads(
                root_plan,
                open_cols,
                &scope,
                should_cloud_prefetch_all,
            )
            .unwrap_or(0);
            if should_cloud_prefetch_all && staged > 0 {
                opened.io.pump.kick();
            }
            Some(scope)
        } else {
            None
        };

        let mut builder = opened.scan_builder(self, self.order_mode)?;
        if self
            .ordered_sort_spec
            .as_ref()
            .is_some_and(|s| s.verify_intra_zone)
        {
            builder = builder.with_chunking(scandal::plan::Chunking::Aligned {
                max_rows: usize::MAX,
            });
        }
        if let Some(lim) = self.limit {
            builder = builder.with_row_limit(u64::try_from(lim).unwrap_or(u64::MAX));
        }
        let scan = Arc::new(builder.start());

        Ok(SharedScanState::new(scan, opened.io, announce_scope))
    }
}

impl DisplayAs for ScandalExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalExec: format={}, files={}, partitions={}, projection=[",
            self.format_names(),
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
        Ok(self.reset_scan())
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
        if limit.is_some() && !self.can_fuse_fetch() {
            return None;
        }
        let mut copy = self.fresh_clone();
        copy.limit = limit;
        Some(Arc::new(copy))
    }

    fn fetch(&self) -> Option<usize> {
        self.limit.filter(|_| self.can_fuse_fetch())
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

        // A parent predicate applies after this scan's fetch. Even an exact
        // predicate could substitute a later row for an earlier rejected one.
        if self.limit.is_some() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![PushedDown::No; child_pushdown_result.parent_filters.len()],
            ));
        }
        let mut updated = self.fresh_clone();
        let mut changed = false;
        let mut results = Vec::with_capacity(child_pushdown_result.parent_filters.len());

        for item in child_pushdown_result.parent_filters {
            let expr = item.filter;
            if contains_dynamic_filter(&expr) {
                if remap_physical_expr_to_table(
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
                TranslatedFilter::Inexact(pred) => {
                    if !updated.pushed_predicates.contains(&pred) {
                        updated.pushed_predicates.push(pred);
                    }
                    updated.has_inexact_pushed_filter = true;
                    changed = true;
                    results.push(PushedDown::No);
                }
                TranslatedFilter::Unsupported => {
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

        let has_del = !self.rows_exact;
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
        if !self.pushed_predicates.is_empty() {
            #[allow(clippy::cast_possible_truncation)]
            let selectivity = 0.2_f64.powi(self.pushed_predicates.len() as i32);
            stats = stats.to_inexact();
            #[allow(clippy::cast_possible_truncation)]
            {
                stats.num_rows = stats
                    .num_rows
                    .map(|n| ((n as f64 * selectivity).ceil() as usize).max(1));
                stats.total_byte_size = stats
                    .total_byte_size
                    .map(|b| ((b as f64 * selectivity).ceil() as usize).max(1));
            }
        }
        if self.limit.is_some() {
            stats = stats.with_fetch(self.limit, 0, 1)?;
        }
        Ok(Arc::new(stats))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let _ = self.telemetry();
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let projected_schema = Arc::clone(&self.projected_schema);
        let col_perm = Arc::clone(&self.col_perm);
        let is_identity_perm = self.is_identity_perm;
        let intra_zone_sort = self
            .ordered_sort_spec
            .as_ref()
            .filter(|s| s.verify_intra_zone)
            .map(|s| s.output_ordering.clone());
        self.streams.execute(
            partition,
            self.output_partitions,
            &self.metrics,
            Arc::clone(&projected_schema),
            || {
                let exec = Arc::clone(self.init_exec.get_or_init(|| Arc::new(self.fresh_clone())));
                async move { exec.init_shared_state().await }
            },
            move |batch| {
                let batch = reconcile_batch(batch, &projected_schema, &col_perm, is_identity_perm)?;
                if let Some(ordering) = &intra_zone_sort {
                    crate::rules::sort_elim::ensure_batch_sorted(batch, ordering)
                } else {
                    Ok(batch)
                }
            },
        )
    }
}
