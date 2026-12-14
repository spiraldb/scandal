//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use scandal_tokio::ScanRuntime;
use std::fmt;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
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
use scandal::format::ScanHints;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::ScanResourceSnapshot;
use scandal::operator::scan::{Scan, ScanOrder};
use scandal::plan::{ColMask, FieldId, FieldMask, Plan};
use vortex_expr::{col, pack};
use vortex_layout::layouts::row_idx::row_idx;

use vortex_array::dtype::DType;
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

pub mod arrow_stream;
pub(crate) mod execution;
mod opened_plan;
mod shared;
mod stream;
#[cfg(test)]
mod tests;
mod traversal;

use opened_plan::OpenedPlan;
pub use shared::ScandalExecTelemetry;
pub(crate) use shared::{ScanStreams, SharedScanState};
pub(crate) use stream::reconcile_batch;
use stream::*;
pub(crate) use stream::{
    build_plan_properties, can_construct_placeholder_field, reconcile_column_array,
};

use traversal::Traversal;

/// Compiles a scan's request for rows of a type, filtered by pushed predicates.
type CompileRequest<'a> =
    dyn Fn(&DType, &[PushedPredicate]) -> DFResult<ScanRequest> + Send + Sync + 'a;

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
    traversal: Traversal,
    with_row_address: bool,
    runtime_bloom: Option<Arc<crate::rules::RuntimeBloomAttachment>>,
    nested_field_masks: Option<Arc<[FieldMask]>>,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
    kv_cache: Option<Arc<ScanKvCache>>,
    config: ScandalTableConfig,
    vortex_session: VortexSession,
    cache: Arc<PlanProperties>,
    streams: ScanStreams,
    init_exec: Arc<std::sync::OnceLock<Arc<Self>>>,
    cached_static_request: Arc<std::sync::OnceLock<ScanRequest>>,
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
        table.validate_schema(&vortex_session, &table_schema)?;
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
        if let Some(index) = &config.membership_index
            && (table.plan().row_domain().exact_rows().is_none()
                || !index.compatible_with(table.plan(), &table_schema))
        {
            config.membership_index = None;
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
            rows_exact: false,
            lazy_files: false,
            traversal: Traversal::Unordered,
            with_row_address: false,
            runtime_bloom: None,
            nested_field_masks: None,
            file_int_bounds: Arc::new(FxHashMap::default()),
            kv_cache,
            config,
            vortex_session,
            cache,
            streams,
            init_exec: Arc::new(std::sync::OnceLock::new()),
            cached_static_request: Arc::new(std::sync::OnceLock::new()),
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
    pub(crate) const fn with_rows_exact(mut self, rows_exact: bool) -> Self {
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

    /// Clones this `ScandalExec` clearing any transient `HashJoinExec` dynamic filters (`SortedProbeJoinRule`).
    #[must_use]
    pub fn clone_clean_for_probe(&self) -> Self {
        let mut next = self.fresh_clone();
        next.dynamic_filters.clear();
        next
    }

    /// Samples active work and shared scheduler demand while this execution is live.
    #[must_use]
    pub fn resource_snapshot(&self) -> Option<ScanResourceSnapshot> {
        self.streams.resource_snapshot()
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
        // Dynamic predicates and physical sort keys use projected slots.
        let remap = |slot: usize| {
            let table_col = self.projection.get(slot)?;
            projection.iter().position(|col| col == table_col)
        };
        next.traversal.rebind(&projected_schema, remap)?;
        for expr in &mut next.dynamic_filters {
            *expr = rebind_columns(expr, &projected_schema, remap)?;
        }
        next.projection = projection;
        next.projected_schema = projected_schema;
        next.col_perm = Arc::from(perm_vec);
        next.is_identity_perm = is_identity_perm;
        next.with_row_address = with_row_address;
        next.cache = Arc::new(build_plan_properties_with_ordering(
            &next.projected_schema,
            next.output_partitions,
            next.output_ordering(),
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
        next.traversal = Traversal::Unordered;
        next.cache = Arc::new(build_plan_properties(
            &next.projected_schema,
            next.output_partitions,
        ));
        next.nested_field_masks = None;
        next
    }

    // DF treats any advertised fetch as tighten-able via with_fetch and
    // may discard LocalLimit. A shared budget is not a limit per partition.
    fn can_fuse_fetch(&self) -> bool {
        self.output_partitions == 1 && self.can_limit_output()
    }

    pub(crate) fn with_shared_budget(&self, rows: usize) -> Option<Self> {
        if self.output_ordering().is_some()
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
            && self.traversal.segment_rows().is_none()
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
            traversal: self.traversal.clone(),
            with_row_address: self.with_row_address,
            runtime_bloom: self.runtime_bloom.as_ref().map(Arc::clone),
            nested_field_masks: self.nested_field_masks.as_ref().map(Arc::clone),
            file_int_bounds: Arc::clone(&self.file_int_bounds),
            kv_cache: self.kv_cache.as_ref().map(Arc::clone),
            config: self.config.clone(),
            vortex_session: self.vortex_session.clone(),
            cache: Arc::clone(&self.cache),
            streams,
            init_exec: Arc::new(std::sync::OnceLock::new()),
            cached_static_request: Arc::new(std::sync::OnceLock::new()),
            metrics,
        }
    }

    /// Plans the table for one scan with per-zone statistics for `extra_zone_cols`.
    #[cfg(test)]
    pub(crate) fn open_plan_with_zone_cols(
        &self,
        extra_zone_cols: &[FieldId],
    ) -> DFResult<OpenedPlan> {
        self.bind_scan(
            extra_zone_cols,
            &[],
            self.output_partitions,
            &OpenTimeDynamicPruning::default(),
            None,
        )
    }

    /// Plans the table for one scan of a request `compile_request` compiles (e.g. `Emit::grouped_aggregate`
    /// or `Emit::Unnest`), forwarding `extra_dict_cols` into Parquet dict pushdown.
    pub(crate) fn open_plan_for_custom_request<F>(
        &self,
        extra_zone_cols: &[FieldId],
        extra_dict_cols: &[FieldId],
        workers: usize,
        open_dyn: &OpenTimeDynamicPruning,
        compile_request: F,
    ) -> DFResult<OpenedPlan>
    where
        F: Fn(&DType, &[PushedPredicate]) -> DFResult<ScanRequest> + Send + Sync,
    {
        self.bind_scan(
            extra_zone_cols,
            extra_dict_cols,
            workers,
            open_dyn,
            Some(&compile_request),
        )
    }

    fn bind_scan(
        &self,
        extra_zone_cols: &[FieldId],
        extra_dict_cols: &[FieldId],
        workers: usize,
        open_dyn: &OpenTimeDynamicPruning,
        custom_compile_request: Option<&CompileRequest<'_>>,
    ) -> DFResult<OpenedPlan> {
        let mut zone_cols = extract_dynamic_field_ids(
            &self.dynamic_filters,
            &self.projection,
            self.table_schema.as_ref(),
        );
        zone_cols.extend_from_slice(extra_zone_cols);
        if let Some(ref rb) = self.runtime_bloom {
            zone_cols.extend_from_slice(rb.monitored_cols());
        }
        let requirements = self
            .traversal
            .requirements(zone_cols, self.with_row_address);
        let scan_dtype = self.table.plan().dtype().clone();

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
        let is_static_unmasked = custom_compile_request.is_none()
            && all_preds.len() == self.pushed_predicates.len()
            && self.nested_field_masks.is_none();
        let compile = || -> DFResult<ScanRequest> {
            let dtype = &scan_dtype;
            if let Some(compile_fn) = custom_compile_request {
                return compile_fn(dtype, &all_preds);
            }
            let filter =
                PushedPredicate::bind_conjunction(&all_preds, dtype).map_err(vortex_to_df_err)?;
            let compiled = if self.with_row_address {
                // A table address is an output expression. Its input is the
                // original schema, including in a deferred partition.
                let mut columns = self.projection.clone();
                columns.sort_unstable();
                columns.dedup();
                let mut fields = columns
                    .into_iter()
                    .map(|i| {
                        let name = self.table_schema.field(i).name().as_str();
                        (name, col(name))
                    })
                    .collect::<Vec<_>>();
                fields.push((crate::rules::topk_probe::ROW_ADDR_ROW_IDX_COL, row_idx()));
                pack(fields, dtype.nullability()).bind(dtype).map(|expr| {
                    ScanRequest::new_with_session(
                        filter,
                        scandal::plan::Emit::Project(expr),
                        &self.vortex_session,
                    )
                })
            } else if let Some(ref masks) = self.nested_field_masks {
                ScanRequest::project_masks_with_session(dtype, filter, masks, &self.vortex_session)
            } else {
                let columns =
                    ColMask::from_indices(self.projection.iter().copied().map(FieldId).collect());
                ScanRequest::project_columns_with_session(
                    dtype,
                    filter,
                    columns,
                    &self.vortex_session,
                )
            }
            .map_err(vortex_to_df_err)?;
            Ok(compiled.with_skip_unselective_dynamic(true))
        };
        let base = if is_static_unmasked {
            if let Some(cached) = self.cached_static_request.get() {
                cached.clone()
            } else {
                let compiled = compile()?;
                let _ = self.cached_static_request.set(compiled.clone());
                compiled
            }
        } else {
            compile()?
        };

        let coalesce =
            if self.with_row_address && self.config.coalesce.is_none() && self.storage.is_local() {
                Some(scandal::io::CoalesceConfig::point_probe())
            } else {
                self.config.effective_coalesce(&self.storage)
            };
        // Coalescing controls which address gaps the host can bridge. Use
        // the same backend classification as scheduler limits for defaults.
        let local = self.storage.is_local();
        let io = self.storage.io(&self.config, coalesce);
        let root = if open_dyn.always_false {
            Arc::new(Plan::Empty {
                dtype: scan_dtype.clone(),
            })
        } else {
            self.table.bind_for_execution(&io)?;
            Arc::clone(self.table.plan())
        };
        let request = base
            .with_table_dtype(scan_dtype.clone())
            .with_requirements(requirements)
            .with_hints(ScanHints {
                zone_order: self.traversal.zone_hint(),
                expected_workers: workers,
                target_morsel_rows: self.config.target_morsel_rows,
                coarse_morsels: !local,
                random_access: false,
                zone_aggregation: false,
                dict_cols: extra_dict_cols.to_vec(),
            });
        let order = if custom_compile_request.is_some() {
            ScanOrder::Unordered
        } else {
            self.order_mode()
        };
        let budget = self.config.lazy_footer_concurrency.max(1);
        #[cfg(test)]
        let expansion = request.for_expansion(&self.vortex_session);
        let mut builder = Scan::builder_with_scheduler(
            Arc::clone(&root),
            request,
            Arc::clone(io.scheduler()),
            order,
        )
        .map_err(vortex_to_df_err)?
        .with_object_binding(io.binding())
        .with_session(self.vortex_session.clone())
        .map_options(|options| {
            options
                .with_target_pending_expansions_per_worker(budget)
                .with_max_expansion_permits_per_scan(budget)
        });
        if let Some(kv) = self.kv_cache() {
            builder = builder.with_kv_cache(Arc::clone(kv));
        }
        let mut counters = self
            .runtime_bloom
            .as_ref()
            .map(|attachment| attachment.index_probes());
        if let Some(index) = &self.config.membership_index {
            builder = builder.with_root_index(Arc::clone(index).bind(
                scan_dtype,
                Arc::clone(counters.get_or_insert_with(Arc::default)),
            ));
        }
        if let Some(counters) = counters {
            builder = builder.with_index_probes(counters);
        }
        Ok(OpenedPlan {
            builder,
            io,
            #[cfg(test)]
            root,
            #[cfg(test)]
            request: expansion,
        })
    }

    fn init_shared_state(&self) -> DFResult<SharedScanState> {
        let open_dyn = extract_open_time_dynamic_pruning(&self.dynamic_filters);
        let opened = self.bind_scan(&[], &[], self.output_partitions, &open_dyn, None)?;
        let mut builder = opened.builder;
        if let Some(lim) = self.limit {
            builder = builder.with_row_limit(u64::try_from(lim).unwrap_or(u64::MAX));
        }
        let scan = match self.traversal.segment_rows() {
            Some(physical_row_counts)
                if !open_dyn.always_false && !self.table.plan().is_proven_empty() =>
            {
                builder
                    .start_segmented_output(physical_row_counts.iter().copied())
                    .map_err(vortex_to_df_err)?
            }
            _ => builder.start(),
        };
        Ok(SharedScanState::new(Arc::new(scan), opened.io))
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
        if let Some((col, opts)) = self.zone_sort_order() {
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
        if self.output_ordering().is_some() {
            write!(f, ", order_mode={:?}", self.order_mode())?;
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
        if self.output_ordering().is_some() {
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

        if self.lazy_files || (!self.rows_exact && self.total_rows == 0) {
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
            .traversal
            .segment_rows()
            .and_then(|_| self.output_ordering().cloned());
        self.streams.execute(
            partition,
            self.output_partitions,
            &self.metrics,
            Arc::clone(&projected_schema),
            || {
                let exec = Arc::clone(self.init_exec.get_or_init(|| Arc::new(self.fresh_clone())));
                async move { exec.init_shared_state() }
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
