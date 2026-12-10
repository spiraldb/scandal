//! [`TopKLateMaterializeProbeRule`] and [`ScandalProbeHydrateExec`]: two-phase Top-K late
//! materialization over wide [`ScandalExec`] tables powered by ScanDAL's [`RandomProbe`] (`Probe`).
//!
//! - **Phase 1**: Narrows [`ScandalExec`] to project strictly the sort-key column(s), any required
//!   filter columns, and zero-I/O virtual `(__scandal_file_id, __scandal_row_idx)` coordinates,
//!   feeding `SortExec(fetch=k)` (plus best-first `zone_sort_order` pruning when applicable).
//! - **Phase 2**: [`ScandalProbeHydrateExec`] collects the `<= k` winning `(file_id, row_idx)`
//!   addresses and hydrates all deferred wide payload columns via [`RandomProbe`] (`ProbeWave::RowIds`),
//!   skipping physical I/O and decompression on 99.9%+ of non-winning payload rows.

use std::any::Any;
use std::fmt;
use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;

use arrow_array::{
    ArrayRef as ArrowArrayRef, RecordBatch, StructArray as ArrowStructArray, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::TryStreamExt;
use futures::future::try_join_all;
use rustc_hash::FxHashMap;
use scandal::ScanQuery;
use scandal::budget::S3FifoCache;
use scandal::host::SharedIoPump;
use scandal::io::{CoalesceConfig, IoLimits, IoRequest, IoScheduler, ReadTarget};
use scandal::plan::{
    ColMask, EvalCx, Field as VxField, FieldId, FieldMask, FieldMaskOps, FieldTable, IoCx, LazyNode,
    LeafNode, Plan, PlanSequence, ReadBuffers, RowSet, SeekGranularity,
};
use scandal::probe::{PointProbeProgress, Probe, ProbeBatch, ProbeWave, RandomProbe, RowAddress};
use scandal::scan::OrderMode;
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::{VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder, VortexSharedState};
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_err};
use vortex_layout::segments::SegmentSource;

use crate::exec::{ScandalExec, UnreachableVortexSegSource, reconcile_batch};
use crate::expr::extract_dynamic_field_ids;
use crate::provider::{
    CachedFileMetadata, ScandalFormat, drive_with_pump, register_storage_objects, vortex_to_df_err,
};

pub(crate) const ROW_ADDR_FILE_ID_COL: &str = "__scandal_file_id";
pub(crate) const ROW_ADDR_ROW_IDX_COL: &str = "__scandal_row_idx";

/// Default maximum `LIMIT k` eligible for two-phase [`TopKLateMaterializeProbeRule`] rewriting.
pub const DEFAULT_TOPK_PROBE_MAX_FETCH: usize = 1_024;

/// Default minimum number of deferred payload columns required to trigger late materialization.
pub const DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS: usize = 4;

/// Physical optimizer rule rewriting wide-table `SortExec(fetch=k)` over [`ScandalExec`] into a
/// narrow sort-key + `(file_id, row_idx)` scan followed by [`ScandalProbeHydrateExec`] (`Probe::Random`).
#[derive(Debug, Clone)]
pub struct TopKLateMaterializeProbeRule {
    max_fetch: usize,
    min_payload_cols: usize,
}

impl Default for TopKLateMaterializeProbeRule {
    fn default() -> Self {
        Self::new()
    }
}

impl TopKLateMaterializeProbeRule {
    /// Creates a [`TopKLateMaterializeProbeRule`] with default thresholds (`max_fetch = 1024`,
    /// `min_payload_cols = 4`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_fetch: DEFAULT_TOPK_PROBE_MAX_FETCH,
            min_payload_cols: DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS,
        }
    }

    /// Overrides the maximum `LIMIT k` (`fetch`) eligible for two-phase probe hydration.
    #[must_use]
    pub const fn with_max_fetch(mut self, max_fetch: usize) -> Self {
        self.max_fetch = max_fetch;
        self
    }

    /// Overrides the minimum number of deferred payload columns required to trigger rewriting.
    #[must_use]
    pub const fn with_min_payload_cols(mut self, min_payload_cols: usize) -> Self {
        self.min_payload_cols = min_payload_cols;
        self
    }
}

impl PhysicalOptimizerRule for TopKLateMaterializeProbeRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let max_k = self.max_fetch;
        let min_payload = self.min_payload_cols;
        let transformed = plan.transform_down(|node| {
            if let Some(rewritten) = try_rewrite_topk_probe(&node, max_k, min_payload)? {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_topk_late_materialize_probe"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Telemetry snapshot recorded by [`ScandalProbeHydrateExec`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ScandalProbeHydrateTelemetry {
    /// Number of winning Top-K rows hydrated via `Probe::Random`.
    pub rows_hydrated: u64,
    /// Number of deferred wide payload columns hydrated in Phase 2.
    pub deferred_columns: u64,
    /// Total I/O targets fetched by `Probe::Random`.
    pub probe_io_targets_fetched: u64,
    /// Physical read operations issued by Phase 2's `SharedIoPump`.
    pub physical_gets: u64,
    /// Physical payload bytes read from storage during Phase 2 hydration.
    pub physical_bytes_read: u64,
}

#[derive(Debug)]
struct HydrateMetrics {
    rows_hydrated: AtomicU64,
    deferred_columns: AtomicU64,
    probe_io_targets_fetched: AtomicU64,
    physical_gets: AtomicU64,
    physical_bytes_read: AtomicU64,
    m_hydrated: Count,
    m_gets: Count,
    m_bytes: Count,
}

impl HydrateMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, deferred_cols: usize) -> Self {
        Self {
            rows_hydrated: AtomicU64::new(0),
            deferred_columns: AtomicU64::new(u64::try_from(deferred_cols).unwrap_or(u64::MAX)),
            probe_io_targets_fetched: AtomicU64::new(0),
            physical_gets: AtomicU64::new(0),
            physical_bytes_read: AtomicU64::new(0),
            m_hydrated: MetricBuilder::new(metrics).global_counter("rows_hydrated"),
            m_gets: MetricBuilder::new(metrics).global_counter("probe_physical_gets"),
            m_bytes: MetricBuilder::new(metrics).global_counter("probe_physical_bytes_read"),
        }
    }

    fn record(&self, rows: usize, io_targets: u64, gets: u64, bytes: u64) {
        self.rows_hydrated
            .fetch_add(u64::try_from(rows).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.probe_io_targets_fetched
            .fetch_add(io_targets, Ordering::Relaxed);
        self.physical_gets.fetch_add(gets, Ordering::Relaxed);
        self.physical_bytes_read.fetch_add(bytes, Ordering::Relaxed);
        self.m_hydrated.add(rows);
        self.m_gets.add(usize::try_from(gets).unwrap_or(usize::MAX));
        self.m_bytes
            .add(usize::try_from(bytes).unwrap_or(usize::MAX));
    }

    fn snapshot(&self) -> ScandalProbeHydrateTelemetry {
        ScandalProbeHydrateTelemetry {
            rows_hydrated: self.rows_hydrated.load(Ordering::Acquire),
            deferred_columns: self.deferred_columns.load(Ordering::Acquire),
            probe_io_targets_fetched: self.probe_io_targets_fetched.load(Ordering::Acquire),
            physical_gets: self.physical_gets.load(Ordering::Acquire),
            physical_bytes_read: self.physical_bytes_read.load(Ordering::Acquire),
        }
    }
}

/// Phase-2 DataFusion [`ExecutionPlan`] hydrating deferred wide payload columns for the `<= k`
/// winning `(file_id, row_idx)` rows via ScanDAL's [`RandomProbe`] (`Probe::Random`).
#[derive(Debug)]
pub struct ScandalProbeHydrateExec {
    input: Arc<dyn ExecutionPlan>,
    probe_source: Arc<ScandalExec>,
    orig_table_projection: Vec<usize>,
    kept_table_cols: Vec<usize>,
    deferred_table_cols: Vec<usize>,
    file_id_col_idx: usize,
    row_idx_col_idx: usize,
    output_schema: SchemaRef,
    output_ordering: LexOrdering,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<HydrateMetrics>,
}

impl ScandalProbeHydrateExec {
    /// Constructs a new [`ScandalProbeHydrateExec`].
    #[expect(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        probe_source: Arc<ScandalExec>,
        orig_table_projection: Vec<usize>,
        kept_table_cols: Vec<usize>,
        mut deferred_table_cols: Vec<usize>,
        file_id_col_idx: usize,
        row_idx_col_idx: usize,
        output_schema: SchemaRef,
        output_ordering: LexOrdering,
    ) -> Self {
        deferred_table_cols.sort_unstable();
        deferred_table_cols.dedup();
        let eq = EquivalenceProperties::new_with_orderings(
            Arc::clone(&output_schema),
            [output_ordering.clone()],
        );
        let properties = Arc::new(PlanProperties::new(
            eq,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(HydrateMetrics::new(&metrics, deferred_table_cols.len()));
        Self {
            input,
            probe_source,
            orig_table_projection,
            kept_table_cols,
            deferred_table_cols,
            file_id_col_idx,
            row_idx_col_idx,
            output_schema,
            output_ordering,
            properties,
            metrics,
            counters,
        }
    }

    /// Returns a live [`ScandalProbeHydrateTelemetry`] snapshot.
    #[must_use]
    pub fn telemetry(&self) -> ScandalProbeHydrateTelemetry {
        self.counters.snapshot()
    }

    /// Number of deferred wide payload columns hydrated by `Probe::Random`.
    #[must_use]
    pub fn deferred_column_count(&self) -> usize {
        self.deferred_table_cols.len()
    }

    /// Underlying narrow Phase-1 `ScandalExec` -> `TopK` input plan.
    #[must_use]
    pub const fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for ScandalProbeHydrateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalProbeHydrateExec: kept_cols={}, deferred_cols={}, files={}",
            self.kept_table_cols.len(),
            self.deferred_table_cols.len(),
            self.probe_source.storage().num_files()
        )
    }
}

impl ExecutionPlan for ScandalProbeHydrateExec {
    fn name(&self) -> &'static str {
        "ScandalProbeHydrateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "ScandalProbeHydrateExec expects exactly 1 child".to_string(),
            ));
        }
        let child = children.pop().ok_or_else(|| {
            DataFusionError::Internal("ScandalProbeHydrateExec missing child".to_string())
        })?;
        Ok(Arc::new(Self::new(
            child,
            Arc::clone(&self.probe_source),
            self.orig_table_projection.clone(),
            self.kept_table_cols.clone(),
            self.deferred_table_cols.clone(),
            self.file_id_col_idx,
            self.row_idx_col_idx,
            Arc::clone(&self.output_schema),
            self.output_ordering.clone(),
        )))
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
        Ok(Arc::new(Self::new(
            Arc::clone(&self.input),
            Arc::clone(&self.probe_source),
            self.orig_table_projection.clone(),
            self.kept_table_cols.clone(),
            self.deferred_table_cols.clone(),
            self.file_id_col_idx,
            self.row_idx_col_idx,
            Arc::clone(&self.output_schema),
            self.output_ordering.clone(),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ScandalProbeHydrateExec only supports partition 0, got {partition}"
            )));
        }
        let input_stream = self.input.execute(0, context)?;
        let probe_source = Arc::clone(&self.probe_source);
        let orig_table_projection = self.orig_table_projection.clone();
        let kept_table_cols = self.kept_table_cols.clone();
        let deferred_table_cols = self.deferred_table_cols.clone();
        let file_id_col_idx = self.file_id_col_idx;
        let row_idx_col_idx = self.row_idx_col_idx;
        let out_schema = Arc::clone(&self.output_schema);
        let counters = Arc::clone(&self.counters);
        let baseline = BaselineMetrics::new(&self.metrics, 0);

        let fut = async move {
            let narrow_schema = input_stream.schema();
            let batches: Vec<RecordBatch> = input_stream.try_collect().await?;
            let non_empty: Vec<RecordBatch> =
                batches.into_iter().filter(|b| b.num_rows() > 0).collect();
            if non_empty.is_empty() {
                baseline.done();
                return Ok(None);
            }
            let narrow = if non_empty.len() == 1 {
                non_empty
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| RecordBatch::new_empty(narrow_schema))
            } else {
                concat_batches(&narrow_schema, &non_empty)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
            };
            let num_rows = narrow.num_rows();
            if num_rows == 0 {
                baseline.done();
                return Ok(None);
            }

            let file_ids = narrow
                .column(file_id_col_idx)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Expected UInt32 __scandal_file_id column in Phase 1 output".to_string(),
                    )
                })?;
            let row_idxs = narrow
                .column(row_idx_col_idx)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Expected UInt64 __scandal_row_idx column in Phase 1 output".to_string(),
                    )
                })?;

            let mut addrs = Vec::with_capacity(num_rows);
            for r in 0..num_rows {
                addrs.push(RowAddress::new(file_ids.value(r), row_idxs.value(r)));
            }

            let hydrated = hydrate_deferred_columns_via_random_probe(
                &probe_source,
                &deferred_table_cols,
                addrs,
                &counters,
            )
            .await?;

            if hydrated.num_rows() != num_rows {
                return Err(DataFusionError::Internal(format!(
                    "ScandalProbeHydrateExec row mismatch: expected {num_rows} rows, Probe::Random hydrated {}",
                    hydrated.num_rows()
                )));
            }

            let mut kept_pos_map: FxHashMap<usize, usize> = FxHashMap::default();
            for (slot, &tbl_col) in kept_table_cols.iter().enumerate() {
                kept_pos_map.insert(tbl_col, slot);
            }
            let mut deferred_pos_map: FxHashMap<usize, usize> = FxHashMap::default();
            for (slot, &tbl_col) in deferred_table_cols.iter().enumerate() {
                deferred_pos_map.insert(tbl_col, slot);
            }

            let mut out_cols: Vec<ArrowArrayRef> = Vec::with_capacity(orig_table_projection.len());
            for (out_slot, &tbl_col) in orig_table_projection.iter().enumerate() {
                let target_field = out_schema.field(out_slot);
                let src_arr = if let Some(&k_slot) = kept_pos_map.get(&tbl_col) {
                    Arc::clone(narrow.column(k_slot))
                } else if let Some(&d_slot) = deferred_pos_map.get(&tbl_col) {
                    Arc::clone(hydrated.column(d_slot))
                } else {
                    return Err(DataFusionError::Internal(format!(
                        "Missing table column {tbl_col} in ScandalProbeHydrateExec"
                    )));
                };
                let aligned = if src_arr.data_type() == target_field.data_type() {
                    src_arr
                } else {
                    arrow_cast::cast(src_arr.as_ref(), target_field.data_type())
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
                };
                out_cols.push(aligned);
            }

            let final_batch = RecordBatch::try_new(Arc::clone(&out_schema), out_cols)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            baseline.output_rows().add(final_batch.num_rows());
            baseline.done();
            Ok::<Option<RecordBatch>, DataFusionError>(Some(final_batch))
        };

        let stream = futures::stream::once(fut).try_filter_map(|opt| async move { Ok(opt) });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            stream,
        )))
    }
}

async fn hydrate_deferred_columns_via_random_probe(
    probe_source: &ScandalExec,
    deferred_table_cols: &[usize],
    addrs: Vec<RowAddress>,
    counters: &HydrateMetrics,
) -> DFResult<RecordBatch> {
    let num_requests = addrs.len();
    let mut deferred_fields = Vec::with_capacity(deferred_table_cols.len());
    for &tbl_idx in deferred_table_cols {
        let f = probe_source
            .table_schema()
            .fields()
            .get(tbl_idx)
            .ok_or_else(|| {
                DataFusionError::Internal(format!("Deferred table column {tbl_idx} out of bounds"))
            })?;
        deferred_fields.push(Arc::clone(f));
    }
    let deferred_schema = Arc::new(Schema::new_with_metadata(
        deferred_fields,
        probe_source.table_schema().metadata().clone(),
    ));

    // Subset storage + metadata strictly to the distinct file_ids touched by `addrs`.
    let mut touched_orig_files: Vec<usize> = addrs.iter().map(|a| a.file_idx as usize).collect();
    touched_orig_files.sort_unstable();
    touched_orig_files.dedup();
    let mut orig_to_compact: FxHashMap<usize, u32> = FxHashMap::default();
    for (compact_idx, &orig_idx) in touched_orig_files.iter().enumerate() {
        orig_to_compact.insert(orig_idx, u32::try_from(compact_idx).unwrap_or(0));
    }
    let remapped_addrs: Vec<RowAddress> = addrs
        .iter()
        .map(|a| RowAddress::new(orig_to_compact[&(a.file_idx as usize)], a.local_row))
        .collect();

    let sub_storage = match probe_source.storage() {
        crate::provider::ScandalStorage::LocalFiles { files } => {
            let sub: Vec<_> = touched_orig_files
                .iter()
                .filter_map(|&idx| files.get(idx).cloned())
                .collect();
            crate::provider::ScandalStorage::LocalFiles { files: Arc::from(sub) }
        }
        crate::provider::ScandalStorage::ObjectStore { store, objects } => {
            let sub: Vec<_> = touched_orig_files
                .iter()
                .filter_map(|&idx| objects.get(idx).cloned())
                .collect();
            crate::provider::ScandalStorage::ObjectStore {
                store: Arc::clone(store),
                objects: Arc::from(sub),
            }
        }
        crate::provider::ScandalStorage::Mixed { store, partitions } => {
            let sub: Vec<_> = touched_orig_files
                .iter()
                .filter_map(|&idx| partitions.get(idx).cloned())
                .collect();
            crate::provider::ScandalStorage::Mixed {
                store: Arc::clone(store),
                partitions: Arc::from(sub),
            }
        }
    };

    // Use a dedicated `IoScheduler` + `SharedIoPump` with tight `point_probe()` coalescing so
    // `Probe::Random` reads strictly the touched chunks/pages and records exact hydration I/O metrics.
    let coalesce = probe_source
        .config()
        .coalesce
        .unwrap_or_else(CoalesceConfig::point_probe);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let (io_driver, obj_specs) =
        register_storage_objects(&sub_storage, &scheduler, Some(coalesce))
            .map_err(vortex_to_df_err)?;
    let io_driver_sync = Arc::clone(&io_driver);
    let pump = SharedIoPump::new(Arc::clone(&scheduler), io_driver);

    let fmt = probe_source.format();
    let sess = probe_source.vortex_session().clone();
    let cached_files = probe_source.cached_metadata().cloned();
    let proj_mask =
        ColMask::from_indices(deferred_table_cols.iter().copied().map(FieldId).collect());

    let open_futs =
        obj_specs
            .into_iter()
            .enumerate()
            .map(|(compact_idx, (obj_id, file_len, obj_ident))| {
                let orig_file_idx = touched_orig_files[compact_idx];
                let sched = Arc::clone(&scheduler);
                let pmp = Arc::clone(&pump);
                let s = sess.clone();
                let cached_item = cached_files
                    .as_ref()
                    .and_then(|arr| arr.get(orig_file_idx).cloned());
                let pmask = proj_mask.clone();
                async move {
                    match fmt {
                        ScandalFormat::Parquet => {
                            let builder = ParquetPlanBuilder::new(s.clone(), obj_id)
                                .with_object_identity(obj_ident)
                                .with_file_len(file_len.unwrap_or(0))
                                .with_target_morsel_rows(Some(1));
                            if let Some(CachedFileMetadata::Parquet {
                                metadata,
                                schema_map,
                            }) = cached_item
                            {
                                builder
                                    .build_with_schema_map(metadata, schema_map)
                                    .map_err(vortex_to_df_err)
                            } else {
                                let scope = sched.scope();
                                let mut io_sess = sched.session(&scope);
                                let mut io_cx = IoCx::new(&sched, &mut io_sess, Some(&scope));
                                drive_with_pump(
                                    builder.open_pruned(
                                        file_len.unwrap_or(0),
                                        &ColMask::all(),
                                        &[],
                                        &mut io_cx,
                                    ),
                                    &pmp,
                                )
                                .await
                                .map_err(vortex_to_df_err)
                            }
                        }
                        ScandalFormat::Vortex => {
                            if let Some(CachedFileMetadata::Vortex {
                                footer,
                                zone_segments,
                                decoded_zone_stats,
                                ..
                            }) = cached_item
                            {
                                let registry = VortexLowererRegistry::with_builtins();
                                let shared_state = Arc::new(
                                    VortexSharedState::with_preloaded_segments(
                                        (*zone_segments).clone(),
                                    )
                                    .with_zone_stats_cache(Arc::clone(&decoded_zone_stats))
                                    .with_defer_canonical(true),
                                );
                                let segments: Arc<dyn SegmentSource> =
                                    Arc::new(UnreachableVortexSegSource);
                                let field_masks = pmask.to_field_masks(footer.dtype());
                                let scan_q = Arc::new(scandal::plan::ScanQuery::from_field_masks(
                                    field_masks,
                                ));
                                let cx = VortexLowerCx::new(
                                    &registry,
                                    segments,
                                    Arc::clone(footer.segment_map()),
                                    &s,
                                    obj_id,
                                    Arc::new(AtomicU64::new(1)),
                                )
                                .with_object_identity(Some(obj_ident))
                                .with_window_and_state(None, shared_state)
                                .with_skip_zone_evidence(true)
                                .with_uses_zone_aggregates(false)
                                .with_scan_query(Some(scan_q));
                                registry
                                    .lower(footer.layout(), &cx)
                                    .map_err(vortex_to_df_err)
                            } else {
                                let scope = sched.scope();
                                let mut io_sess = sched.session(&scope);
                                let mut io_cx = IoCx::new(&sched, &mut io_sess, Some(&scope));
                                let builder = VortexPlanBuilder::new(s.clone(), obj_id)
                                    .with_object_identity(obj_ident);
                                let (_, plan) = drive_with_pump(
                                    builder.open_sans_io(file_len, &mut io_cx),
                                    &pmp,
                                )
                                .await
                                .map_err(vortex_to_df_err)?;
                                Ok(plan)
                            }
                        }
                        other => Err(DataFusionError::Internal(format!(
                            "Unsupported ScandalFormat {other:?} in ScandalProbeHydrateExec"
                        ))),
                    }
                }
            });
    let file_plans = try_join_all(open_futs).await?;

    let has_variant_col = deferred_schema.fields().iter().any(|f| {
        matches!(
            f.extension_type_name(),
            Some("arrow.parquet.variant" | "parquet.variant")
        )
    });
    if has_variant_col && file_plans.len() >= 4 && io_driver_sync.is_synchronous() {
        let mut by_file: Vec<Vec<(usize, u64)>> = vec![Vec::new(); file_plans.len()];
        for (out_idx, addr) in remapped_addrs.iter().enumerate() {
            if let Some(bucket) = by_file.get_mut(addr.file_idx as usize) {
                bucket.push((out_idx, addr.local_row));
            }
        }
        let n_files = file_plans.len();
        let n_workers = n_files.min(16);
        let chunk_sz = n_files.div_ceil(n_workers);
        let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
        type PartialHydrateResult = DFResult<(Vec<usize>, RecordBatch)>;
        let partial_batches: parking_lot::Mutex<Vec<PartialHydrateResult>> =
            parking_lot::Mutex::new(Vec::with_capacity(n_files));
        let file_plans_ref = &file_plans;
        let by_file_ref = &by_file;
        let proj_mask_ref = &proj_mask;
        let io_drv_ref = &io_driver_sync;
        let sched_ref = &scheduler;
        let sess_ref = &sess;
        let def_schema_ref = &deferred_schema;
        let export_opts_ref = &export_opts;

        std::thread::scope(|scope| {
            for start_f in (0..n_files).step_by(chunk_sz) {
                let end_f = (start_f + chunk_sz).min(n_files);
                let out_mtx = &partial_batches;
                scope.spawn(move || {
                    let mut worker_ctx = sess_ref.create_execution_ctx();
                    for fi in start_f..end_f {
                        let reqs = &by_file_ref[fi];
                        if reqs.is_empty() {
                            continue;
                        }
                        let local_addrs: Vec<RowAddress> = reqs
                            .iter()
                            .map(|&(_, ridx)| RowAddress {
                                file_idx: 0,
                                local_row: ridx,
                            })
                            .collect();
                        let out_positions: Vec<usize> = reqs.iter().map(|&(pos, _)| pos).collect();
                        let cache = Arc::new(S3FifoCache::<ReadTarget, BufferHandle>::new(0, 0));
                        let mut p: RandomProbe = Probe::open_files_with_cache(
                            vec![Arc::clone(&file_plans_ref[fi])],
                            proj_mask_ref.clone(),
                            None,
                            Arc::clone(sched_ref),
                            cache,
                        )
                        .with_session(sess_ref.clone())
                        .with_sync_io_driver(Arc::clone(io_drv_ref));
                        let res: DFResult<(Vec<usize>, RecordBatch)> = (|| {
                            p.push_wave(ProbeWave::from_row_ids(local_addrs))
                                .map_err(vortex_to_df_err)?;
                            p.finish();
                            let pb = loop {
                                match p.step().map_err(vortex_to_df_err)? {
                                    PointProbeProgress::Batch(b) => break b,
                                    PointProbeProgress::Yield => continue,
                                    PointProbeProgress::Blocked(_) => {
                                        let done = io_drv_ref.drive_sync(sched_ref, 4096);
                                        if done == 0 {
                                            std::thread::yield_now();
                                        }
                                    }
                                    PointProbeProgress::Done | PointProbeProgress::NeedWave => {
                                        return Err(DataFusionError::Internal(
                                            "sparse parallel probe finished without batch"
                                                .to_string(),
                                        ));
                                    }
                                }
                            };
                            let raw_rb = export_probe_batch_to_record_batch(
                                pb.batch,
                                def_schema_ref,
                                export_opts_ref,
                                &mut worker_ctx,
                            )?;
                            Ok((out_positions, raw_rb))
                        })();
                        out_mtx.lock().push(res);
                    }
                });
            }
        });

        let mut gathered_batches = Vec::with_capacity(n_files);
        let mut gathered_positions: Vec<usize> = Vec::with_capacity(num_requests);
        for item in partial_batches.into_inner() {
            let (positions, rb) = item?;
            gathered_positions.extend(positions);
            gathered_batches.push(rb);
        }
        let first_schema = gathered_batches
            .first()
            .map(RecordBatch::schema)
            .unwrap_or_else(|| Arc::clone(&deferred_schema));
        let combined = concat_batches(&first_schema, &gathered_batches)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let mut inv = vec![0u32; num_requests];
        for (cur_idx, &orig_pos) in gathered_positions.iter().enumerate() {
            if let Some(slot) = inv.get_mut(orig_pos) {
                *slot = u32::try_from(cur_idx).unwrap_or(0);
            }
        }
        let take_idx = arrow_array::UInt32Array::from(inv);
        let ordered_cols: Vec<arrow_array::ArrayRef> = combined
            .columns()
            .iter()
            .map(|c| arrow_select::take::take(c.as_ref(), &take_idx, None))
            .collect::<Result<_, _>>()
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let ordered_rb = RecordBatch::try_new(combined.schema(), ordered_cols)?;
        let identity_perm: Vec<usize> = (0..deferred_table_cols.len()).collect();
        return reconcile_batch(ordered_rb, &deferred_schema, &identity_perm, true);
    }

    let pre_open_metrics = pump.metrics();
    let cache = Arc::new(S3FifoCache::<ReadTarget, BufferHandle>::new(0, 0));
    let mut probe: RandomProbe =
        Probe::open_files_with_cache(file_plans, proj_mask, None, Arc::clone(&scheduler), cache)
            .with_session(sess.clone());
    if io_driver_sync.is_synchronous() {
        probe = probe.with_sync_io_driver(Arc::clone(&io_driver_sync));
    }

    probe
        .push_wave(ProbeWave::from_row_ids(remapped_addrs))
        .map_err(vortex_to_df_err)?;
    probe.finish();

    let probe_batch: ProbeBatch = poll_fn(|cx| {
        loop {
            match probe.step() {
                Ok(PointProbeProgress::Batch(b)) => return Poll::Ready(Ok(b)),
                Ok(PointProbeProgress::Yield) => continue,
                Ok(PointProbeProgress::Blocked(waiter)) => {
                    if io_driver_sync.is_synchronous() {
                        let done = io_driver_sync.drive_sync(&scheduler, 4096);
                        if done > 0 {
                            continue;
                        }
                    }
                    pump.kick();
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return Poll::Pending;
                }
                Ok(PointProbeProgress::Done | PointProbeProgress::NeedWave) => {
                    return Poll::Ready(Err(DataFusionError::Internal(
                        "Probe::Random finished without emitting ProbeBatch".to_string(),
                    )));
                }
                Err(e) => return Poll::Ready(Err(vortex_to_df_err(e))),
            }
        }
    })
    .await?;

    let post_metrics = pump.metrics();
    let probe_stats = probe.stats();
    counters.record(
        num_requests,
        probe_stats.io_targets_fetched,
        post_metrics
            .physical_gets
            .saturating_sub(pre_open_metrics.physical_gets),
        post_metrics
            .bytes_read
            .saturating_sub(pre_open_metrics.bytes_read),
    );

    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let has_variant_col = deferred_schema.fields().iter().any(|f| {
        matches!(
            f.extension_type_name(),
            Some("arrow.parquet.variant" | "parquet.variant")
        )
    });
    let raw_rb = if has_variant_col && num_requests >= 4 {
        let batch_arr = probe_batch.batch;
        let n_workers = num_requests.min(16);
        let chunk_sz = num_requests.div_ceil(n_workers);
        let ranges: Vec<std::ops::Range<usize>> = (0..num_requests)
            .step_by(chunk_sz)
            .map(|start| start..(start + chunk_sz).min(num_requests))
            .collect();
        let results: parking_lot::Mutex<Vec<Option<DFResult<RecordBatch>>>> =
            parking_lot::Mutex::new((0..ranges.len()).map(|_| None).collect());
        std::thread::scope(|scope| {
            for (slot_idx, range) in ranges.iter().cloned().enumerate() {
                let s_clone = sess.clone();
                let schema_clone = Arc::clone(&deferred_schema);
                let opts_clone = export_opts.clone();
                let arr_clone = batch_arr.clone();
                let res_ref = &results;
                scope.spawn(move || {
                    let out = (|| -> DFResult<RecordBatch> {
                        let sliced = arr_clone.slice(range).map_err(vortex_to_df_err)?;
                        let mut local_ctx = s_clone.create_execution_ctx();
                        export_probe_batch_to_record_batch(
                            sliced,
                            &schema_clone,
                            &opts_clone,
                            &mut local_ctx,
                        )
                    })();
                    res_ref.lock()[slot_idx] = Some(out);
                });
            }
        });
        let mut parts = Vec::with_capacity(ranges.len());
        for slot in results.into_inner() {
            if let Some(res) = slot {
                parts.push(res?);
            }
        }
        if parts.len() == 1 {
            parts.into_iter().next().unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(&deferred_schema)))
        } else {
            let schema_for_concat = parts[0].schema();
            concat_batches(&schema_for_concat, &parts)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
        }
    } else {
        let mut exec_ctx = sess.create_execution_ctx();
        export_probe_batch_to_record_batch(
            probe_batch.batch,
            &deferred_schema,
            &export_opts,
            &mut exec_ctx,
        )?
    };
    let identity_perm: Vec<usize> = (0..deferred_table_cols.len()).collect();
    reconcile_batch(raw_rb, &deferred_schema, &identity_perm, true)
}

#[derive(Clone)]
enum FilterChainStep {
    Filter(Arc<FilterExec>),
    PassthroughUnary(Arc<dyn ExecutionPlan>),
}

fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

fn downcast_arc<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<T>> {
    if (plan.as_ref() as &dyn Any).is::<T>() {
        let any_arc: Arc<dyn Any + Send + Sync> = Arc::clone(plan) as Arc<dyn Any + Send + Sync>;
        Arc::downcast::<T>(any_arc).ok()
    } else {
        None
    }
}

fn peel_transparent(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    while matches!(cur.name(), "CooperativeExec" | "BufferExec") && cur.children().len() == 1 {
        let next = Arc::clone(cur.children()[0]);
        cur = next;
    }
    cur
}

fn combine_fetch(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn try_rewrite_topk_probe(
    node: &Arc<dyn ExecutionPlan>,
    max_fetch: usize,
    min_payload_cols: usize,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let (outer_proj_opt, sort_arc, eff_fetch) =
        if let Some(spm) = downcast_plan::<SortPreservingMergeExec>(node) {
            let mid = peel_transparent(spm.input());
            if let Some(sort) = downcast_arc::<SortExec>(&mid) {
                let f = combine_fetch(spm.fetch(), sort.fetch());
                (None, sort, f)
            } else if let Some(proj) = downcast_arc::<ProjectionExec>(&mid) {
                let inner = peel_transparent(proj.input());
                let Some(sort) = downcast_arc::<SortExec>(&inner) else {
                    return Ok(None);
                };
                let f = combine_fetch(spm.fetch(), sort.fetch());
                (Some(proj), sort, f)
            } else {
                return Ok(None);
            }
        } else if let Some(sort) = downcast_arc::<SortExec>(node) {
            if sort.preserve_partitioning()
                && sort.input().properties().partitioning.partition_count() > 1
            {
                return Ok(None);
            }
            let f = sort.fetch();
            (None, sort, f)
        } else {
            return Ok(None);
        };
    let sort_exec = sort_arc.as_ref();

    let Some(k) = eff_fetch else {
        return Ok(None);
    };
    if k == 0 || k > max_fetch {
        return Ok(None);
    }

    // Optional simple column+literal `ProjectionExec` directly below `SortExec` (e.g. adding
    // constant score columns like `2 AS text_score` in Q05/Q08). Lift it above hydration.
    let (inner_proj_opt, sort_input_below_proj, effective_sort_exprs): (
        Option<Arc<ProjectionExec>>,
        Arc<dyn ExecutionPlan>,
        Vec<PhysicalSortExpr>,
    ) = if let Some(inner_proj) = downcast_arc::<ProjectionExec>(&peel_transparent(sort_exec.input())) {
        // Verify every expression in `inner_proj` is either a `Column` or a `Literal`.
        let mut proj_map: Vec<Option<usize>> = Vec::with_capacity(inner_proj.expr().len());
        let mut all_simple = true;
        for pe in inner_proj.expr() {
            if let Some(c) = (pe.expr.as_ref() as &dyn Any).downcast_ref::<Column>() {
                proj_map.push(Some(c.index()));
            } else if (pe.expr.as_ref() as &dyn Any).downcast_ref::<Literal>().is_some() {
                proj_map.push(None);
            } else {
                all_simple = false;
                break;
            }
        }
        if !all_simple {
            return Ok(None);
        }
        let mut mapped_sorts = Vec::with_capacity(sort_exec.expr().len());
        for se in sort_exec.expr().iter() {
            if let Some(c) = (se.expr.as_ref() as &dyn Any).downcast_ref::<Column>() {
                match proj_map.get(c.index()).copied().flatten() {
                    Some(src_idx) => {
                        let src_name = inner_proj.input().schema().field(src_idx).name().clone();
                        mapped_sorts.push(PhysicalSortExpr {
                            expr: Arc::new(Column::new(&src_name, src_idx)),
                            options: se.options,
                        });
                    }
                    None => {
                        // Constant literal sort key has no effect on ordering; skip it.
                    }
                }
            } else if (se.expr.as_ref() as &dyn Any).downcast_ref::<Literal>().is_some() {
                // Constant literal sort key; skip.
            } else {
                return Ok(None);
            }
        }
        if mapped_sorts.is_empty() {
            return Ok(None);
        }
        let below = Arc::clone(inner_proj.input());
        (Some(inner_proj), below, mapped_sorts)
    } else {
        (
            None,
            Arc::clone(sort_exec.input()),
            sort_exec.expr().iter().cloned().collect(),
        )
    };

    let Some((scandal, filter_steps)) = extract_filter_chain_to_scandal(&sort_input_below_proj) else {
        return Ok(None);
    };

    if scandal.has_row_address()
        || scandal.order_mode() != OrderMode::Unordered
        || scandal.is_lazy_files()
        || scandal.has_deletes()
        || scandal.has_file_row_ranges() || scandal.exact_row_index().is_some()
        || scandal.nested_field_masks().is_some()
        || scandal.projected_expr().is_some()
        || scandal.limit().is_some()
        || scandal.storage().num_files() == 0
        || !matches!(
            scandal.format(),
            ScandalFormat::Vortex | ScandalFormat::Parquet
        )
    {
        return Ok(None);
    }

    let orig_proj = scandal.projection().to_vec();
    if orig_proj.is_empty() {
        return Ok(None);
    }

    // Collect every projected slot required in Phase 1:
    // 1. All columns referenced by `SortExec` sort expressions.
    // 2. All columns referenced by intermediate `FilterExec` predicates.
    // 3. All columns referenced by `ScandalExec::dynamic_filters()`.
    // Map intermediate slots through any `FilterExec` projections down to `orig_proj` slots.
    let map_slot_below_steps = |mut slot: usize, up_to_step: usize| -> Option<usize> {
        for step in filter_steps[..up_to_step].iter().rev() {
            if let FilterChainStep::Filter(f) = step
                && let Some(p) = f.projection()
            {
                slot = *p.get(slot)?;
            }
        }
        Some(slot)
    };

    let mut needed_slots: Vec<usize> = Vec::new();
    for se in &effective_sort_exprs {
        for col in collect_columns(&se.expr) {
            let Some(scan_slot) = map_slot_below_steps(col.index(), filter_steps.len()) else {
                return Ok(None);
            };
            needed_slots.push(scan_slot);
        }
    }
    for (s_idx, step) in filter_steps.iter().enumerate() {
        if let FilterChainStep::Filter(f) = step {
            for col in collect_columns(f.predicate()) {
                let Some(scan_slot) = map_slot_below_steps(col.index(), s_idx) else {
                    return Ok(None);
                };
                needed_slots.push(scan_slot);
            }
        }
    }
    let dyn_tbl_ids = extract_dynamic_field_ids(
        scandal.dynamic_filters(),
        &orig_proj,
        scandal.table_schema().as_ref(),
    );

    let mut kept_table_cols: Vec<usize> = Vec::new();
    for slot in needed_slots {
        let Some(&tbl_col) = orig_proj.get(slot) else {
            return Ok(None);
        };
        if !kept_table_cols.contains(&tbl_col) {
            kept_table_cols.push(tbl_col);
        }
    }
    for fid in dyn_tbl_ids {
        if !kept_table_cols.contains(&fid.0) {
            kept_table_cols.push(fid.0);
        }
    }

    let mut deferred_table_cols: Vec<usize> = Vec::new();
    for &tbl_col in &orig_proj {
        if !kept_table_cols.contains(&tbl_col) && !deferred_table_cols.contains(&tbl_col) {
            deferred_table_cols.push(tbl_col);
        }
    }
    deferred_table_cols.sort_unstable();

    let deferred_has_heavy_col = deferred_table_cols.iter().any(|&tbl_col| {
        scandal
            .table_schema()
            .fields()
            .get(tbl_col)
            .is_some_and(|f| {
                matches!(
                    f.data_type(),
                    DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_)
                )
            })
    });
    let has_text_search_filter = scandal
        .pushed_predicates()
        .iter()
        .any(|p| expr_has_text_search(p.expr()));
    if deferred_table_cols.len() < min_payload_cols
        && !deferred_has_heavy_col
        && !(has_text_search_filter && !deferred_table_cols.is_empty())
    {
        return Ok(None);
    }

    // Map original `scandal` output slot `0..orig_proj.len()` -> narrow `0..kept_table_cols.len()`
    // for every kept column.
    let mut old_slot_to_narrow: FxHashMap<usize, usize> = FxHashMap::default();
    for (old_slot, &tbl_col) in orig_proj.iter().enumerate() {
        if let Some(narrow_pos) = kept_table_cols.iter().position(|&c| c == tbl_col) {
            old_slot_to_narrow.insert(old_slot, narrow_pos);
        }
    }

    let mut narrow_scandal =
        scandal.clone_with_projection_and_row_address(kept_table_cols.clone(), true)?;

    // Attach best-first Top-K zone ordering onto Phase 1's narrow scan whenever the leading sort
    // key is a simple column of a min/max-orderable type AND cached zone bounds show non-trivial
    // inter-zone separation (preserving multi-partition parallel Phase-1 scan on unsorted data!).
    let primary_sort = &effective_sort_exprs[0];
    if narrow_scandal.zone_sort_order().is_none()
        && let Some(lead_col_expr) =
            (primary_sort.expr.as_ref() as &dyn Any).downcast_ref::<Column>()
        && let Some(&lead_tbl_idx) = orig_proj.get(lead_col_expr.index())
        && let Some(lead_field) = scandal.table_schema().fields().get(lead_tbl_idx)
        && supports_zone_order_type(lead_field.data_type())
    {
        if crate::rules::sort_elim::has_beneficial_topk_zone_separation(
            &narrow_scandal,
            FieldId(lead_tbl_idx),
            primary_sort.options,
        ) {
            narrow_scandal = narrow_scandal.clone_with_zone_sort_and_partitions(
                FieldId(lead_tbl_idx),
                primary_sort.options,
                1,
            );
        }
    }

    let narrow_schema = narrow_scandal.schema();
    let mut narrow_plan: Arc<dyn ExecutionPlan> = Arc::new(narrow_scandal);

    for step in &filter_steps {
        narrow_plan = match step {
            FilterChainStep::Filter(f) => {
                let Some(remapped_pred) =
                    remap_expr_slots(f.predicate(), &old_slot_to_narrow, narrow_schema.as_ref())
                else {
                    return Ok(None);
                };
                Arc::new(FilterExec::try_new(remapped_pred, narrow_plan)?)
            }
            FilterChainStep::PassthroughUnary(unary) => Arc::clone(unary).replace_children(
                vec![narrow_plan],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?,
        };
    }

    if narrow_plan.properties().partitioning.partition_count() > 1 {
        narrow_plan = Arc::new(CoalescePartitionsExec::new(narrow_plan));
    }

    let mut remapped_sort_exprs = Vec::with_capacity(effective_sort_exprs.len());
    for se in &effective_sort_exprs {
        let Some(new_expr) =
            remap_expr_slots(&se.expr, &old_slot_to_narrow, narrow_schema.as_ref())
        else {
            return Ok(None);
        };
        remapped_sort_exprs.push(PhysicalSortExpr {
            expr: new_expr,
            options: se.options,
        });
    }
    let Some(narrow_ordering) = LexOrdering::new(remapped_sort_exprs) else {
        return Ok(None);
    };

    let narrow_topk: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(narrow_ordering, narrow_plan)
            .with_fetch(Some(k))
            .with_preserve_partitioning(false),
    );

    let file_id_col_idx = kept_table_cols.len();
    let row_idx_col_idx = kept_table_cols.len() + 1;
    let clean_probe_source = Arc::new(scandal.clone_clean_for_probe());

    let Some(hydrate_ordering) = LexOrdering::new(effective_sort_exprs) else {
        return Ok(None);
    };
    let mut result: Arc<dyn ExecutionPlan> = Arc::new(ScandalProbeHydrateExec::new(
        narrow_topk,
        clean_probe_source,
        orig_proj,
        kept_table_cols,
        deferred_table_cols,
        file_id_col_idx,
        row_idx_col_idx,
        scandal.schema(),
        hydrate_ordering,
    ));

    if let Some(inner_proj) = inner_proj_opt {
        result = Arc::new(ProjectionExec::try_new(inner_proj.expr().to_vec(), result)?);
    }
    if let Some(outer_proj) = outer_proj_opt {
        result = Arc::new(ProjectionExec::try_new(outer_proj.expr().to_vec(), result)?);
    }
    Ok(Some(result))
}

fn extract_filter_chain_to_scandal(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, Vec<FilterChainStep>)> {
    let mut cur = Arc::clone(plan);
    let mut steps_top_down = Vec::new();
    loop {
        cur = peel_transparent(&cur);
        if let Some(scandal) = downcast_arc::<ScandalExec>(&cur) {
            steps_top_down.reverse();
            return Some((scandal, steps_top_down));
        }
        if let Some(filter) = downcast_arc::<FilterExec>(&cur) {
            if filter.projection().is_some() {
                // Only simple projections without index reordering are skipped; projected filters
                // change output arity before hydration, so bail out cleanly when FilterExec projects.
                return None;
            }
            let input = Arc::clone(filter.input());
            steps_top_down.push(FilterChainStep::Filter(filter));
            cur = input;
            continue;
        }
        if cur.name() == "CoalesceBatchesExec" && cur.children().len() == 1 {
            let next = Arc::clone(cur.children()[0]);
            steps_top_down.push(FilterChainStep::PassthroughUnary(cur));
            cur = next;
            continue;
        }
        if downcast_plan::<CoalescePartitionsExec>(&cur).is_some() && cur.children().len() == 1 {
            let next = Arc::clone(cur.children()[0]);
            cur = next;
            continue;
        }
        if let Some(rep) = downcast_plan::<RepartitionExec>(&cur) {
            if matches!(rep.partitioning(), Partitioning::Hash(_, _)) {
                return None;
            }
            cur = Arc::clone(rep.input());
            continue;
        }
        return None;
    }
}

fn remap_expr_slots(
    expr: &Arc<dyn PhysicalExpr>,
    slot_map: &FxHashMap<usize, usize>,
    target_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut ok = true;
    let transformed = Arc::clone(expr)
        .transform_down(|node| {
            if let Some(col) = (node.as_ref() as &dyn Any).downcast_ref::<Column>() {
                let Some(&new_idx) = slot_map.get(&col.index()) else {
                    ok = false;
                    return Ok(Transformed::no(node));
                };
                let Some(field) = target_schema.fields().get(new_idx) else {
                    ok = false;
                    return Ok(Transformed::no(node));
                };
                return Ok(Transformed::yes(
                    Arc::new(Column::new(field.name(), new_idx)) as Arc<dyn PhysicalExpr>,
                ));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    ok.then_some(transformed.data)
}

const fn supports_zone_order_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Utf8
            | DataType::Utf8View
    )
}

// --- Zero-I/O virtual `(file_id, row_idx)` `Plan` wrappers for Phase-1 scans ---

pub(crate) fn extend_dtype_with_row_address(dtype: &DType) -> DType {
    let DType::Struct(sf, nullability) = dtype else {
        return dtype.clone();
    };
    let mut names: Vec<FieldName> = sf.names().iter().cloned().collect();
    let mut types: Vec<DType> = sf.fields().collect();
    names.push(FieldName::from(ROW_ADDR_FILE_ID_COL));
    types.push(DType::Primitive(PType::U32, Nullability::NonNullable));
    names.push(FieldName::from(ROW_ADDR_ROW_IDX_COL));
    types.push(DType::Primitive(PType::U64, Nullability::NonNullable));
    DType::Struct(
        StructFields::new(FieldNames::from(names), types),
        *nullability,
    )
}

pub(crate) fn wrap_file_plan_with_row_address(
    plan: Arc<Plan>,
    file_id: u32,
) -> VortexResult<Arc<Plan>> {
    wrap_plan_at_offset(plan, file_id, 0)
}

pub(crate) fn wrap_plan_at_offset(plan: Arc<Plan>, file_id: u32, base_row: u64) -> VortexResult<Arc<Plan>> {
    match plan.as_ref() {
        Plan::Concat {
            row_count,
            dtype,
            children,
        } => {
            let mut cursor = base_row;
            let mut wrapped = Vec::with_capacity(children.len());
            for child in children {
                let c_rows = child.row_count();
                wrapped.push(wrap_plan_at_offset(Arc::clone(child), file_id, cursor)?);
                cursor = cursor.saturating_add(c_rows);
            }
            Ok(Arc::new(Plan::Concat {
                row_count: *row_count,
                dtype: extend_dtype_with_row_address(dtype),
                children: wrapped,
            }))
        }
        Plan::Sequence(seq) => {
            let ext_dtype = extend_dtype_with_row_address(seq.dtype());
            Ok(Arc::new(Plan::Sequence(Arc::new(RowAddressSequence {
                inner: Arc::clone(seq),
                extended_dtype: ext_dtype,
                file_id,
                base_row,
            }))))
        }
        Plan::Indexed { data, evidence } => Ok(Arc::new(Plan::Indexed {
            data: wrap_plan_at_offset(Arc::clone(data), file_id, base_row)?,
            evidence: Arc::clone(evidence),
        })),
        Plan::Deleted { data, deletes } => Ok(Arc::new(Plan::Deleted {
            data: wrap_plan_at_offset(Arc::clone(data), file_id, base_row)?,
            deletes: Arc::clone(deletes),
        })),
        Plan::Struct { row_count, fields } => {
            let base_nfields = fields
                .dtype()
                .as_struct_fields_opt()
                .map_or(0, StructFields::nfields);
            let ext_dtype = extend_dtype_with_row_address(fields.dtype());
            Ok(Arc::new(Plan::Struct {
                row_count: *row_count,
                fields: Arc::new(RowAddressFieldTable {
                    inner: Arc::clone(fields),
                    extended_dtype: ext_dtype,
                    base_nfields,
                    file_id,
                    base_row,
                    row_count: *row_count,
                }),
            }))
        }
        Plan::Lazy(lazy) => {
            let ext_dtype = extend_dtype_with_row_address(lazy.dtype());
            Ok(Arc::new(Plan::Lazy(Arc::new(RowAddressLazyNode {
                inner: Arc::clone(lazy),
                extended_dtype: ext_dtype,
                file_id,
                base_row,
            }))))
        }
        Plan::Leaf(leaf) if leaf.row_count() == 0 => {
            let ext_dtype = extend_dtype_with_row_address(leaf.dtype());
            Ok(Arc::new(Plan::Leaf(Arc::new(EmptyExtendedLeaf {
                dtype: ext_dtype,
            }))))
        }
        _ => Err(vortex_err!(
            "Unsupported root Plan variant for row-address wrapping"
        )),
    }
}


#[derive(Debug)]
struct RowAddressLazyNode {
    inner: Arc<dyn LazyNode>,
    extended_dtype: DType,
    file_id: u32,
    base_row: u64,
}

impl LazyNode for RowAddressLazyNode {
    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.extended_dtype
    }

    fn expand(
        &self,
        masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> futures::future::BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let fut = self.inner.expand(masks, io);
        let file_id = self.file_id;
        let base_row = self.base_row;
        Box::pin(async move {
            let expanded = fut.await?;
            wrap_plan_at_offset(expanded, file_id, base_row)
        })
    }

    fn expand_query<'a>(
        &'a self,
        query: &'a ScanQuery,
        io: &'a mut IoCx<'_>,
    ) -> futures::future::BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let fut = self.inner.expand_query(query, io);
        let file_id = self.file_id;
        let base_row = self.base_row;
        Box::pin(async move {
            let expanded = fut.await?;
            wrap_plan_at_offset(expanded, file_id, base_row)
        })
    }
}

#[derive(Debug)]
struct RowAddressSequence {
    inner: Arc<dyn PlanSequence>,
    extended_dtype: DType,
    file_id: u32,
    base_row: u64,
}

impl PlanSequence for RowAddressSequence {
    fn len(&self) -> usize {
        self.inner.len()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.extended_dtype
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.inner.child_row_range(idx)
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let r = self.inner.child_row_range(idx);
        let stripped_query = query.map(|q| {
            let filtered_masks: Vec<FieldMask> = q
                .field_masks
                .iter()
                .filter(|m| !mask_targets_virtual_row_addr(m))
                .cloned()
                .collect();
            let mut copy = q.clone();
            copy.field_masks = filtered_masks;
            copy
        });
        let child = self.inner.materialize(idx, stripped_query.as_ref())?;
        wrap_plan_at_offset(child, self.file_id, self.base_row.saturating_add(r.start))
    }
}

#[derive(Debug)]
struct RowAddressFieldTable {
    inner: Arc<dyn FieldTable>,
    extended_dtype: DType,
    base_nfields: usize,
    file_id: u32,
    base_row: u64,
    row_count: u64,
}

impl FieldTable for RowAddressFieldTable {
    fn dtype(&self) -> &DType {
        &self.extended_dtype
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        self.inner.validity()
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let selected = FieldMaskOps::resolve_struct_indices(&self.extended_dtype, masks);
        let inner_masks: Vec<FieldMask> = masks
            .iter()
            .filter(|m| !mask_targets_virtual_row_addr(m))
            .cloned()
            .collect();
        let mut out = if inner_masks.is_empty() {
            Vec::new()
        } else {
            self.inner.fields(&inner_masks)?
        };
        let file_id_idx = self.base_nfields;
        let row_idx_idx = self.base_nfields + 1;
        if selected.contains(&file_id_idx) {
            out.push((
                file_id_idx,
                Arc::new(Plan::Leaf(Arc::new(ConstantU32Leaf {
                    value: self.file_id,
                    row_count: self.row_count,
                    dtype: DType::Primitive(PType::U32, Nullability::NonNullable),
                }))),
            ));
        }
        if selected.contains(&row_idx_idx) {
            out.push((
                row_idx_idx,
                Arc::new(Plan::Leaf(Arc::new(RowIdxU64Leaf {
                    base_row: self.base_row,
                    row_count: self.row_count,
                    dtype: DType::Primitive(PType::U64, Nullability::NonNullable),
                }))),
            ));
        }
        Ok(out)
    }
}

fn mask_targets_virtual_row_addr(mask: &FieldMask) -> bool {
    let (FieldMask::Exact(fp) | FieldMask::Prefix(fp)) = mask else {
        return false;
    };
    matches!(
        fp.parts().first(),
        Some(VxField::Name(n))
            if n.as_ref() == ROW_ADDR_FILE_ID_COL || n.as_ref() == ROW_ADDR_ROW_IDX_COL
    )
}

#[derive(Debug)]
struct ConstantU32Leaf {
    value: u32,
    row_count: u64,
    dtype: DType,
}

impl LeafNode for ConstantU32Leaf {
    fn row_count(&self) -> u64 {
        self.row_count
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
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let len = usize::try_from(rows.len()).unwrap_or(0);
        Ok(ConstantArray::new(Scalar::from(self.value), len).into_array())
    }
}

#[derive(Debug)]
struct RowIdxU64Leaf {
    base_row: u64,
    row_count: u64,
    dtype: DType,
}

impl LeafNode for RowIdxU64Leaf {
    fn row_count(&self) -> u64 {
        self.row_count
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
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut vals = Vec::with_capacity(cap);
        for run in rows.to_runs_vec() {
            for r in run {
                vals.push(self.base_row.saturating_add(r));
            }
        }
        Ok(PrimitiveArray::from_iter(vals).into_array())
    }
}

#[derive(Debug)]
struct EmptyExtendedLeaf {
    dtype: DType,
}

impl LeafNode for EmptyExtendedLeaf {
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
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        Canonical::try_empty(&self.dtype).map(IntoArray::into_array)
    }
}


fn export_probe_batch_to_record_batch(
    batch: ArrayRef,
    deferred_schema: &SchemaRef,
    export_opts: &ArrowExportOptions,
    ctx: &mut vortex_array::ExecutionCtx,
) -> DFResult<RecordBatch> {
    use vortex_array::arrays::chunked::ChunkedArrayExt;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{Chunked, StructArray};

    let DType::Struct(sf, _) = batch.dtype() else {
        let arrow_arr = batch
            .execute_arrow_with_options(None, export_opts, ctx)
            .map_err(vortex_to_df_err)?;
        let struct_arr = arrow_arr
            .as_any()
            .downcast_ref::<ArrowStructArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "ProbeBatch did not export to Arrow StructArray".to_string(),
                )
            })?;
        return Ok(RecordBatch::from(struct_arr.clone()));
    };
    if !sf.fields().any(|dt| dt.is_variant()) {
        let arrow_arr = batch
            .execute_arrow_with_options(None, export_opts, ctx)
            .map_err(vortex_to_df_err)?;
        let struct_arr = arrow_arr
            .as_any()
            .downcast_ref::<ArrowStructArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "ProbeBatch did not export to Arrow StructArray".to_string(),
                )
            })?;
        return Ok(RecordBatch::from(struct_arr.clone()));
    }

    // Export each column independently; for `Chunked` `Variant` columns spanning multiple files with
    // heterogeneous inferred shredding schemas, export each homogeneous chunk to the target
    // unshredded Arrow Variant field and concatenate the Arrow arrays directly.
    use vortex_array::arrays::{Dict, Struct};
    use vortex_array::matcher::Matcher;

    struct NonDict;
    impl Matcher for NonDict {
        type Match<'a> = &'a ArrayRef;
        fn matches(arr: &ArrayRef) -> bool {
            !arr.is::<Dict>()
        }
        fn try_match(arr: &ArrayRef) -> Option<Self::Match<'_>> {
            (!arr.is::<Dict>()).then_some(arr)
        }
    }

    let (st_names, st_fields): (FieldNames, Vec<ArrayRef>) =
        if let Some(st_view) = batch.as_opt::<Struct>() {
            (
                st_view.names().clone(),
                st_view.iter_unmasked_fields().cloned().collect(),
            )
        } else {
            let st = batch.execute::<StructArray>(ctx).map_err(vortex_to_df_err)?;
            (
                st.names().clone(),
                st.iter_unmasked_fields().cloned().collect(),
            )
        };
    let mut arrow_fields = Vec::with_capacity(st_names.len());
    let mut arrow_cols: Vec<ArrowArrayRef> = Vec::with_capacity(st_names.len());
    for (idx, (name, raw_col)) in st_names.iter().zip(st_fields.into_iter()).enumerate() {
        let target_field = deferred_schema.fields().get(idx).map(|f| f.as_ref());
        let col = if raw_col.dtype().is_variant() && raw_col.is::<Dict>() {
            raw_col.execute_until::<NonDict>(ctx).map_err(vortex_to_df_err)?
        } else {
            raw_col
        };
        let arrow_col: ArrowArrayRef = if col.dtype().is_variant()
            && let Some(chunked) = col.as_opt::<Chunked>()
        {
            let mut parts: Vec<ArrowArrayRef> = Vec::with_capacity(chunked.nchunks());
            for chunk in chunked.iter_chunks() {
                if chunk.is_empty() {
                    continue;
                }
                parts.push(
                    chunk
                        .clone()
                        .execute_arrow_with_options(target_field, export_opts, ctx)
                        .map_err(vortex_to_df_err)?,
                );
            }
            if parts.is_empty() {
                col.clone()
                    .execute_arrow_with_options(target_field, export_opts, ctx)
                    .map_err(vortex_to_df_err)?
            } else if parts.len() == 1 {
                parts.pop().unwrap()
            } else {
                let refs: Vec<&dyn arrow_array::Array> = parts.iter().map(|a| a.as_ref()).collect();
                arrow_select::concat::concat(&refs)?
            }
        } else {
            col.clone()
                .execute_arrow_with_options(None, export_opts, ctx)
                .map_err(vortex_to_df_err)?
        };
        let out_field = match target_field {
            Some(tf) if col.dtype().is_variant() => Arc::new(tf.clone()),
            _ => Arc::new(arrow_schema::Field::new(
                name.as_ref(),
                arrow_col.data_type().clone(),
                true,
            )),
        };
        arrow_fields.push(out_field);
        arrow_cols.push(arrow_col);
    }
    let schema = Arc::new(Schema::new(arrow_fields));
    Ok(RecordBatch::try_new(schema, arrow_cols)?)
}

fn expr_has_text_search(expr: &vortex_expr::Expression) -> bool {
    if expr.as_scalar().is_some_and(|s| {
        matches!(
            s.id().as_ref(),
            "vortex.like" | "vortex.like_any" | "vortex.regexp_like" | "vortex.regexp_like_set"
        )
    }) {
        return true;
    }
    expr.children().iter().any(expr_has_text_search)
}
