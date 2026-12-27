//! Two-phase Top-K over a wide scan. Sort only the keys, filter inputs
//! and a root row address. Fetch the deferred columns of the winners from
//! the same snapshot and restore their sort order. The shipped source uses
//! [`RandomProbe`]. Other sources supply their own positional read.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{Schema, SchemaRef, SortOptions};
use arrow_select::concat::concat_batches;
use async_trait::async_trait;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::{PhysicalOptimizerRule, filter_pushdown::FilterPushdown};
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::TryStreamExt;
use rustc_hash::FxHashMap;
use scandal::format::{PlanPart, ScanHints, ScanRequirements};
use scandal::io::CoalesceConfig;
use scandal::operator::probe::ProbeCache;
use scandal::operator::probe::{
    RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeWave, RowAddress,
};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{ColumnSelection, FieldPath, IoContext};
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};

use super::sorted_input::SortedInput;
use super::topk_zone_order::TopKZoneOrderRule;
use crate::exec::arrow_stream::RowExport;
use crate::exec::{IoMetricsRecorder, ScanEmit, ScandalExec};
use crate::expr::{extract_dynamic_field_ordinals, rebind_columns};
use crate::provider::{TableIo, vortex_to_df_err};

pub const ROW_ADDR_ROW_IDX_COL: &str = "__scandal_row_idx";

/// Default maximum `LIMIT k` eligible for two-phase [`TopKLateMaterializeProbeRule`] rewriting.
pub const DEFAULT_TOPK_PROBE_MAX_FETCH: usize = 1_024;

/// Default minimum number of deferred payload columns required to trigger late materialization.
pub const DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS: usize = 4;

/// A scan that can return stable root positions and reopen the same snapshot.
#[async_trait]
pub trait TopKSource: ExecutionPlan + Sized + 'static {
    fn topk_input(&self) -> Option<(&Self, Option<&ProjectionExec>)>;
    fn table_projection(&self) -> &[usize];
    fn dynamic_columns(&self) -> Vec<usize>;
    /// Table columns already needed in the first pass.
    fn required_columns(&self) -> Vec<usize> {
        self.dynamic_columns()
    }
    /// Sources that know their block layout can price the second pass.
    /// Otherwise use the configured fetch and projection limits.
    fn worth_fetching(&self, _k: usize, _deferred: &[usize]) -> Option<bool> {
        None
    }
    fn narrow(&self, columns: Vec<usize>, hint: Option<(usize, SortOptions)>) -> DFResult<Self>;
    fn fetch_source(&self) -> Arc<Self>;
    fn reset_source(&self) -> Arc<Self>;
    fn file_count(&self) -> usize;
    /// Return the deferred columns in winner order.
    async fn fetch_rows(
        &self,
        context: Arc<TaskContext>,
        columns: &[usize],
        rows: Vec<u64>,
        counters: &HydrateMetrics,
    ) -> DFResult<RecordBatch>;
}

#[async_trait]
impl TopKSource for ScandalExec {
    fn topk_input(&self) -> Option<(&Self, Option<&ProjectionExec>)> {
        if self.limit().is_some() {
            return None;
        }
        let (scan, projection) = match self.emit() {
            ScanEmit::Columns => (self, None),
            ScanEmit::Project(p) => (p.source_columns()?, Some(p.df_projection().as_ref())),
            _ => return None,
        };
        (scan.table().is_reusable()
            && !scan.has_row_address()
            && scan.table().plan().row_domain().exact_rows().is_some()
            && !scan.is_lazy_files()
            && scan.nested_field_masks().is_none()
            && scan.storage().num_files() > 0)
            .then_some((scan, projection))
    }

    fn table_projection(&self) -> &[usize] {
        self.projection()
    }
    fn dynamic_columns(&self) -> Vec<usize> {
        extract_dynamic_field_ordinals(
            self.dynamic_filters(),
            self.projection(),
            self.table_schema(),
        )
        .into_iter()
        .map(|field| field.0)
        .collect()
    }
    fn narrow(&self, columns: Vec<usize>, hint: Option<(usize, SortOptions)>) -> DFResult<Self> {
        let scan = self.clone_with_projection_and_row_address(columns, true)?;
        Ok(hint
            .and_then(|(slot, options)| TopKZoneOrderRule::hinted_scan(&scan, slot, options))
            .unwrap_or(scan))
    }
    fn fetch_source(&self) -> Arc<Self> {
        Arc::new(self.clone_clean_for_probe())
    }
    fn reset_source(&self) -> Arc<Self> {
        self.reset_scan()
    }
    fn file_count(&self) -> usize {
        self.storage().num_files()
    }

    async fn fetch_rows(
        &self,
        context: Arc<TaskContext>,
        columns: &[usize],
        rows: Vec<u64>,
        counters: &HydrateMetrics,
    ) -> DFResult<RecordBatch> {
        hydrate_deferred_columns_via_random_probe(&context, self, columns, rows, counters).await
    }
}

pub type TopKLateMaterializeProbeRule = TopKRule<ScandalExec>;

/// Rewrite a wide Top-K into a narrow sort followed by [`ScandalProbeHydrateExec`].
#[derive(Debug)]
pub struct TopKRule<S> {
    source: PhantomData<fn() -> S>,
    max_fetch: usize,
    min_payload_cols: usize,
}

impl<S> Clone for TopKRule<S> {
    fn clone(&self) -> Self {
        Self {
            source: PhantomData,
            max_fetch: self.max_fetch,
            min_payload_cols: self.min_payload_cols,
        }
    }
}

impl<S> Default for TopKRule<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> TopKRule<S> {
    /// Default limits apply to sources without a cost estimate.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            source: PhantomData,
            max_fetch: DEFAULT_TOPK_PROBE_MAX_FETCH,
            min_payload_cols: DEFAULT_TOPK_PROBE_MIN_PAYLOAD_COLS,
        }
    }

    /// Overrides the fallback maximum fetch.
    #[must_use]
    pub const fn with_max_fetch(mut self, max_fetch: usize) -> Self {
        self.max_fetch = max_fetch;
        self
    }

    /// Overrides the fallback minimum number of deferred columns.
    #[must_use]
    pub const fn with_min_payload_cols(mut self, min_payload_cols: usize) -> Self {
        self.min_payload_cols = min_payload_cols;
        self
    }
}

impl<S: TopKSource> PhysicalOptimizerRule for TopKRule<S> {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let max_k = self.max_fetch;
        let min_payload = self.min_payload_cols;
        let transformed = plan.transform_down(|node| {
            if let Some(rewritten) = try_rewrite_topk_probe::<S>(&node, max_k, min_payload, config)?
            {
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
    /// Number of winning Top-K rows hydrated via `RandomProbe`.
    pub rows_hydrated: u64,
    /// Number of deferred wide payload columns hydrated in Phase 2.
    pub deferred_columns: u64,
    /// Total I/O targets fetched by `RandomProbe`.
    pub probe_io_targets_fetched: u64,
    /// Pump reads from opening the probe through batch delivery, after address planning.
    pub physical_gets: u64,
    /// Bytes returned to the pump over the same interval, including concurrent reads.
    pub bytes_read: u64,
}

#[derive(Debug)]
pub struct HydrateMetrics {
    rows_hydrated: AtomicU64,
    deferred_columns: AtomicU64,
    probe_io_targets_fetched: AtomicU64,
    io: IoMetricsRecorder,
    m_hydrated: Count,
}

impl HydrateMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, deferred_cols: usize) -> Self {
        Self {
            rows_hydrated: AtomicU64::new(0),
            deferred_columns: AtomicU64::new(u64::try_from(deferred_cols).unwrap_or(u64::MAX)),
            probe_io_targets_fetched: AtomicU64::new(0),
            io: IoMetricsRecorder::new(metrics),
            m_hydrated: MetricBuilder::new(metrics).global_counter("rows_hydrated"),
        }
    }

    pub fn record(&self, rows: usize, io_targets: u64, gets: u64, bytes: u64) {
        self.rows_hydrated
            .fetch_add(u64::try_from(rows).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.probe_io_targets_fetched
            .fetch_add(io_targets, Ordering::Relaxed);
        self.io.record_delta(gets, bytes);
        self.m_hydrated.add(rows);
    }

    fn snapshot(&self) -> ScandalProbeHydrateTelemetry {
        let (physical_gets, bytes_read) = self.io.snapshot();
        ScandalProbeHydrateTelemetry {
            rows_hydrated: self.rows_hydrated.load(Ordering::Acquire),
            deferred_columns: self.deferred_columns.load(Ordering::Acquire),
            probe_io_targets_fetched: self.probe_io_targets_fetched.load(Ordering::Acquire),
            physical_gets,
            bytes_read,
        }
    }
}

/// Phase-2 DataFusion [`ExecutionPlan`] hydrating deferred wide payload columns for the `<= k`
/// winning rows by table row number.
#[derive(Debug)]
pub struct ScandalProbeHydrateExec<S = ScandalExec> {
    input: Arc<dyn ExecutionPlan>,
    probe_source: Arc<S>,
    orig_table_projection: Vec<usize>,
    kept_table_cols: Vec<usize>,
    deferred_table_cols: Vec<usize>,
    row_idx_col_idx: usize,
    output_schema: SchemaRef,
    output_ordering: LexOrdering,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<HydrateMetrics>,
}

impl<S: TopKSource> ScandalProbeHydrateExec<S> {
    /// Constructs a new [`ScandalProbeHydrateExec`].
    #[expect(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        probe_source: Arc<S>,
        orig_table_projection: Vec<usize>,
        kept_table_cols: Vec<usize>,
        mut deferred_table_cols: Vec<usize>,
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

    /// Number of deferred wide payload columns hydrated by `RandomProbe`.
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

impl<S: TopKSource> DisplayAs for ScandalProbeHydrateExec<S> {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalProbeHydrateExec: kept_cols={}, deferred_cols={}, files={}",
            self.kept_table_cols.len(),
            self.deferred_table_cols.len(),
            self.probe_source.file_count()
        )
    }
}

impl<S: TopKSource> ExecutionPlan for ScandalProbeHydrateExec<S> {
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
            self.probe_source.reset_source(),
            self.orig_table_projection.clone(),
            self.kept_table_cols.clone(),
            self.deferred_table_cols.clone(),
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
        let input_stream = self.input.execute(0, Arc::clone(&context))?;
        let probe_source = Arc::clone(&self.probe_source);
        let orig_table_projection = self.orig_table_projection.clone();
        let kept_table_cols = self.kept_table_cols.clone();
        let deferred_table_cols = self.deferred_table_cols.clone();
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

            let row_idxs = narrow
                .column(row_idx_col_idx)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Expected UInt64 __scandal_row_idx column in Phase 1 output".to_string(),
                    )
                })?;

            let rows: Vec<u64> = row_idxs.values().to_vec();

            let hydrated = probe_source
                .fetch_rows(context, &deferred_table_cols, rows, &counters)
                .await?;

            if hydrated.num_rows() != num_rows {
                return Err(DataFusionError::Internal(format!(
                    "ScandalProbeHydrateExec row mismatch: expected {num_rows} rows, fetched {}",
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
    context: &TaskContext,
    probe_source: &ScandalExec,
    deferred_table_cols: &[usize],
    rows: Vec<u64>,
    counters: &HydrateMetrics,
) -> DFResult<RecordBatch> {
    let num_requests = rows.len();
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

    let config = probe_source.config();
    let io = probe_source.storage().io_for_task(
        config,
        Some(config.coalesce.unwrap_or_else(CoalesceConfig::point_probe)),
        Some(context),
    );
    probe_source.table().bind_for_execution(&io)?;
    let pump = &io.pump;

    let sess = probe_source.vortex_session().clone();
    // Winner addresses are physical, but payload ordinals belong to
    // the table. Resolve the names again inside each file.
    let proj_mask = ColumnSelection::from_paths(
        deferred_schema
            .fields()
            .iter()
            .map(|field| FieldPath::from_name(field.name().as_str())),
    );
    // Keep winner order and duplicates when translating physical rows into probe addresses.
    let parts = plan_for_row_addresses(probe_source, &rows, proj_mask.clone(), &io).await?;
    let addrs = rows
        .into_iter()
        .map(|row| {
            PlanPart::locate(&parts, row)
                .and_then(|(index, row_in_file)| {
                    let index = u32::try_from(index).ok()?;
                    Some(RowAddress::file(index, row_in_file))
                })
                .ok_or_else(|| {
                    DataFusionError::Internal(format!("row address {row} is outside the table"))
                })
        })
        .collect::<DFResult<Vec<_>>>()?;
    let file_plans = parts.into_iter().map(|part| part.plan).collect();
    let pre_open_metrics = pump.metrics();
    let cache = ProbeCache::new(io.scope().scheduler(), 16 << 20, 4 << 20);
    let mut probe: RandomProbe =
        RandomProbe::builder_files_in_scope(file_plans, proj_mask, None, io.scope(), cache)
            .start()
            .map_err(vortex_to_df_err)?;

    probe
        .push_input(RandomProbeWave::from_row_ids(addrs))
        .map_err(vortex_to_df_err)?;
    probe.finish_input();

    let mut exec_ctx = sess.create_execution_ctx();
    let probe_batch: RandomProbeBatch = loop {
        match probe
            .step_with(&mut exec_ctx, || pump.kick())
            .map_err(vortex_to_df_err)?
        {
            RandomProbeProgress::Batch(b) => break b,
            RandomProbeProgress::Yield => {
                pump.kick();
                tokio::task::yield_now().await;
            }
            RandomProbeProgress::Blocked(waiter) => {
                pump.kick();
                waiter.wait().await;
            }
            RandomProbeProgress::Done | RandomProbeProgress::NeedInput => {
                return Err(DataFusionError::Internal(
                    "RandomProbe finished without emitting RandomProbeBatch".to_string(),
                ));
            }
        }
    };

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
    RowExport::identity(deferred_schema, &sess).export(
        probe_batch.batch,
        &export_opts,
        &mut exec_ctx,
    )
}

fn try_rewrite_topk_probe<S: TopKSource>(
    node: &Arc<dyn ExecutionPlan>,
    max_fetch: usize,
    min_payload_cols: usize,
    config: &ConfigOptions,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(input) = SortedInput::<S>::recognize(node) else {
        return Ok(None);
    };
    let sort_exec = input.sort;
    let scandal = input.scan;
    let eff_fetch = input.fetch;

    let Some(k) = eff_fetch else {
        return Ok(None);
    };
    if k == 0 {
        return Ok(None);
    }

    let orig_proj = scandal.table_projection().to_vec();
    if orig_proj.is_empty() {
        return Ok(None);
    }

    // Hydration restores the scan schema. All intermediate operators must
    // preserve its slots so sort and predicate columns address the same input.
    let mut sort_exprs_in_scan_slots: Vec<PhysicalSortExpr> =
        Vec::with_capacity(sort_exec.expr().len());
    if let Some(leaf_proj) = input.leaf_projection {
        // When a ScandalProjectExec is below SortExec, allow hydration if there are
        // no intermediate filters/projections operating on the projected schema and
        // every sort expression maps cleanly through `leaf_proj` onto scan columns.
        if input
            .steps
            .iter()
            .any(|s| s.is::<FilterExec>() || s.is::<ProjectionExec>())
        {
            return Ok(None);
        }
        let proj_exprs = leaf_proj.expr();
        for se in sort_exec.expr().iter() {
            let mut ok = true;
            let inlined = Arc::clone(&se.expr)
                .transform(|n| {
                    if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                        if let Some(pe) = proj_exprs.get(col.index()) {
                            return Ok(Transformed::yes(Arc::clone(&pe.expr)));
                        }
                        ok = false;
                    }
                    Ok(Transformed::no(n))
                })?
                .data;
            if !ok || datafusion_physical_expr_common::physical_expr::is_volatile(&inlined) {
                return Ok(None);
            }
            sort_exprs_in_scan_slots.push(PhysicalSortExpr {
                expr: inlined,
                options: se.options,
            });
        }
    } else {
        sort_exprs_in_scan_slots.extend(sort_exec.expr().iter().cloned());
    }

    let mut needed_slots = Vec::new();
    for se in &sort_exprs_in_scan_slots {
        needed_slots.extend(collect_columns(&se.expr).iter().map(Column::index));
    }
    for step in &input.steps {
        if step.is::<ProjectionExec>() {
            return Ok(None);
        }
        if let Some(filter) = step.downcast_ref::<FilterExec>() {
            if filter.projection().is_some() {
                return Ok(None);
            }
            needed_slots.extend(
                collect_columns(filter.predicate())
                    .iter()
                    .map(Column::index),
            );
        }
    }
    let mut kept_table_cols: Vec<usize> = Vec::new();
    // Keep nested outputs in the scan. The random probe only gathers
    // top-level scalar columns, and can still defer the other payloads.
    for (slot, field) in scandal.schema().fields().iter().enumerate() {
        if field.data_type().is_nested() {
            needed_slots.push(slot);
        }
    }
    for slot in needed_slots {
        let Some(&tbl_col) = orig_proj.get(slot) else {
            return Ok(None);
        };
        if !kept_table_cols.contains(&tbl_col) {
            kept_table_cols.push(tbl_col);
        }
    }
    for fid in scandal.required_columns() {
        if !kept_table_cols.contains(&fid) {
            kept_table_cols.push(fid);
        }
    }

    let mut deferred_table_cols: Vec<usize> = Vec::new();
    for &tbl_col in &orig_proj {
        if !kept_table_cols.contains(&tbl_col) && !deferred_table_cols.contains(&tbl_col) {
            deferred_table_cols.push(tbl_col);
        }
    }
    deferred_table_cols.sort_unstable();

    if deferred_table_cols.is_empty()
        || !scandal
            .worth_fetching(k, &deferred_table_cols)
            .unwrap_or(k <= max_fetch && deferred_table_cols.len() >= min_payload_cols)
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

    let primary_sort = &sort_exprs_in_scan_slots[0];
    let hint = (primary_sort.expr.as_ref() as &dyn Any)
        .downcast_ref::<Column>()
        .and_then(|key| old_slot_to_narrow.get(&key.index()))
        .map(|&slot| (slot, primary_sort.options));
    let narrow_scandal = scandal.narrow(kept_table_cols.clone(), hint)?;
    let narrow_schema = narrow_scandal.schema();
    let mut narrow_plan: Arc<dyn ExecutionPlan> = Arc::new(narrow_scandal);

    for step in &input.steps {
        narrow_plan = if let Some(filter) = step.downcast_ref::<FilterExec>() {
            let Some(predicate) = remap_expr_slots(
                filter.predicate(),
                &old_slot_to_narrow,
                narrow_schema.as_ref(),
            ) else {
                return Ok(None);
            };
            Arc::new(FilterExec::try_new(predicate, narrow_plan)?)
        } else {
            Arc::clone(step).replace_children(
                vec![narrow_plan],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?
        };
    }

    let mut remapped_sort_exprs = Vec::with_capacity(sort_exprs_in_scan_slots.len());
    for se in &sort_exprs_in_scan_slots {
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
    let Some(scan_ordering) = LexOrdering::new(sort_exprs_in_scan_slots) else {
        return Ok(None);
    };

    // Keep Top-K heap sorting parallel across partitions (`SortExec(fetch=k,
    // preserve_partitioning=true) -> SortPreservingMergeExec(fetch=k)`) instead of
    // funneling all partitions into a single-threaded `CoalescePartitionsExec`.
    let narrow_topk: Arc<dyn ExecutionPlan> =
        if narrow_plan.properties().partitioning.partition_count() > 1 {
            let local_sort: Arc<dyn ExecutionPlan> = Arc::new(
                SortExec::new(narrow_ordering.clone(), narrow_plan)
                    .with_fetch(Some(k))
                    .with_preserve_partitioning(true),
            );
            Arc::new(SortPreservingMergeExec::new(narrow_ordering, local_sort).with_fetch(Some(k)))
        } else {
            Arc::new(
                SortExec::new(narrow_ordering, narrow_plan)
                    .with_fetch(Some(k))
                    .with_preserve_partitioning(false),
            )
        };

    // The replacement sort owns a new heap. Push its live bound through
    // the remapped input before hydration hides that subtree.
    let narrow_topk = FilterPushdown::new_post_optimization().optimize(narrow_topk, config)?;
    let row_idx_col_idx = kept_table_cols.len();
    let clean_probe_source = scandal.fetch_source();

    let mut result: Arc<dyn ExecutionPlan> = Arc::new(ScandalProbeHydrateExec::new(
        narrow_topk,
        clean_probe_source,
        orig_proj,
        kept_table_cols,
        deferred_table_cols,
        row_idx_col_idx,
        scandal.schema(),
        scan_ordering,
    ));
    if let Some(leaf_proj) = input.leaf_projection {
        result = Arc::new(ProjectionExec::try_new(leaf_proj.expr().to_vec(), result)?);
    }

    Ok(Some(input.project(result)?))
}

fn remap_expr_slots(
    expr: &Arc<dyn PhysicalExpr>,
    slot_map: &FxHashMap<usize, usize>,
    target_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    rebind_columns(expr, target_schema, |slot| slot_map.get(&slot).copied()).ok()
}

/// Plans the pieces holding the winners, preserving each piece's physical row domain.
async fn plan_for_row_addresses(
    source: &ScandalExec,
    rows: &[u64],
    projection: ColumnSelection,
    host: &TableIo,
) -> DFResult<Vec<PlanPart>> {
    let plan = source.table().plan();
    let request = ScanRequest::project_columns(plan.dtype(), None, projection)
        .map_err(vortex_to_df_err)?
        .with_requirements(ScanRequirements {
            row_address: true,
            ..ScanRequirements::default()
        })
        .with_hints(ScanHints {
            random_access: true,
            ..ScanHints::default()
        })
        .for_expansion(source.vortex_session());
    let scope = host.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let concurrency = source.config().lazy_footer_concurrency;
    host.pump
        .drive_open(plan.expand_addressed_parts(rows, &request, &mut io, concurrency))
        .await
        .map_err(vortex_to_df_err)
}
