//! DataFusion 56 [`ExecutionPlan`] (`ScandalUnnestExec`) executing fused `Emit::Unnest` across
//! Vortex, Parquet, Iceberg, ORC, DuckDB, and Mixed tables backed by [`ScandalExec`](crate::ScandalExec).

use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalExprRef,
};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions, apply_expression_roots,
};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use futures::{Stream, TryStreamExt};
use parking_lot::Mutex;
use rustc_hash::FxHashSet;
use scandal::compile::Blueprint;
use scandal::plan::{Emit, FieldId, FieldPath, UnnestNullHandling, UnnestSpec};
use scandal::scan::{OrderMode, Scan, ScanOptions};
use tokio::sync::OnceCell;
use vortex_array::dtype::DType;
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};
use vortex_expr::{Expression, and_collect};

use super::rule::PostUnnestTransform;
use crate::exec::{
    GlobalScanCounters, ScandalExec, ScandalExecTelemetry, SharedScanState, reconcile_column_array,
};
use crate::expr::{
    PushedPredicate, extract_dynamic_field_ids, extract_open_time_dynamic_pruning, is_infallible,
};
use crate::provider::vortex_to_df_err;

struct UnnestExecutionRun {
    task_ctx_ptr: usize,
    task_ctx_weak: Weak<TaskContext>,
    seen_partitions: Mutex<FxHashSet<usize>>,
    created_streams: AtomicUsize,
    live_streams: AtomicUsize,
    init: OnceCell<SharedScanState>,
}

struct UnnestRunTicket {
    run: Arc<UnnestExecutionRun>,
    runs: Arc<Mutex<Vec<Arc<UnnestExecutionRun>>>>,
    last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
    expected_streams: usize,
    released: bool,
}

impl UnnestRunTicket {
    fn release(&mut self, dropped_early: bool) {
        if self.released {
            return;
        }
        self.released = true;
        if dropped_early
            && let Some(state) = self.run.init.get()
            && let Some(scan) = state.scan.lock().as_ref()
        {
            scan.cancel();
        }
        let prev_live = self.run.live_streams.fetch_sub(1, Ordering::AcqRel);
        let is_cancelled = self
            .run
            .init
            .get()
            .is_some_and(SharedScanState::is_cancelled);
        if prev_live == 1
            && (self.run.created_streams.load(Ordering::Acquire) >= self.expected_streams
                || is_cancelled)
        {
            if let Some(state) = self.run.init.get() {
                let _ = state.announce_scope.lock().take();
                if let Some(scan) = state.scan.lock().take() {
                    *state.final_telemetry.lock() = Some(scan.telemetry());
                }
                *self.last_telemetry.lock() = Some(ScandalExecTelemetry {
                    scan: state.telemetry(),
                    pump: state.pump.metrics(),
                });
            }
            self.runs.lock().retain(|r| !Arc::ptr_eq(r, &self.run));
        }
    }
}

impl Drop for UnnestRunTicket {
    fn drop(&mut self) {
        self.release(true);
    }
}

/// DataFusion 56 [`ExecutionPlan`] executing fused `Emit::Unnest` directly over [`ScandalExec`].
pub struct ScandalUnnestExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    out_partitions: usize,
    source: Arc<ScandalExec>,
    list_path: FieldPath,
    null_handling: UnnestNullHandling,
    parent_predicates: Vec<PushedPredicate>,
    dynamic_parent_filters: Vec<PhysicalExprRef>,
    element_filter_exprs: Vec<Expression>,
    post_filter_exprs: Vec<Expression>,
    scan_projection: Expression,
    post_transform: Option<PostUnnestTransform>,
    output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>>,
    runs: Arc<Mutex<Vec<Arc<UnnestExecutionRun>>>>,
    last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
    metrics: ExecutionPlanMetricsSet,
    global_counters: Arc<GlobalScanCounters>,
}

impl ScandalUnnestExec {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new(
        schema: SchemaRef,
        eq_properties: EquivalenceProperties,
        out_partitions: usize,
        raw_source: Arc<ScandalExec>,
        list_path: FieldPath,
        null_handling: UnnestNullHandling,
        parent_predicates: Vec<PushedPredicate>,
        dynamic_parent_filters: Vec<PhysicalExprRef>,
        element_filter_exprs: Vec<Expression>,
        post_filter_exprs: Vec<Expression>,
        scan_projection: Expression,
        post_transform: Option<PostUnnestTransform>,
        output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>>,
    ) -> Self {
        let partitions = out_partitions.max(1);
        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let source =
            Arc::new(raw_source.clone_with_table_filters(
                parent_predicates.clone(),
                dynamic_parent_filters.clone(),
            ));
        let metrics = ExecutionPlanMetricsSet::new();
        let global_counters = Arc::new(GlobalScanCounters::new(&metrics));
        Self {
            schema,
            properties,
            out_partitions: partitions,
            source,
            list_path,
            null_handling,
            parent_predicates,
            dynamic_parent_filters,
            element_filter_exprs,
            post_filter_exprs,
            scan_projection,
            post_transform,
            output_col_to_parent_table_expr,
            runs: Arc::new(Mutex::new(Vec::new())),
            last_telemetry: Arc::new(Mutex::new(None)),
            metrics,
            global_counters,
        }
    }

    /// Underlying [`ScandalExec`] source descriptor.
    #[must_use]
    pub const fn source(&self) -> &Arc<ScandalExec> {
        &self.source
    }

    /// Target list [`FieldPath`] being unnested.
    #[must_use]
    pub const fn list_path(&self) -> &FieldPath {
        &self.list_path
    }

    /// Effective [`UnnestNullHandling`] policy.
    #[must_use]
    pub const fn null_handling(&self) -> UnnestNullHandling {
        self.null_handling
    }

    /// Number of pushed element-level filter conjuncts.
    #[must_use]
    pub fn element_filter_count(&self) -> usize {
        self.element_filter_exprs.len()
    }

    /// Live telemetry snapshot (`HostScanTelemetry` + `IoPumpMetrics`).
    #[must_use]
    pub fn telemetry(&self) -> ScandalExecTelemetry {
        let guard = self.runs.lock();
        for run in guard.iter().rev() {
            if let Some(state) = run.init.get() {
                let scan = state.telemetry();
                let pump = state.pump.metrics();
                self.global_counters.sync_from(&scan, &pump);
                return ScandalExecTelemetry { scan, pump };
            }
        }
        drop(guard);
        if let Some(last) = self.last_telemetry.lock().clone() {
            self.global_counters.sync_from(&last.scan, &last.pump);
            return last;
        }
        ScandalExecTelemetry::default()
    }

    fn compile_blueprint_for_dtype(
        &self,
        dtype: &DType,
        preds: &[PushedPredicate],
    ) -> DFResult<Arc<Blueprint>> {
        let bound_parent_filter =
            PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
        let elem_dtype =
            UnnestSpec::elem_dtype(dtype, &self.list_path).map_err(vortex_to_df_err)?;
        let file_null_handling =
            UnnestSpec::effective_null_handling(dtype, &self.list_path, self.null_handling)
                .map_err(vortex_to_df_err)?;
        let virtual_row_dtype =
            UnnestSpec::virtual_row_dtype(dtype, &self.list_path, file_null_handling)
                .map_err(vortex_to_df_err)?;

        let bound_elem_filter = and_collect(self.element_filter_exprs.iter().cloned())
            .map(|f| f.bind(&elem_dtype)?.optimize_recursive())
            .transpose()
            .map_err(vortex_to_df_err)?;
        let bound_post_filter = and_collect(self.post_filter_exprs.iter().cloned())
            .map(|f| f.bind(&virtual_row_dtype)?.optimize_recursive())
            .transpose()
            .map_err(vortex_to_df_err)?;
        let bound_projection = self
            .scan_projection
            .bind(&virtual_row_dtype)
            .and_then(|b| b.optimize_recursive())
            .map_err(vortex_to_df_err)?;

        let spec = UnnestSpec::new(self.list_path.clone(), bound_projection)
            .with_null_handling(file_null_handling)
            .with_element_filter(bound_elem_filter)
            .with_post_filter(bound_post_filter);

        Ok(Arc::new(
            Blueprint::compile_emit_with_session(
                bound_parent_filter,
                Emit::unnest(spec),
                self.source.vortex_session(),
            )
            .with_skip_unselective_dynamic(true),
        ))
    }

    async fn init_shared_state(&self) -> DFResult<SharedScanState> {
        let dyn_field_ids = extract_dynamic_field_ids(
            self.source.dynamic_filters(),
            self.source.projection(),
            self.source.table_schema().as_ref(),
        );
        let open_dyn = extract_open_time_dynamic_pruning(
            self.source.dynamic_filters(),
            self.source.projection(),
            self.source.table_schema().as_ref(),
            self.source.file_int_bounds(),
            self.source.vortex_session(),
        );

        let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, open_dyn_pruned) = self
            .source
            .open_plan_for_custom_blueprint(&dyn_field_ids, &[], false, &open_dyn, |dt, preds| {
                self.compile_blueprint_for_dtype(dt, preds)
            })
            .await?;

        let mut scan_options = ScanOptions::new().with_expected_workers(self.out_partitions);
        if let Some(kv) = self.source.kv_cache() {
            scan_options = scan_options.with_kv_cache(Arc::clone(kv));
        }
        let scan = Scan::open_with_scheduler(root_plan, blueprint, scheduler, OrderMode::Unordered)
            .with_options(scan_options)
            .with_session(self.source.vortex_session().clone());
        if open_dyn_pruned > 0 {
            scan.record_dynamic_zones_pruned(open_dyn_pruned);
        }
        let scan = Arc::new(scan);

        Ok(SharedScanState {
            scan: Mutex::new(Some(scan)),
            final_telemetry: Mutex::new(None),
            pump,
            announce_scope: Mutex::new(None),
        })
    }

    fn attach_run(&self, context: &Arc<TaskContext>, partition: usize) -> UnnestRunTicket {
        let task_ctx_ptr = Arc::as_ptr(context) as usize;
        let mut guard = self.runs.lock();
        for existing in guard.iter() {
            if existing.task_ctx_ptr == task_ctx_ptr
                && existing
                    .task_ctx_weak
                    .upgrade()
                    .is_some_and(|t| Arc::ptr_eq(&t, context))
            {
                let mut seen = existing.seen_partitions.lock();
                if seen.insert(partition) {
                    existing.live_streams.fetch_add(1, Ordering::AcqRel);
                    existing.created_streams.fetch_add(1, Ordering::AcqRel);
                    drop(seen);
                    let run = Arc::clone(existing);
                    drop(guard);
                    return UnnestRunTicket {
                        run,
                        runs: Arc::clone(&self.runs),
                        last_telemetry: Arc::clone(&self.last_telemetry),
                        expected_streams: self.out_partitions,
                        released: false,
                    };
                }
            }
        }

        let mut seen = FxHashSet::default();
        seen.insert(partition);
        let run = Arc::new(UnnestExecutionRun {
            task_ctx_ptr,
            task_ctx_weak: Arc::downgrade(context),
            seen_partitions: Mutex::new(seen),
            created_streams: AtomicUsize::new(1),
            live_streams: AtomicUsize::new(1),
            init: OnceCell::new(),
        });
        guard.push(Arc::clone(&run));
        drop(guard);
        UnnestRunTicket {
            run,
            runs: Arc::clone(&self.runs),
            last_telemetry: Arc::clone(&self.last_telemetry),
            expected_streams: self.out_partitions,
            released: false,
        }
    }

    fn clone_for_stream(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            out_partitions: self.out_partitions,
            source: Arc::clone(&self.source),
            list_path: self.list_path.clone(),
            null_handling: self.null_handling,
            parent_predicates: self.parent_predicates.clone(),
            dynamic_parent_filters: self.dynamic_parent_filters.iter().map(Arc::clone).collect(),
            element_filter_exprs: self.element_filter_exprs.clone(),
            post_filter_exprs: self.post_filter_exprs.clone(),
            scan_projection: self.scan_projection.clone(),
            post_transform: self.post_transform.clone(),
            output_col_to_parent_table_expr: self.output_col_to_parent_table_expr.clone(),
            runs: Arc::clone(&self.runs),
            last_telemetry: Arc::clone(&self.last_telemetry),
            metrics: self.metrics.clone(),
            global_counters: Arc::clone(&self.global_counters),
        }
    }
}

impl fmt::Debug for ScandalUnnestExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalUnnestExec")
            .field("format", &self.source.format_names())
            .field("list_path", &self.list_path)
            .field("null_handling", &self.null_handling)
            .field("partitions", &self.out_partitions)
            .finish()
    }
}

const fn null_handling_label(nh: UnnestNullHandling) -> &'static str {
    match nh {
        UnnestNullHandling::Drop => "Drop",
        UnnestNullHandling::PreserveNulls => "PreserveNulls",
        UnnestNullHandling::PreserveNullsAndEmpty => "PreserveNullsAndEmpty",
    }
}

impl DisplayAs for ScandalUnnestExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalUnnestExec: format={}, list_path={}, null_handling={}, elem_filters={}, post_filters={}, partitions={}",
            self.source.format_names(),
            self.list_path,
            null_handling_label(self.null_handling),
            self.element_filter_exprs.len(),
            self.post_filter_exprs.len(),
            self.out_partitions
        )?;
        if !self.parent_predicates.is_empty() {
            write!(f, ", parent_filters={}", self.parent_predicates.len())?;
        }
        if !self.dynamic_parent_filters.is_empty() {
            write!(f, ", dynamic_filters={}", self.dynamic_parent_filters.len())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ScandalUnnestExec {
    fn name(&self) -> &'static str {
        "ScandalUnnestExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        apply_expression_roots(&self.dynamic_parent_filters, f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalUnnestExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
            ));
        }
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalUnnestExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            Arc::clone(&self.schema),
            self.properties.eq_properties.clone(),
            self.out_partitions,
            Arc::clone(&self.source),
            self.list_path.clone(),
            self.null_handling,
            self.parent_predicates.clone(),
            self.dynamic_parent_filters.iter().map(Arc::clone).collect(),
            self.element_filter_exprs.clone(),
            self.post_filter_exprs.clone(),
            self.scan_projection.clone(),
            self.post_transform.clone(),
            self.output_col_to_parent_table_expr.clone(),
        )))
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

        let table_schema = self.source.table_schema().as_ref();
        let converter = DefaultExpressionConverter::new(self.source.vortex_session().clone());
        let mut new_parent_preds = self.parent_predicates.clone();
        let mut new_dynamic: Vec<PhysicalExprRef> =
            self.dynamic_parent_filters.iter().map(Arc::clone).collect();
        let mut statuses = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut updated = false;

        for pf in &child_pushdown_result.parent_filters {
            let filter = &pf.filter;
            if is_volatile(filter) {
                statuses.push(PushedDown::No);
                continue;
            }

            let mut all_parent = true;
            let remapped = Arc::clone(filter)
                .transform(|n| {
                    if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                        if let Some(Some(parent_expr)) =
                            self.output_col_to_parent_table_expr.get(col.index())
                        {
                            return Ok(Transformed::yes(Arc::clone(parent_expr)));
                        }
                        all_parent = false;
                    }
                    Ok(Transformed::no(n))
                })?
                .data;

            if !all_parent {
                statuses.push(PushedDown::No);
                continue;
            }

            if DynamicFilterTracking::classify(&remapped).contains_dynamic_filter() {
                new_dynamic.push(remapped);
                statuses.push(PushedDown::No);
                updated = true;
            } else if let Some(vx_expr) = converter.try_convert(&remapped, table_schema)?
                && is_infallible(&vx_expr)
            {
                let mut cols: Vec<FieldId> = collect_columns(&remapped)
                    .into_iter()
                    .filter_map(|c| {
                        let idx = c.index();
                        (idx < table_schema.fields().len()).then_some(FieldId(idx))
                    })
                    .collect();
                cols.sort_unstable();
                cols.dedup();
                let pred = PushedPredicate::new(vx_expr, cols);
                if !new_parent_preds.contains(&pred) {
                    new_parent_preds.push(pred);
                }
                statuses.push(PushedDown::Yes);
                updated = true;
            } else {
                statuses.push(PushedDown::No);
            }
        }

        if !updated {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                statuses,
            ));
        }

        let new_exec = Arc::new(Self::new(
            Arc::clone(&self.schema),
            self.properties.eq_properties.clone(),
            self.out_partitions,
            Arc::clone(&self.source),
            self.list_path.clone(),
            self.null_handling,
            new_parent_preds,
            new_dynamic,
            self.element_filter_exprs.clone(),
            self.post_filter_exprs.clone(),
            self.scan_projection.clone(),
            self.post_transform.clone(),
            self.output_col_to_parent_table_expr.clone(),
        )) as Arc<dyn ExecutionPlan>;

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(statuses)
                .with_updated_node(new_exec),
        )
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let _ = self.telemetry();
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.out_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalUnnestExec with {} partitions",
                self.out_partitions
            )));
        }

        let ticket = self.attach_run(&context, partition);
        let exec_clone = self.clone_for_stream();
        let out_schema = Arc::clone(&self.schema);
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let counters = Arc::clone(&self.global_counters);
        let last_tel = Arc::clone(&self.last_telemetry);

        let stream_fut = async move {
            let state = ticket
                .run
                .init
                .get_or_try_init(|| exec_clone.init_shared_state())
                .await?;
            let maybe_scan = state.scan.lock().clone();
            let inner = maybe_scan.map(|scan| {
                let dtype = vortex_array::dtype::DType::Null; // exec_clone.schema.as_ref());
                let exec_ctx = vortex_array::ExecutionCtx::new(scan.session().clone());
                let ps = scandal_tokio::ScanArrayStream::new(scan, Arc::clone(&state.pump), dtype);
                crate::exec::arrow_stream::ScandalArrowStream::new(
                    ps,
                    Arc::clone(&exec_clone.schema),
                    exec_ctx,
                )
            });
            let done = inner.is_none();
            Ok::<ScandalUnnestPartitionStream, DataFusionError>(ScandalUnnestPartitionStream {
                inner,
                ticket,
                schema: Arc::clone(&exec_clone.schema),
                post_transform: exec_clone.post_transform,
                last_telemetry: last_tel,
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

struct ScandalUnnestPartitionStream {
    inner: Option<crate::exec::arrow_stream::ScandalArrowStream>,
    ticket: UnnestRunTicket,
    schema: SchemaRef,
    post_transform: Option<PostUnnestTransform>,
    last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
    baseline: BaselineMetrics,
    counters: Arc<GlobalScanCounters>,
    done: bool,
}

impl ScandalUnnestPartitionStream {
    fn sync_telemetry(&self) {
        if let Some(state) = self.ticket.run.init.get() {
            let scan = state.telemetry();
            let pump = state.pump.metrics();
            self.counters.sync_from(&scan, &pump);
            *self.last_telemetry.lock() = Some(ScandalExecTelemetry { scan, pump });
        }
    }
}

impl Stream for ScandalUnnestPartitionStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            this.inner = None;
            return Poll::Ready(None);
        }
        loop {
            let Some(inner) = this.inner.as_mut() else {
                this.done = true;
                return Poll::Ready(None);
            };
            match Pin::new(&mut *inner).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.done = true;
                    this.inner = None;
                    this.sync_telemetry();
                    this.baseline.done();
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(err))) => {
                    this.done = true;
                    this.inner = None;
                    this.sync_telemetry();
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(Some(Ok(raw_batch))) => {
                    if raw_batch.num_rows() == 0 {
                        continue;
                    }
                    let converted = finalize_unnest_record_batch(
                        raw_batch,
                        &this.schema,
                        this.post_transform.as_ref(),
                    );
                    match converted {
                        Ok(rb) if rb.num_rows() == 0 => {}
                        Ok(rb) => {
                            this.baseline.output_rows().add(rb.num_rows());
                            return Poll::Ready(Some(Ok(rb)));
                        }
                        Err(e) => {
                            this.done = true;
                            this.inner = None;
                            this.sync_telemetry();
                            return Poll::Ready(Some(Err(e)));
                        }
                    }
                }
            }
        }
    }
}

impl RecordBatchStream for ScandalUnnestPartitionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Drop for ScandalUnnestPartitionStream {
    fn drop(&mut self) {
        self.inner = None;
        self.sync_telemetry();
        self.ticket.release(!self.done);
    }
}

fn reconcile_exact_schema(batch: RecordBatch, target_schema: &SchemaRef) -> DFResult<RecordBatch> {
    let num_rows = batch.num_rows();
    if target_schema.fields().is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(target_schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )
        .map_err(DataFusionError::from);
    }
    if batch.num_columns() != target_schema.fields().len() {
        return Err(DataFusionError::Internal(format!(
            "ScandalUnnestExec column count mismatch: batch has {}, target schema has {}",
            batch.num_columns(),
            target_schema.fields().len()
        )));
    }
    if batch.schema().as_ref() == target_schema.as_ref() {
        return Ok(batch);
    }
    let mut cols: Vec<ArrowArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for (idx, field) in target_schema.fields().iter().enumerate() {
        cols.push(reconcile_column_array(batch.column(idx), field.as_ref())?);
    }
    RecordBatch::try_new_with_options(
        Arc::clone(target_schema),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(DataFusionError::from)
}

fn finalize_unnest_record_batch(
    batch: RecordBatch,
    target_schema: &SchemaRef,
    post_transform: Option<&PostUnnestTransform>,
) -> DFResult<RecordBatch> {
    if let Some(post) = post_transform {
        let mut raw_batch = reconcile_exact_schema(batch, &post.raw_schema)?;
        if let Some(pred) = &post.residual_filter {
            raw_batch = batch_filter(&raw_batch, pred)?;
            if raw_batch.num_rows() == 0 {
                return Ok(RecordBatch::new_empty(Arc::clone(target_schema)));
            }
        }
        let projected = post.projector.project_batch(&raw_batch)?;
        return reconcile_exact_schema(projected, target_schema);
    }
    reconcile_exact_schema(batch, target_schema)
}
