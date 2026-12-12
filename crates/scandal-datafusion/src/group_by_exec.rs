//! DataFusion 56 [`ExecutionPlan`] (`ScandalGroupByExec`) executing compressed streaming partial
//! `GROUP BY` and `DISTINCT` (`Emit::GroupBy`) format-agnostically across Vortex, Parquet,
//! Iceberg, ORC, DuckDB, and Mixed tables backed by [`ScandalExec`].

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, RecordBatchOptions, UInt64Array,
};
use arrow_schema::SchemaRef;
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::ReplaceChildrenOptions;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, TryStreamExt};
use parking_lot::Mutex;
use scandal::compile::Blueprint;
use scandal::plan::{Emit, FieldId};
use scandal::scan::{OrderMode, Scan, ScanOptions};
use tokio::sync::OnceCell;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::Expression;

use crate::agg_exec::ScandalAggExpr;
use crate::exec::{
    ExecStreamTicket, GlobalScanCounters, OpenedPlan, ScandalExec, ScandalExecTelemetry,
    SharedScanState, StreamSlotTracker, build_plan_properties, reconcile_column_array,
};
use crate::expr::{OpenTimeDynamicPruning, PushedPredicate};
use crate::provider::vortex_to_df_err;

/// DataFusion 56 [`ExecutionPlan`] streaming compressed partial `GROUP BY` / `DISTINCT` batches
/// (`Emit::GroupBy`) across all DataFusion output partitions over [`ScandalExec`].
///
/// Exploits:
/// 1. 0-I/O constant-zone statistics folding,
/// 2. 0-codes `Plan::Dict` `DISTINCT` (`all_values_referenced`) across Vortex & Parquet dictionary columns,
/// 3. Zero-hash code-indexed `DictArray` accumulation across Vortex & Parquet dictionary columns,
/// 4. Low-cardinality primitive partial aggregation and exact streaming-partial fallback.
#[derive(Debug)]
pub struct ScandalGroupByExec {
    source: Arc<ScandalExec>,
    key_expr: Expression,
    key_col: Option<FieldId>,
    key_referenced_cols: Arc<[FieldId]>,
    aggs: Vec<ScandalAggExpr>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    shared_state: Arc<Mutex<Arc<OnceCell<SharedScanState>>>>,
    last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
    stream_slots: Arc<StreamSlotTracker>,
    metrics: ExecutionPlanMetricsSet,
    global_counters: Arc<GlobalScanCounters>,
}

impl ScandalGroupByExec {
    /// Constructs a new [`ScandalGroupByExec`] over `source`.
    #[must_use]
    pub fn new(
        source: Arc<ScandalExec>,
        key_expr: Expression,
        key_col: Option<FieldId>,
        key_referenced_cols: Arc<[FieldId]>,
        aggs: Vec<ScandalAggExpr>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> Self {
        let partitions = output_partitions.max(1);
        let cache = Arc::new(build_plan_properties(&output_schema, partitions));
        let metrics = ExecutionPlanMetricsSet::new();
        let global_counters = Arc::new(GlobalScanCounters::new(&metrics));
        Self {
            source,
            key_expr,
            key_col,
            key_referenced_cols,
            aggs,
            output_schema,
            output_partitions: partitions,
            cache,
            shared_state: Arc::new(Mutex::new(Arc::new(OnceCell::new()))),
            last_telemetry: Arc::new(Mutex::new(None)),
            stream_slots: Arc::new(StreamSlotTracker::default()),
            metrics,
            global_counters,
        }
    }

    /// Underlying [`ScandalExec`] source descriptor.
    #[must_use]
    pub const fn source(&self) -> &Arc<ScandalExec> {
        &self.source
    }

    /// Group-by key expression in `table_schema` coordinates.
    #[must_use]
    pub const fn key_expr(&self) -> &Expression {
        &self.key_expr
    }

    /// Lowered partial aggregate expressions (empty for `DISTINCT`).
    #[must_use]
    pub fn aggs(&self) -> &[ScandalAggExpr] {
        &self.aggs
    }

    /// Live telemetry snapshot (`HostScanTelemetry` + `IoPumpMetrics`).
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

    fn fresh_clone(&self) -> Self {
        Self::new(
            Arc::clone(&self.source),
            self.key_expr.clone(),
            self.key_col,
            Arc::clone(&self.key_referenced_cols),
            self.aggs.clone(),
            Arc::clone(&self.output_schema),
            self.output_partitions,
        )
    }

    fn compile_blueprint_for_dtype(
        &self,
        dtype: &DType,
        preds: &[PushedPredicate],
    ) -> DFResult<Arc<Blueprint>> {
        let bound_filter =
            PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
        let bound_key = self
            .key_expr
            .bind(dtype)
            .and_then(|b| b.optimize_recursive())
            .map_err(vortex_to_df_err)?;
        let mut requests = Vec::with_capacity(self.aggs.len() * 2);
        for agg in &self.aggs {
            agg.push_agg_requests(dtype, &mut requests)?;
        }
        Ok(Arc::new(Blueprint::compile_emit_with_session(
            bound_filter,
            Emit::GroupBy {
                keys: vec![bound_key],
                aggs: requests,
            },
            self.source.vortex_session(),
        )))
    }

    async fn init_shared_state(&self) -> DFResult<SharedScanState> {
        let fallback_schema_dtype = self
            .source
            .vortex_session()
            .arrow()
            .from_arrow_schema(self.source.table_schema().as_ref())
            .unwrap_or(DType::Null);
        let all_aggs_zone_foldable = self.aggs.iter().all(|a| {
            matches!(
                a,
                ScandalAggExpr::CountStar
                    | ScandalAggExpr::CountCol { .. }
                    | ScandalAggExpr::Min { .. }
                    | ScandalAggExpr::Max { .. }
                    | ScandalAggExpr::Sum { .. }
            )
        });
        let key_is_fixed_width = self
            .key_col
            .and_then(|col| {
                fallback_schema_dtype
                    .as_struct_fields_opt()
                    .and_then(|sf| sf.field_by_index(col.0))
            })
            .is_some_and(|dt| !matches!(dt, DType::Utf8(_) | DType::Binary(_)));
        let mut zone_cols = Vec::new();
        if key_is_fixed_width
            && all_aggs_zone_foldable
            && self.source.pushed_predicates().is_empty()
        {
            zone_cols.extend_from_slice(&self.key_referenced_cols);
            for agg in &self.aggs {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let extra_dict_cols: Vec<FieldId> = self.key_col.into_iter().collect();

        let OpenedPlan {
            root,
            request,
            scheduler,
            pump,
            ..
        } = self
            .source
            .open_plan_for_custom_blueprint(
                &zone_cols,
                &extra_dict_cols,
                false,
                &OpenTimeDynamicPruning::default(),
                |dt, preds| self.compile_blueprint_for_dtype(dt, preds),
            )
            .await?;

        let mut scan_options = ScanOptions::new().with_expected_workers(self.output_partitions);
        if let Some(kv) = self.source.kv_cache() {
            scan_options = scan_options.with_kv_cache(Arc::clone(kv));
        }
        let scan = Arc::new(
            Scan::open_with_scheduler(root, request, scheduler, OrderMode::Unordered)
                .with_options(scan_options)
                .with_session(self.source.vortex_session().clone()),
        );

        Ok(SharedScanState {
            scan: Mutex::new(Some(scan)),
            final_telemetry: Mutex::new(None),
            pump,
            announce_scope: Mutex::new(None),
        })
    }
}

impl DisplayAs for ScandalGroupByExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalGroupByExec: format={}, key={}, aggs={}, partitions={}",
            self.source.format_names(),
            self.key_expr,
            self.aggs.len(),
            self.output_partitions,
        )?;
        if !self.source.pushed_predicates().is_empty() {
            write!(f, ", filters={}", self.source.pushed_predicates().len())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ScandalGroupByExec {
    fn name(&self) -> &'static str {
        "ScandalGroupByExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalGroupByExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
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
                "ScandalGroupByExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.fresh_clone()))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.output_schema)))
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
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.output_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalGroupByExec with {} partitions",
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

        let exec_clone = Self {
            source: Arc::clone(&self.source),
            key_expr: self.key_expr.clone(),
            key_col: self.key_col,
            key_referenced_cols: Arc::clone(&self.key_referenced_cols),
            aggs: self.aggs.clone(),
            output_schema: Arc::clone(&self.output_schema),
            output_partitions: self.output_partitions,
            cache: Arc::clone(&self.cache),
            shared_state: Arc::new(Mutex::new(Arc::clone(&shared_state))),
            last_telemetry: Arc::clone(&self.last_telemetry),
            stream_slots: Arc::clone(&self.stream_slots),
            metrics: self.metrics.clone(),
            global_counters: Arc::clone(&self.global_counters),
        };

        let out_schema = Arc::clone(&self.output_schema);
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let counters = Arc::clone(&self.global_counters);

        let stream_fut = async move {
            let state = shared_state
                .get_or_try_init(|| exec_clone.init_shared_state())
                .await?;
            let maybe_scan = state.scan.lock().clone();
            let inner = maybe_scan.map(|scan| {
                let dtype = vortex_array::dtype::DType::Null; // exec_clone.output_schema.as_ref());
                let exec_ctx = vortex_array::ExecutionCtx::new(scan.session().clone());
                let ps = scandal_tokio::ScanArrayStream::new(scan, Arc::clone(&state.pump), dtype);
                crate::exec::arrow_stream::ScandalArrowStream::new(
                    ps,
                    Arc::clone(&exec_clone.output_schema),
                    exec_ctx,
                )
            });
            let done = inner.is_none();
            Ok::<ScandalGroupByPartitionStream, DataFusionError>(ScandalGroupByPartitionStream {
                inner,
                ticket,
                aggs: Arc::from(exec_clone.aggs),
                output_schema: Arc::clone(&exec_clone.output_schema),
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

struct ScandalGroupByPartitionStream {
    inner: Option<crate::exec::arrow_stream::ScandalArrowStream>,
    ticket: ExecStreamTicket,
    aggs: Arc<[ScandalAggExpr]>,
    output_schema: SchemaRef,
    baseline: BaselineMetrics,
    counters: Arc<GlobalScanCounters>,
    done: bool,
}

impl Stream for ScandalGroupByPartitionStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            this.inner = None;
            this.ticket.release(false);
            return Poll::Ready(None);
        }
        loop {
            let Some(inner) = this.inner.as_mut() else {
                this.done = true;
                this.ticket.release(false);
                return Poll::Ready(None);
            };
            match Pin::new(&mut *inner).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.done = true;
                    this.counters
                        .sync_from(&inner.telemetry(), &inner.pump_metrics());
                    this.baseline.done();
                    this.inner = None;
                    this.ticket.release(false);
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(err))) => {
                    this.done = true;
                    this.counters
                        .sync_from(&inner.telemetry(), &inner.pump_metrics());
                    this.inner = None;
                    this.ticket.release(true);
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(Some(Ok(raw_batch))) => {
                    if raw_batch.num_rows() == 0 {
                        continue;
                    }
                    let converted = convert_raw_group_by_record_batch(
                        &raw_batch,
                        &this.aggs,
                        &this.output_schema,
                    );
                    if let Ok(ref rb) = converted {
                        this.baseline.output_rows().add(rb.num_rows());
                    }
                    return Poll::Ready(Some(converted));
                }
            }
        }
    }
}

impl RecordBatchStream for ScandalGroupByPartitionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }
}

impl Drop for ScandalGroupByPartitionStream {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            self.counters
                .sync_from(&inner.telemetry(), &inner.pump_metrics());
            drop(inner);
        }
        self.ticket.release(!self.done);
    }
}

fn convert_raw_group_by_record_batch(
    raw_batch: &RecordBatch,
    aggs: &[ScandalAggExpr],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let num_rows = raw_batch.num_rows();
    if num_rows == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(output_schema)));
    }
    if raw_batch.num_columns() == 0 {
        return Err(DataFusionError::Internal(
            "Emit::GroupBy produced 0-column RecordBatch".to_string(),
        ));
    }

    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(output_schema.fields().len());
    columns.push(reconcile_column_array(
        raw_batch.column(0),
        output_schema.field(0),
    )?);

    let mut raw_idx = 1usize;
    let mut out_idx = 1usize;
    for agg in aggs {
        match agg {
            ScandalAggExpr::CountStar
            | ScandalAggExpr::CountCol { .. }
            | ScandalAggExpr::CountExpr { .. } => {
                let Some(cnt_col) = raw_batch.columns().get(raw_idx) else {
                    return Err(DataFusionError::Internal(
                        "Missing GroupBy count column".to_string(),
                    ));
                };
                let target_field = output_schema.field(out_idx);
                let arr: ArrowArrayRef =
                    if let Some(u64_arr) = cnt_col.as_any().downcast_ref::<UInt64Array>() {
                        if (u64_arr.values().iter().fold(0u64, |a, &v| a | v) >> 63) != 0 {
                            return Err(DataFusionError::Execution(
                                "COUNT overflowed i64".to_string(),
                            ));
                        }
                        Arc::new(Int64Array::new(
                            ScalarBuffer::from(u64_arr.values().inner().clone()),
                            u64_arr.nulls().cloned(),
                        ))
                    } else {
                        reconcile_column_array(cnt_col, target_field)?
                    };
                columns.push(arr);
                raw_idx += 1;
                out_idx += 1;
            }
            ScandalAggExpr::Min { .. }
            | ScandalAggExpr::MinExpr { .. }
            | ScandalAggExpr::Max { .. }
            | ScandalAggExpr::MaxExpr { .. }
            | ScandalAggExpr::Sum { .. }
            | ScandalAggExpr::SumExpr { .. } => {
                let Some(col) = raw_batch.columns().get(raw_idx) else {
                    return Err(DataFusionError::Internal(
                        "Missing GroupBy aggregate column".to_string(),
                    ));
                };
                columns.push(reconcile_column_array(col, output_schema.field(out_idx))?);
                raw_idx += 1;
                out_idx += 1;
            }
            ScandalAggExpr::AvgPartial { .. } => {
                let (Some(cnt_col), Some(sum_col)) = (
                    raw_batch.columns().get(raw_idx),
                    raw_batch.columns().get(raw_idx + 1),
                ) else {
                    return Err(DataFusionError::Internal(
                        "Missing GroupBy AVG partial columns".to_string(),
                    ));
                };
                let cnt_field = output_schema.field(out_idx);
                let cnt_arr: ArrowArrayRef = if cnt_field.is_nullable()
                    && let Some(u64_arr) = cnt_col.as_any().downcast_ref::<UInt64Array>()
                {
                    Arc::new(
                        u64_arr
                            .values()
                            .iter()
                            .map(|&c| (c > 0).then_some(c))
                            .collect::<UInt64Array>(),
                    )
                } else {
                    reconcile_column_array(cnt_col, cnt_field)?
                };
                columns.push(cnt_arr);
                columns.push(reconcile_column_array(
                    sum_col,
                    output_schema.field(out_idx + 1),
                )?);
                raw_idx += 2;
                out_idx += 2;
            }
            ScandalAggExpr::AvgSingle { .. } => {
                return Err(DataFusionError::Internal(
                    "Unexpected AvgSingle inside streaming partial ScandalGroupByExec".to_string(),
                ));
            }
        }
    }

    RecordBatch::try_new_with_options(
        Arc::clone(output_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(DataFusionError::from)
}
