//! DataFusion 56 [`ExecutionPlan`] (`ScandalSortedProbeExec`, `#[cfg(feature = "probe")]`)
//! executing `LeftSemi` / `RightSemi` (`MatchMode::Include`) and `LeftAnti` / `RightAnti`
//! (`MatchMode::Exclude`) joins against a sorted [`ScandalExec`] via [`SortedProbe`].

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, Int64Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_input_stream,
};
use futures::TryStreamExt;
use futures::future::try_join_all;
use parking_lot::Mutex;

use scandal::kernel::{ProbeKey, SortDirection, SortOrder, ZoneKeySpan};
use scandal::operator::probe::{MatchMode, SortedProbe, SortedProbeProgress, SortedProbeStats};
use scandal::plan::{ColumnSelection, FieldOrdinal};

use scandal_tokio::IoPumpMetrics;
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_session::VortexSession;

mod build;
mod cached;
mod nan;

use self::build::ProbeExecution;
use crate::exec::ScandalExec;
use crate::exec::arrow_stream::RowExport;
use crate::provider::{TableIo, vortex_to_df_err};

/// Telemetry snapshot recorded by [`ScandalSortedProbeExec`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ScandalSortedProbeTelemetry {
    /// Total zones skipped in 0 leaf I/O by `ZoneGallop`.
    pub zones_skipped: u64,
    /// Total candidate zones probed.
    pub zones_probed: u64,
    /// Total key-column I/O requests issued.
    pub key_io_requests: u64,
    /// Total payload-column I/O requests issued.
    pub payload_io_requests: u64,
    /// Pump GETs during the probe interval. Concurrent scans can contribute.
    pub physical_gets: u64,
    /// Bytes returned to the pump during the same interval.
    pub bytes_read: u64,
}

#[derive(Debug)]
struct SharedProbeCounters {
    zones_skipped: AtomicU64,
    zones_probed: AtomicU64,
    key_io_requests: AtomicU64,
    payload_io_requests: AtomicU64,
    physical_gets: AtomicU64,
    bytes_read: AtomicU64,
    m_skipped: Count,
    m_probed: Count,
    m_gets: Count,
    m_bytes: Count,
}

impl SharedProbeCounters {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            zones_skipped: AtomicU64::new(0),
            zones_probed: AtomicU64::new(0),
            key_io_requests: AtomicU64::new(0),
            payload_io_requests: AtomicU64::new(0),
            physical_gets: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            m_skipped: MetricBuilder::new(metrics).global_counter("zones_skipped"),
            m_probed: MetricBuilder::new(metrics).global_counter("zones_probed"),
            m_gets: MetricBuilder::new(metrics).global_counter("physical_gets"),
            m_bytes: MetricBuilder::new(metrics).global_counter("bytes_read"),
        }
    }

    fn record_partition(&self, stats: SortedProbeStats) {
        let skipped = u64::try_from(stats.zones_skipped).unwrap_or(u64::MAX);
        let probed = u64::try_from(stats.zones_probed).unwrap_or(u64::MAX);
        let key_io = u64::try_from(stats.key_io_requests).unwrap_or(u64::MAX);
        let pay_io = u64::try_from(stats.payload_io_requests).unwrap_or(u64::MAX);
        self.zones_skipped.fetch_add(skipped, Ordering::AcqRel);
        self.zones_probed.fetch_add(probed, Ordering::AcqRel);
        self.key_io_requests.fetch_add(key_io, Ordering::AcqRel);
        self.payload_io_requests.fetch_add(pay_io, Ordering::AcqRel);
        self.m_skipped.add(stats.zones_skipped);
        self.m_probed.add(stats.zones_probed);
    }

    fn record_pump(&self, pump: IoPumpMetrics) {
        // All partitions observe cumulative totals from one pump. A delayed
        // partition can report an older snapshot after a newer one.
        let publish = |peak: &AtomicU64, counter: &Count, observed: u64| {
            let prev = peak.fetch_max(observed, Ordering::AcqRel);
            let delta = observed.saturating_sub(prev);
            if delta > 0 {
                counter.add(usize::try_from(delta).unwrap_or(usize::MAX));
            }
        };
        publish(&self.physical_gets, &self.m_gets, pump.physical_gets);
        publish(&self.bytes_read, &self.m_bytes, pump.bytes_read);
    }

    fn snapshot(&self) -> ScandalSortedProbeTelemetry {
        ScandalSortedProbeTelemetry {
            zones_skipped: self.zones_skipped.load(Ordering::Acquire),
            zones_probed: self.zones_probed.load(Ordering::Acquire),
            key_io_requests: self.key_io_requests.load(Ordering::Acquire),
            payload_io_requests: self.payload_io_requests.load(Ordering::Acquire),
            physical_gets: self.physical_gets.load(Ordering::Acquire),
            bytes_read: self.bytes_read.load(Ordering::Acquire),
        }
    }
}

#[derive(Debug)]
struct TypedPreparedProbe<K: ProbeKey> {
    keys: Arc<[K]>,
    partition_probes: Vec<Mutex<VecDeque<SortedProbe<K>>>>,
    io: TableIo,
}

#[derive(Debug)]
enum PreparedProbe {
    Empty,
    I64(TypedPreparedProbe<i64>),
    I32(TypedPreparedProbe<i32>),
    U64(TypedPreparedProbe<u64>),
    F64(TypedPreparedProbe<f64>),
    Native { join: Arc<dyn ExecutionPlan> },
    Bytes(TypedPreparedProbe<Vec<u8>>),
}

/// DataFusion 56 [`ExecutionPlan`] executing semi/anti-joins over a sorted [`ScandalExec`] via [`SortedProbe`].
///
/// Each partition can execute once. Use DataFusion's `reset_plan_states` to run the plan again,
/// so its build child also gets a fresh execution.
#[derive(Debug)]
pub struct ScandalSortedProbeExec {
    build: Arc<ProbeBuild>,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    execution: Arc<ProbeExecution>,
}

#[derive(Debug)]
struct ProbeBuild {
    key_input: Arc<dyn ExecutionPlan>,
    key_expr: Arc<dyn PhysicalExpr>,
    probe_source: Arc<ScandalExec>,
    native_probe: OnceLock<Arc<ScandalExec>>,
    probe_key_col: FieldOrdinal,
    sort_order: SortOrder,
    match_mode: MatchMode,
    null_aware: bool,
    final_table_projection: Vec<usize>,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    output_schema: SchemaRef,
    output_partitions: usize,
    counters: Arc<SharedProbeCounters>,
}

impl ScandalSortedProbeExec {
    /// Creates a new [`ScandalSortedProbeExec`].
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        key_input: Arc<dyn ExecutionPlan>,
        key_expr: Arc<dyn PhysicalExpr>,
        probe_source: Arc<ScandalExec>,
        probe_key_col: FieldOrdinal,
        sort_order: SortOrder,
        match_mode: MatchMode,
        null_aware: bool,
        final_table_projection: Vec<usize>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> DFResult<Self> {
        let mut sorted_unique = final_table_projection.clone();
        sorted_unique.sort_unstable();
        sorted_unique.dedup();
        let mut perm_vec = Vec::with_capacity(final_table_projection.len());
        for &idx in &final_table_projection {
            let pos = sorted_unique.binary_search(&idx).unwrap_or(0);
            perm_vec.push(pos);
        }
        let is_identity_perm = final_table_projection.len() == sorted_unique.len()
            && perm_vec.iter().enumerate().all(|(i, &p)| i == p);
        let partitions = output_partitions.max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(SharedProbeCounters::new(&metrics));
        Ok(Self {
            build: Arc::new(ProbeBuild {
                key_input,
                key_expr,
                probe_source,
                native_probe: OnceLock::new(),
                probe_key_col,
                sort_order,
                match_mode,
                null_aware,
                final_table_projection,
                col_perm: Arc::from(perm_vec),
                is_identity_perm,
                output_schema,
                output_partitions: partitions,
                counters,
            }),
            cache,
            metrics,
            execution: Arc::new(ProbeExecution::new(partitions)),
        })
    }

    /// Returns whether a key column Arrow [`DataType`] is supported by [`ScandalSortedProbeExec`].
    #[must_use]
    pub const fn supports_key_type(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Int64
                | DataType::Int32
                | DataType::Date32
                | DataType::UInt64
                | DataType::Float64
                | DataType::Utf8
                | DataType::Utf8View
        )
    }

    /// Configured [`MatchMode`] (`Include` semi-join vs `Exclude` anti-join).
    #[must_use]
    pub fn match_mode(&self) -> MatchMode {
        self.build.match_mode
    }

    /// Live [`ScandalSortedProbeTelemetry`] snapshot.
    #[must_use]
    pub fn telemetry(&self) -> ScandalSortedProbeTelemetry {
        self.sync_native_reads();
        self.build.counters.snapshot()
    }
}

impl ProbeBuild {
    async fn init_shared_probe(&self, context: Arc<TaskContext>) -> DFResult<PreparedProbe> {
        let key_batches = collect_all_partitions(&self.key_input, &context).await?;
        let key_dt = self
            .probe_source
            .table_schema()
            .fields()
            .get(self.probe_key_col.0)
            .ok_or_else(|| DataFusionError::Internal("probe_key_col out of bounds".to_string()))?
            .data_type()
            .clone();

        match key_dt {
            DataType::Int64 => {
                let (keys, has_null) = extract_sorted_keys_i64(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<i64>(keys, has_null, &context)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::I64))
            }
            DataType::Int32 | DataType::Date32 => {
                let (keys, has_null) = extract_sorted_keys_i32(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<i32>(keys, has_null, &context)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::I32))
            }
            DataType::UInt64 => {
                let (keys, has_null) = extract_sorted_keys_u64(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<u64>(keys, has_null, &context)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::U64))
            }
            DataType::Float64 => {
                let (keys, has_null) = extract_sorted_keys_f64(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                if keys.iter().any(|v| v.is_nan()) {
                    // The sorted kernel treats all NaNs alike. DataFusion preserves their
                    // signs and payloads. Reuse the evaluated keys, including volatile ones.
                    if self.match_mode == MatchMode::Exclude && self.null_aware && has_null {
                        return Ok(PreparedProbe::Empty);
                    }
                    return self.nan_probe(keys);
                }
                Ok(self
                    .prepare_typed_probe::<f64>(keys, has_null, &context)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::F64))
            }
            DataType::Utf8 | DataType::Utf8View => {
                let (keys, has_null) = extract_sorted_keys_bytes(
                    &key_batches,
                    &self.key_expr,
                    self.sort_order.direction,
                )?;
                Ok(self
                    .prepare_typed_probe::<Vec<u8>>(keys, has_null, &context)
                    .await?
                    .map_or(PreparedProbe::Empty, PreparedProbe::Bytes))
            }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported SortedProbe key DataType: {other:?}"
            ))),
        }
    }

    async fn prepare_typed_probe<K: ProbeKey + 'static>(
        &self,
        sorted_keys: Vec<K>,
        build_has_null: bool,
        context: &TaskContext,
    ) -> DFResult<Option<TypedPreparedProbe<K>>> {
        // SQL `NOT IN` (`MatchMode::Exclude` + `null_aware`): any NULL in the right-hand subquery
        // makes `x NOT IN (..., NULL)` evaluate to UNKNOWN -> 0 surviving rows globally!
        if self.match_mode == MatchMode::Exclude && self.null_aware && build_has_null {
            return Ok(None);
        }
        // Empty key set on `Include` semi-join matches 0 rows in 0 I/O!
        if self.match_mode == MatchMode::Include && sorted_keys.is_empty() {
            return Ok(None);
        }

        let src_cfg = self.probe_source.config();
        let storage = self.probe_source.storage();
        let io = storage.io_for_task(src_cfg, src_cfg.effective_coalesce(storage), Some(context));
        self.probe_source.table().bind_for_execution(&io)?;

        // When final projection is empty (e.g. `SELECT COUNT(*) FROM sorted_fact WHERE k IN (...)`),
        // project `probe_key_col` inside `SortedProbe` so batch row counts are preserved, and
        // `reconcile_batch` projects down to 0 columns with `RecordBatchOptions::with_row_count`.
        let proj_ids: Vec<FieldOrdinal> = if self.final_table_projection.is_empty() {
            vec![self.probe_key_col]
        } else {
            self.final_table_projection
                .iter()
                .copied()
                .map(FieldOrdinal)
                .collect()
        };
        let proj_mask = ColumnSelection::from_indices(proj_ids);
        let target_parts = self.output_partitions.max(1);
        // An unopened file opens as the probe plans it, reading the footer alone: planning reads
        // the key's finest zones, which the probe asks for in its request.
        let all_probes = self
            .plan_table_probes::<K>(
                self.probe_source.table().plan(),
                &proj_mask,
                &sorted_keys,
                src_cfg.target_morsel_rows,
                target_parts,
                &io,
            )
            .await?;

        let mut queues: Vec<VecDeque<SortedProbe<K>>> =
            (0..target_parts).map(|_| VecDeque::new()).collect();
        let total_probes = all_probes.len();
        for (idx, probe) in all_probes.into_iter().enumerate() {
            let p = if total_probes <= target_parts {
                idx
            } else {
                idx * target_parts / total_probes
            };
            queues[p.min(target_parts - 1)].push_back(probe);
        }

        self.counters.record_pump(io.metrics());

        Ok(Some(TypedPreparedProbe {
            keys: Arc::from(sorted_keys),
            io,
            partition_probes: queues.into_iter().map(Mutex::new).collect(),
        }))
    }
}

impl DisplayAs for ScandalSortedProbeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key_name = self
            .build
            .probe_source
            .table_schema()
            .fields()
            .get(self.build.probe_key_col.0)
            .map_or("?", |fl| fl.name().as_str());
        write!(
            f,
            "ScandalSortedProbeExec: format={}, mode={:?}, key={key_name}({:?})",
            self.build.probe_source.format_names(),
            self.build.match_mode,
            self.build.sort_order.direction
        )
    }
}

impl ExecutionPlan for ScandalSortedProbeExec {
    fn name(&self) -> &'static str {
        "ScandalSortedProbeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.build.key_input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        f(&self.build.key_expr)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "ScandalSortedProbeExec expects 1 child (key_input), got {}",
                children.len()
            )));
        }
        let next_key_input = children.remove(0);
        Ok(Arc::new(Self::try_new(
            next_key_input,
            Arc::clone(&self.build.key_expr),
            Arc::clone(&self.build.probe_source),
            self.build.probe_key_col,
            self.build.sort_order,
            self.build.match_mode,
            self.build.null_aware,
            self.build.final_table_projection.clone(),
            Arc::clone(&self.build.output_schema),
            self.build.output_partitions,
        )?))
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

    fn repartitioned(
        &self,
        target_partitions: usize,
        _config: &ConfigOptions,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let next_p = target_partitions.max(1);
        if next_p == self.build.output_partitions {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self::try_new(
            Arc::clone(&self.build.key_input),
            Arc::clone(&self.build.key_expr),
            Arc::clone(&self.build.probe_source),
            self.build.probe_key_col,
            self.build.sort_order,
            self.build.match_mode,
            self.build.null_aware,
            self.build.final_table_projection.clone(),
            Arc::clone(&self.build.output_schema),
            next_p,
        )?)))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.build.output_schema)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.sync_native_reads();
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.build.output_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalSortedProbeExec with {} partitions",
                self.build.output_partitions
            )));
        }
        let out_schema = Arc::clone(&self.build.output_schema);
        let spec = Arc::clone(&self.build);
        let execution = Arc::clone(&self.execution);
        let build = execution.claim(partition, &spec, &context)?;
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let batch_size = context.session_config().batch_size();
        let split_metrics =
            datafusion::physical_plan::metrics::SplitMetrics::new(&self.metrics, partition);
        let output_baseline = baseline.clone();
        let stream_fut = async move {
            let prepared = execution.start(build).await?;
            let session = spec.probe_source.vortex_session().clone();
            let out_schema_inner = Arc::clone(&spec.output_schema);
            let col_perm = Arc::clone(&spec.col_perm);
            let is_id = spec.is_identity_perm;
            let counters = Arc::clone(&spec.counters);

            let s: SendableRecordBatchStream = match prepared.as_ref() {
                PreparedProbe::Empty => {
                    baseline.done();
                    Box::pin(RecordBatchStreamAdapter::new(
                        out_schema_inner,
                        futures::stream::empty(),
                    ))
                }
                PreparedProbe::Native { join } => {
                    spec.native_partition(join, partition, context)?
                }
                PreparedProbe::I64(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::I32(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::U64(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::F64(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
                PreparedProbe::Bytes(tp) => build_partition_probe_stream(
                    tp,
                    partition,
                    session,
                    out_schema_inner,
                    col_perm,
                    is_id,
                    counters,
                    baseline,
                ),
            };
            Ok::<_, DataFusionError>(s)
        };
        let batches = RecordBatchStreamAdapter::new(
            Arc::clone(&out_schema),
            futures::stream::once(stream_fut).try_flatten(),
        );
        let split = datafusion::physical_plan::stream::BatchSplitStream::new(
            Box::pin(batches),
            batch_size,
            split_metrics,
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::TryStreamExt::inspect_ok(split, move |batch| {
                output_baseline.record_output(batch.num_rows());
            }),
        )))
    }
}

struct PartitionStreamState<K: ProbeKey> {
    keys: Arc<[K]>,
    queue: VecDeque<SortedProbe<K>>,
    active: Option<SortedProbe<K>>,
    // Keep the routes alive through cancellation of the probes above.
    io: TableIo,
    exec_ctx: vortex_array::ExecutionCtx,
    export_opts: ArrowExportOptions,
    rows: RowExport,
    counters: Arc<SharedProbeCounters>,
    baseline: BaselineMetrics,
    agg_stats: SortedProbeStats,
}

impl<K: ProbeKey> PartitionStreamState<K> {
    fn finish_probe(&mut self) {
        if let Some(probe) = self.active.take() {
            let stats = probe.stats();
            self.agg_stats.zones_skipped += stats.zones_skipped;
            self.agg_stats.zones_probed += stats.zones_probed;
            self.agg_stats.key_io_requests += stats.key_io_requests;
            self.agg_stats.payload_io_requests += stats.payload_io_requests;
            self.agg_stats.rows_emitted += stats.rows_emitted;
        }
    }
}

impl<K: ProbeKey> Drop for PartitionStreamState<K> {
    fn drop(&mut self) {
        self.finish_probe();
        self.counters.record_partition(self.agg_stats);
        self.counters.record_pump(self.io.metrics());
        self.baseline.done();
    }
}

#[expect(clippy::too_many_arguments)]
fn build_partition_probe_stream<K: ProbeKey + Send + Sync + 'static>(
    tp: &TypedPreparedProbe<K>,
    partition: usize,
    session: VortexSession,
    out_schema: SchemaRef,
    col_perm: Arc<[usize]>,
    is_identity_perm: bool,
    counters: Arc<SharedProbeCounters>,
    baseline: BaselineMetrics,
) -> SendableRecordBatchStream {
    let queue = tp
        .partition_probes
        .get(partition)
        .map_or_else(VecDeque::new, |m| std::mem::take(&mut *m.lock()));
    if queue.is_empty() {
        baseline.done();
        return Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::stream::empty(),
        ));
    }
    let state = PartitionStreamState {
        keys: Arc::clone(&tp.keys),
        io: tp.io.clone(),
        queue,
        active: None,
        exec_ctx: session.create_execution_ctx(),
        export_opts: ArrowExportOptions::default().with(CompactBuffers(false)),
        rows: RowExport::new(
            Arc::clone(&out_schema),
            col_perm,
            is_identity_perm,
            &session,
        ),
        counters,
        baseline,
        agg_stats: SortedProbeStats::default(),
    };
    let stream = futures::stream::try_unfold(state, |mut st| async move {
        loop {
            if st.active.is_none() {
                if let Some(mut next_probe) = st.queue.pop_front() {
                    next_probe.push_input(&st.keys).map_err(vortex_to_df_err)?;
                    next_probe.finish_input();
                    st.active = Some(next_probe);
                } else {
                    return Ok(None);
                }
            }

            let Some(ref mut probe) = st.active else {
                continue;
            };
            match probe.step().map_err(vortex_to_df_err)? {
                SortedProbeProgress::Compute(work) => {
                    st.io.pump.kick();
                    let result = work.execute_with(&mut st.exec_ctx);
                    probe.complete(result).map_err(vortex_to_df_err)?;
                }
                SortedProbeProgress::Blocked(waiter) => {
                    st.io.pump.kick();
                    waiter.wait().await;
                }
                SortedProbeProgress::NeedInput => {
                    return Err(DataFusionError::Internal(
                        "sorted probe requested keys after finish_input".to_owned(),
                    ));
                }
                SortedProbeProgress::Yield => {
                    st.io.pump.kick();
                    tokio::task::yield_now().await;
                }
                SortedProbeProgress::Done => {
                    st.finish_probe();
                    // Even an unbounded wave can finish without a batch.
                    // Give the host a turn before starting another root.
                    if !st.queue.is_empty() {
                        tokio::task::yield_now().await;
                    }
                }
                SortedProbeProgress::Batch(arr) => {
                    if arr.is_empty() {
                        continue;
                    }
                    let reconciled = st.rows.export(arr, &st.export_opts, &mut st.exec_ctx)?;
                    return Ok(Some((reconciled, st)));
                }
            }
        }
    });
    Box::pin(RecordBatchStreamAdapter::new(out_schema, stream))
}

fn slice_and_rebase_spans<K: ProbeKey>(
    spans: &[(Range<u64>, ZoneKeySpan<K>)],
    window: Range<u64>,
) -> Vec<(Range<u64>, ZoneKeySpan<K>)> {
    let start_idx = spans.partition_point(|(r, _)| r.end <= window.start);
    let mut out = Vec::new();
    for (r, sp) in &spans[start_idx..] {
        if r.start >= window.end {
            break;
        }
        let lo = r.start.max(window.start) - window.start;
        let hi = r.end.min(window.end) - window.start;
        if lo < hi {
            out.push((lo..hi, sp.clone()));
        }
    }
    out
}

async fn collect_all_partitions(
    plan: &Arc<dyn ExecutionPlan>,
    context: &Arc<TaskContext>,
) -> DFResult<Vec<RecordBatch>> {
    let p_count = plan.properties().partitioning.partition_count();
    let futs = (0..p_count).map(|p| {
        let plan_c = Arc::clone(plan);
        let ctx_c = Arc::clone(context);
        async move {
            let mut stream = execute_input_stream(Arc::clone(&plan_c), plan_c.schema(), p, ctx_c)?;
            let mut part_batches = Vec::new();
            while let Some(batch) = stream.try_next().await? {
                if batch.num_rows() > 0 {
                    part_batches.push(batch);
                }
            }
            Ok::<Vec<RecordBatch>, DataFusionError>(part_batches)
        }
    });
    let per_part = try_join_all(futs).await?;
    Ok(per_part.into_iter().flatten().collect())
}

fn eval_key_array(
    batch: &RecordBatch,
    expr: &Arc<dyn PhysicalExpr>,
) -> DFResult<arrow_array::ArrayRef> {
    let cv = expr.evaluate(batch)?;
    cv.into_array(batch.num_rows())
}

fn sort_and_dedup<K: ProbeKey + Ord>(keys: &mut Vec<K>, dir: SortDirection) {
    match dir {
        SortDirection::Ascending => keys.sort_unstable(),
        SortDirection::Descending => keys.sort_unstable_by(|a, b| b.cmp(a)),
    }
    keys.dedup();
}

fn extract_sorted_keys_i64(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<i64>, bool)> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut keys = Vec::with_capacity(total_rows);
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        let arr = if raw.data_type() == &DataType::Int64 {
            raw
        } else {
            arrow_cast::cast(raw.as_ref(), &DataType::Int64).map_err(DataFusionError::from)?
        };
        let prim = arr.as_primitive::<Int64Type>();
        if arr.null_count() == 0 {
            keys.extend_from_slice(prim.values());
        } else {
            has_null = true;
            for i in 0..prim.len() {
                if prim.is_valid(i) {
                    keys.push(prim.value(i));
                }
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

fn extract_sorted_keys_i32(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<i32>, bool)> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut keys = Vec::with_capacity(total_rows);
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        if raw.data_type() == &DataType::Date32 {
            let prim = raw.as_primitive::<Date32Type>();
            if raw.null_count() == 0 {
                keys.extend_from_slice(prim.values());
            } else {
                has_null = true;
                for i in 0..prim.len() {
                    if prim.is_valid(i) {
                        keys.push(prim.value(i));
                    }
                }
            }
        } else {
            let arr = if raw.data_type() == &DataType::Int32 {
                raw
            } else {
                arrow_cast::cast(raw.as_ref(), &DataType::Int32).map_err(DataFusionError::from)?
            };
            let prim = arr.as_primitive::<Int32Type>();
            if arr.null_count() == 0 {
                keys.extend_from_slice(prim.values());
            } else {
                has_null = true;
                for i in 0..prim.len() {
                    if prim.is_valid(i) {
                        keys.push(prim.value(i));
                    }
                }
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

fn extract_sorted_keys_u64(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<u64>, bool)> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut keys = Vec::with_capacity(total_rows);
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        let arr = if raw.data_type() == &DataType::UInt64 {
            raw
        } else {
            arrow_cast::cast(raw.as_ref(), &DataType::UInt64).map_err(DataFusionError::from)?
        };
        let prim = arr.as_primitive::<UInt64Type>();
        if arr.null_count() == 0 {
            keys.extend_from_slice(prim.values());
        } else {
            has_null = true;
            for i in 0..prim.len() {
                if prim.is_valid(i) {
                    keys.push(prim.value(i));
                }
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

fn extract_sorted_keys_f64(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<f64>, bool)> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut keys = Vec::with_capacity(total_rows);
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        let arr = if raw.data_type() == &DataType::Float64 {
            raw
        } else {
            arrow_cast::cast(raw.as_ref(), &DataType::Float64).map_err(DataFusionError::from)?
        };
        let prim = arr.as_primitive::<Float64Type>();
        if arr.null_count() == 0 {
            keys.extend_from_slice(prim.values());
        } else {
            has_null = true;
            for i in 0..prim.len() {
                if prim.is_valid(i) {
                    keys.push(prim.value(i));
                }
            }
        }
    }
    keys.sort_unstable_by(|a, b| match dir {
        SortDirection::Ascending => a.total_cmp(b),
        SortDirection::Descending => b.total_cmp(a),
    });
    keys.dedup_by(|a, b| a.to_bits() == b.to_bits());
    Ok((keys, has_null))
}

fn extract_sorted_keys_bytes(
    batches: &[RecordBatch],
    expr: &Arc<dyn PhysicalExpr>,
    dir: SortDirection,
) -> DFResult<(Vec<Vec<u8>>, bool)> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(total_rows);
    let mut has_null = false;
    for b in batches {
        let raw = eval_key_array(b, expr)?;
        if raw.data_type() == &DataType::Utf8View {
            let sv = raw.as_string_view();
            if raw.null_count() == 0 {
                keys.extend((0..sv.len()).map(|i| sv.value(i).as_bytes().to_vec()));
            } else {
                has_null = true;
                for i in 0..sv.len() {
                    if sv.is_valid(i) {
                        keys.push(sv.value(i).as_bytes().to_vec());
                    }
                }
            }
        } else {
            let arr = if raw.data_type() == &DataType::Utf8 {
                raw
            } else {
                arrow_cast::cast(raw.as_ref(), &DataType::Utf8).map_err(DataFusionError::from)?
            };
            let s = arr.as_string::<i32>();
            if arr.null_count() == 0 {
                keys.extend((0..s.len()).map(|i| s.value(i).as_bytes().to_vec()));
            } else {
                has_null = true;
                for i in 0..s.len() {
                    if s.is_valid(i) {
                        keys.push(s.value(i).as_bytes().to_vec());
                    }
                }
            }
        }
    }
    sort_and_dedup(&mut keys, dir);
    Ok((keys, has_null))
}

#[cfg(test)]
mod tests {
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use scandal_tokio::IoPumpMetrics;

    use super::SharedProbeCounters;

    #[test]
    fn concurrent_partitions_publish_each_pump_increment_once() {
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = SharedProbeCounters::new(&metrics);
        // Partitions can retire out of order. Dispatch can also advance
        // before byte delivery, and several readers can see the same sample.
        for (physical_gets, bytes_read) in [(2, 0), (5, 100), (3, 30), (5, 100), (5, 130)] {
            counters.record_pump(IoPumpMetrics {
                physical_gets,
                bytes_read,
                ..IoPumpMetrics::default()
            });
        }
        let totals = counters.snapshot();
        assert_eq!((totals.physical_gets, totals.bytes_read), (5, 130));
        let published = metrics.clone_inner();
        for (name, expected) in [("physical_gets", 5), ("bytes_read", 130)] {
            let value = published
                .iter()
                .find(|m| m.value().name() == name)
                .map(|m| m.value().as_usize());
            assert_eq!(value, Some(expected));
        }
    }
}
