//! DataFusion 56 [`ExecutionPlan`] (`ScandalAggExec`) executing ungrouped `COUNT(*)`, `COUNT(expr)`,
//! `MIN(expr)`, `MAX(expr)`, `SUM(expr)`, and `AVG(expr)` via open Vortex v3 `AggRequest` +
//! `AccumulatorRef` (`ScanAggState` + `Emit::Aggregate`), folding satisfied zones in 0 leaf I/O
//! and scanning only uncertain/fallback zones.

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use parking_lot::Mutex;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use tokio::sync::OnceCell;
use scandal::host::SharedIoPump;
use scandal::io::IoScheduler;
use scandal::plan::{
    AggRequest, AggregateFnRef, AggregateFnVTableExt, FieldId, IoCx, NumericalAggregateOpts, Plan,
    TotalOrderFloatExtremum, TotalOrderFloatOpts, ZoneMask,
};
use scandal::scan::{OrderMode, Scan, ScanAggState, ScanOptions};
use scandal::split::WindowedPlan;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::{count::Count as VxCount, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexError;
use vortex_expr::Expression;

use crate::exec::ScandalExec;
use crate::expr::{DynamicValue, PushedPredicate};
use crate::provider::{drive_with_pump, vortex_to_df_err};

/// Supported pushdown aggregate descriptor lowered onto [`ScandalAggExec`] and [`ScandalGroupByExec`](crate::ScandalGroupByExec).
#[derive(Clone, Debug)]
pub enum ScandalAggExpr {
    /// `COUNT(*)` / `COUNT(1)`.
    CountStar,
    /// `COUNT(col)` (non-distinct).
    CountCol {
        /// Unprojected table column index.
        col: FieldId,
    },
    /// `COUNT(expr)` over an arbitrary non-distinct scalar expression.
    CountExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldId]>,
    },
    /// `MIN(col)` with target Arrow output type.
    Min {
        /// Unprojected table column index.
        col: FieldId,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MIN(expr)` over an arbitrary scalar expression.
    MinExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldId]>,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MAX(col)` with target Arrow output type.
    Max {
        /// Unprojected table column index.
        col: FieldId,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MAX(expr)` over an arbitrary scalar expression.
    MaxExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldId]>,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `SUM(col)` with target Arrow output type (`Int64`, `UInt64`, or `Float64`).
    Sum {
        /// Unprojected table column index.
        col: FieldId,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `SUM(expr)` over an arbitrary scalar expression.
    SumExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldId]>,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `AVG(expr)` in `AggregateMode::Partial` (`[count: UInt64, sum: Float64]`).
    AvgPartial {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Direct top-level column if `expr` is a bare column (enabling 0-I/O zone folding).
        col: Option<FieldId>,
        /// Referenced top-level table columns.
        cols: Arc<[FieldId]>,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
    },
    /// `AVG(expr)` in `AggregateMode::Single` (`Float64`).
    AvgSingle {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Direct top-level column if `expr` is a bare column (enabling 0-I/O zone folding).
        col: Option<FieldId>,
        /// Referenced top-level table columns.
        cols: Arc<[FieldId]>,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
    },
}

impl ScandalAggExpr {
    /// Referenced direct single table column, if any.
    #[must_use]
    pub const fn column(&self) -> Option<FieldId> {
        match self {
            Self::CountStar
            | Self::CountExpr { .. }
            | Self::MinExpr { .. }
            | Self::MaxExpr { .. }
            | Self::SumExpr { .. } => None,
            Self::CountCol { col }
            | Self::Min { col, .. }
            | Self::Max { col, .. }
            | Self::Sum { col, .. } => Some(*col),
            Self::AvgPartial { col, .. } | Self::AvgSingle { col, .. } => *col,
        }
    }

    /// Appends all referenced top-level table columns into `out`.
    pub fn collect_referenced_cols(&self, out: &mut Vec<FieldId>) {
        match self {
            Self::CountStar => {}
            Self::CountCol { col }
            | Self::Min { col, .. }
            | Self::Max { col, .. }
            | Self::Sum { col, .. } => out.push(*col),
            Self::CountExpr { cols, .. }
            | Self::MinExpr { cols, .. }
            | Self::MaxExpr { cols, .. }
            | Self::SumExpr { cols, .. }
            | Self::AvgPartial { cols, .. }
            | Self::AvgSingle { cols, .. } => out.extend_from_slice(cols),
        }
    }

    /// Converts an `AvgPartial` descriptor into `AvgSingle` when collapsing `Final -> Partial`.
    #[must_use]
    pub fn into_single_mode(self) -> Self {
        match self {
            Self::AvgPartial {
                expr,
                col,
                cols,
                non_null,
            } => Self::AvgSingle {
                expr,
                col,
                cols,
                non_null,
            },
            other => other,
        }
    }

    /// Appends one or two open Vortex v3 [`AggRequest`]s (`AVG` expands to `[COUNT, SUM]`) onto `out`.
    pub fn push_agg_requests(&self, root_dtype: &DType, out: &mut Vec<AggRequest>) -> DFResult<()> {
        match self {
            Self::CountStar => out.push(AggRequest::row_count()),
            Self::CountCol { col } => {
                out.push(
                    AggRequest::top_field(
                        root_dtype,
                        *col,
                        VxCount.bind(NumericalAggregateOpts { skip_nans: false }),
                    )
                    .map_err(vortex_to_df_err)?,
                );
            }
            Self::CountExpr { expr, .. } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                out.push(AggRequest::expr(
                    bound,
                    VxCount.bind(NumericalAggregateOpts { skip_nans: false }),
                ));
            }
            Self::Min { col, data_type } => {
                out.push(
                    AggRequest::top_field(root_dtype, *col, bind_extremum_fn(data_type, false))
                        .map_err(vortex_to_df_err)?,
                );
            }
            Self::MinExpr {
                expr, data_type, ..
            } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                out.push(AggRequest::expr(bound, bind_extremum_fn(data_type, false)));
            }
            Self::Max { col, data_type } => {
                out.push(
                    AggRequest::top_field(root_dtype, *col, bind_extremum_fn(data_type, true))
                        .map_err(vortex_to_df_err)?,
                );
            }
            Self::MaxExpr {
                expr, data_type, ..
            } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                out.push(AggRequest::expr(bound, bind_extremum_fn(data_type, true)));
            }
            Self::Sum { col, .. } => {
                out.push(
                    AggRequest::top_field(
                        root_dtype,
                        *col,
                        SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
                    )
                    .map_err(vortex_to_df_err)?,
                );
            }
            Self::SumExpr { expr, .. } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                out.push(AggRequest::expr(
                    bound,
                    SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
                ));
            }
            Self::AvgPartial {
                expr,
                col,
                non_null,
                ..
            }
            | Self::AvgSingle {
                expr,
                col,
                non_null,
                ..
            } => {
                if let Some(c) = col {
                    if *non_null {
                        out.push(AggRequest::row_count());
                    } else {
                        out.push(
                            AggRequest::top_field(
                                root_dtype,
                                *c,
                                VxCount.bind(NumericalAggregateOpts { skip_nans: false }),
                            )
                            .map_err(vortex_to_df_err)?,
                        );
                    }
                    out.push(
                        AggRequest::top_field(
                            root_dtype,
                            *c,
                            SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
                        )
                        .map_err(vortex_to_df_err)?,
                    );
                } else {
                    let bound = expr
                        .bind(root_dtype)
                        .and_then(|b| b.optimize_recursive())
                        .map_err(vortex_to_df_err)?;
                    if *non_null {
                        out.push(AggRequest::row_count());
                    } else {
                        out.push(AggRequest::expr(
                            bound.clone(),
                            VxCount.bind(NumericalAggregateOpts { skip_nans: false }),
                        ));
                    }
                    out.push(AggRequest::expr(
                        bound,
                        SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Lowers a single-slot aggregate descriptor into an open Vortex v3 [`AggRequest`] over `root_dtype`.
    pub fn to_agg_request(&self, root_dtype: &DType) -> DFResult<AggRequest> {
        let mut reqs = Vec::with_capacity(2);
        self.push_agg_requests(root_dtype, &mut reqs)?;
        if reqs.len() != 1 {
            return Err(DataFusionError::Plan(
                "Multi-request aggregate (AVG) requires push_agg_requests".to_string(),
            ));
        }
        reqs.pop()
            .ok_or_else(|| DataFusionError::Internal("Expected 1 AggRequest".to_string()))
    }
}

fn bind_extremum_fn(data_type: &DataType, is_max: bool) -> AggregateFnRef {
    match data_type {
        DataType::Float32 => TotalOrderFloatExtremum.bind(TotalOrderFloatOpts {
            is_max,
            is_f32: true,
        }),
        DataType::Float64 => TotalOrderFloatExtremum.bind(TotalOrderFloatOpts {
            is_max,
            is_f32: false,
        }),
        _ if is_max => Max.bind(NumericalAggregateOpts { skip_nans: false }),
        _ => Min.bind(NumericalAggregateOpts { skip_nans: false }),
    }
}

/// Telemetry counters recorded by a [`ScandalAggExec`] execution.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ScandalAggTelemetry {
    /// Number of zones answered completely in 0 leaf I/O from `EvidenceSource` summaries.
    pub zones_folded_zero_io: u64,
    /// Number of uncertain or fallback zones requiring leaf column reads.
    pub zones_scanned_fallback: u64,
    /// Total physical I/O GETs issued by `SharedIoPump` during execution (excluding cached footers).
    pub physical_gets: u64,
    /// Total bytes transferred by `SharedIoPump` during execution.
    pub bytes_transferred: u64,
}

#[derive(Debug)]
struct SharedAggCounters {
    zones_folded_zero_io: AtomicU64,
    zones_scanned_fallback: AtomicU64,
    physical_gets: AtomicU64,
    bytes_transferred: AtomicU64,
    m_folded: Count,
    m_fallback: Count,
    m_gets: Count,
    m_bytes: Count,
}

impl SharedAggCounters {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            zones_folded_zero_io: AtomicU64::new(0),
            zones_scanned_fallback: AtomicU64::new(0),
            physical_gets: AtomicU64::new(0),
            bytes_transferred: AtomicU64::new(0),
            m_folded: MetricBuilder::new(metrics).global_counter("zones_folded_zero_io"),
            m_fallback: MetricBuilder::new(metrics).global_counter("zones_scanned_fallback"),
            m_gets: MetricBuilder::new(metrics).global_counter("io_physical_gets"),
            m_bytes: MetricBuilder::new(metrics).global_counter("bytes_scanned"),
        }
    }

    fn record(&self, t: ScandalAggTelemetry) {
        self.zones_folded_zero_io
            .store(t.zones_folded_zero_io, Ordering::Release);
        self.zones_scanned_fallback
            .store(t.zones_scanned_fallback, Ordering::Release);
        self.physical_gets.store(t.physical_gets, Ordering::Release);
        self.bytes_transferred
            .store(t.bytes_transferred, Ordering::Release);
        self.m_folded
            .add(usize::try_from(t.zones_folded_zero_io).unwrap_or(usize::MAX));
        self.m_fallback
            .add(usize::try_from(t.zones_scanned_fallback).unwrap_or(usize::MAX));
        self.m_gets
            .add(usize::try_from(t.physical_gets).unwrap_or(usize::MAX));
        self.m_bytes
            .add(usize::try_from(t.bytes_transferred).unwrap_or(usize::MAX));
    }

    fn snapshot(&self) -> ScandalAggTelemetry {
        ScandalAggTelemetry {
            zones_folded_zero_io: self.zones_folded_zero_io.load(Ordering::Acquire),
            zones_scanned_fallback: self.zones_scanned_fallback.load(Ordering::Acquire),
            physical_gets: self.physical_gets.load(Ordering::Acquire),
            bytes_transferred: self.bytes_transferred.load(Ordering::Acquire),
        }
    }
}

struct DTypeAggGroup {
    dtype: DType,
    requests: Vec<AggRequest>,
    combined_filter: Option<BoundExpression>,
    falsify_proofs: Vec<Option<BoundExpression>>,
    satisfy_proofs: Vec<Option<BoundExpression>>,
    agg_state: ScanAggState,
    satisfied_fallback_by_slots: Vec<(Vec<usize>, Vec<Arc<Plan>>)>,
    uncertain_plans: Vec<Arc<Plan>>,
}

impl DTypeAggGroup {
    fn try_new(
        dtype: DType,
        aggs: &[ScandalAggExpr],
        pushed_preds: &[PushedPredicate],
    ) -> DFResult<Self> {
        let mut requests: Vec<AggRequest> = Vec::with_capacity(aggs.len() * 2);
        for a in aggs {
            a.push_agg_requests(&dtype, &mut requests)?;
        }
        let combined_filter =
            PushedPredicate::bind_conjunction(pushed_preds, &dtype).map_err(vortex_to_df_err)?;
        let mut falsify_proofs = Vec::with_capacity(pushed_preds.len());
        let mut satisfy_proofs = Vec::with_capacity(pushed_preds.len());
        for pred in pushed_preds {
            let bound = pred.bind(&dtype).map_err(vortex_to_df_err)?;
            falsify_proofs.push(EvidenceEvaluator::compile_falsify(&bound));
            satisfy_proofs.push(EvidenceEvaluator::compile_satisfy(&bound));
        }
        let agg_state = ScanAggState::try_new(&requests).map_err(map_agg_vortex_err)?;
        Ok(Self {
            dtype,
            requests,
            combined_filter,
            falsify_proofs,
            satisfy_proofs,
            agg_state,
            satisfied_fallback_by_slots: Vec::new(),
            uncertain_plans: Vec::new(),
        })
    }

    fn push_satisfied_fallback(&mut self, missing_slots: Vec<usize>, plan: Arc<Plan>) {
        if let Some((_, bucket)) = self
            .satisfied_fallback_by_slots
            .iter_mut()
            .find(|(slots, _)| *slots == missing_slots)
        {
            bucket.push(plan);
        } else {
            self.satisfied_fallback_by_slots
                .push((missing_slots, vec![plan]));
        }
    }
}

struct SharedFallbackScan {
    group_idx: usize,
    missing_slots: Option<Vec<usize>>,
    scan: Arc<Scan>,
}

struct SharedAggScanState {
    pump: Arc<SharedIoPump>,
    folded_groups: Mutex<Option<Vec<DTypeAggGroup>>>,
    group_dtypes: Vec<DType>,
    fallback_scans: Vec<SharedFallbackScan>,
    folded_zones: u64,
    fallback_zones: u64,
    remaining_partitions: AtomicUsize,
}

struct SharedAggScanSlot {
    cell: OnceCell<SharedAggScanState>,
    created_streams: AtomicUsize,
    live_streams: AtomicUsize,
}

impl SharedAggScanSlot {
    fn new() -> Self {
        Self {
            cell: OnceCell::new(),
            created_streams: AtomicUsize::new(0),
            live_streams: AtomicUsize::new(0),
        }
    }
}

struct AggStreamTicket {
    shared_state_slot: Arc<Mutex<Arc<SharedAggScanSlot>>>,
    slot: Arc<SharedAggScanSlot>,
    expected_streams: usize,
}

impl AggStreamTicket {
    fn acquire(
        shared_state_slot: &Arc<Mutex<Arc<SharedAggScanSlot>>>,
        expected_streams: usize,
    ) -> Self {
        let slot = {
            let guard = shared_state_slot.lock();
            guard.created_streams.fetch_add(1, Ordering::AcqRel);
            guard.live_streams.fetch_add(1, Ordering::AcqRel);
            Arc::clone(&guard)
        };
        Self {
            shared_state_slot: Arc::clone(shared_state_slot),
            slot,
            expected_streams: expected_streams.max(1),
        }
    }
}

impl Drop for AggStreamTicket {
    fn drop(&mut self) {
        let prev_live = self.slot.live_streams.fetch_sub(1, Ordering::AcqRel);
        if prev_live == 1
            && self.slot.created_streams.load(Ordering::Acquire) >= self.expected_streams
        {
            let mut guard = self.shared_state_slot.lock();
            if Arc::ptr_eq(&guard, &self.slot)
                && self.slot.live_streams.load(Ordering::Acquire) == 0
            {
                *guard = Arc::new(SharedAggScanSlot::new());
            }
        }
    }
}

/// DataFusion 56 [`ExecutionPlan`] executing ungrouped aggregates directly over [`ScandalExec`]
/// via [`ScanAggState`] (`AggregateFnRef` + `AccumulatorRef`).
pub struct ScandalAggExec {
    source: Arc<ScandalExec>,
    mode: AggregateMode,
    aggs: Vec<ScandalAggExpr>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<SharedAggCounters>,
    shared_state: Arc<Mutex<Arc<SharedAggScanSlot>>>,
}

impl fmt::Debug for ScandalAggExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalAggExec")
            .field("mode", &self.mode)
            .field("output_partitions", &self.output_partitions)
            .field("aggs", &self.aggs.len())
            .finish_non_exhaustive()
    }
}

impl ScandalAggExec {
    /// Creates a new [`ScandalAggExec`] over `source`.
    #[must_use]
    pub fn new(
        source: Arc<ScandalExec>,
        mode: AggregateMode,
        aggs: Vec<ScandalAggExpr>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> Self {
        let partitions = output_partitions.max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(SharedAggCounters::new(&metrics));
        Self {
            source,
            mode,
            aggs,
            output_schema,
            output_partitions: partitions,
            cache,
            metrics,
            counters,
            shared_state: Arc::new(Mutex::new(Arc::new(SharedAggScanSlot::new()))),
        }
    }

    /// Configured output partition count (`>= 1`).
    #[must_use]
    pub const fn output_partitions(&self) -> usize {
        self.output_partitions
    }

    /// Underlying [`ScandalExec`] source descriptor.
    #[must_use]
    pub const fn source(&self) -> &Arc<ScandalExec> {
        &self.source
    }

    /// Lowered aggregate expressions.
    #[must_use]
    pub fn aggs(&self) -> &[ScandalAggExpr] {
        &self.aggs
    }

    /// Live telemetry snapshot after execution.
    #[must_use]
    pub fn telemetry(&self) -> ScandalAggTelemetry {
        self.counters.snapshot()
    }

    async fn init_shared_agg_state(&self) -> DFResult<SharedAggScanState> {
        let pushed_preds = self.source.pushed_predicates();
        let fallback_schema_dtype = self
            .source
            .vortex_session()
            .arrow()
            .from_arrow_schema(self.source.table_schema().as_ref())
            .unwrap_or(DType::Null);

        let can_zone_fold = pushed_preds.is_empty()
            || pushed_preds.iter().all(|p| {
                p.expr()
                    .bind(&fallback_schema_dtype)
                    .ok()
                    .and_then(|b| EvidenceEvaluator::compile_falsify(&b))
                    .is_some()
            });

        let mut zone_cols = Vec::new();
        if can_zone_fold {
            for pred in pushed_preds {
                zone_cols.extend_from_slice(pred.referenced_cols());
            }
            for agg in &self.aggs {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let (root_plan, _bp, _open_cols, scheduler, pump, _cloud) = self
            .source
            .open_plan_with_zone_cols(&zone_cols, false)
            .await?;

        let mut units = Vec::new();
        flatten_concat_units(&root_plan, &mut units);

        let mut groups: Vec<DTypeAggGroup> = Vec::new();
        let mut folded_zones = 0_u64;
        let mut fallback_zones = 0_u64;

        {
            let io_scope = scheduler.scope();
            let mut io_sess = scheduler.session(&io_scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&io_scope));
            let mut prune_ctx = self.source.vortex_session().create_execution_ctx();

            for unit in units {
                if unit.row_count() == 0 {
                    continue;
                }
                let unit_dtype = crate::exec::infer_plan_dtype(&unit)
                    .unwrap_or_else(|_| fallback_schema_dtype.clone());
                let g_idx =
                    find_or_insert_group(&mut groups, &unit_dtype, &self.aggs, pushed_preds)?;

                let Plan::Indexed {
                    ref data,
                    ref evidence,
                } = *unit
                else {
                    fallback_zones += 1;
                    groups[g_idx].uncertain_plans.push(unit);
                    continue;
                };
                let bounds = evidence.zone_bounds();
                let nzones = bounds.len();
                if nzones == 0 {
                    continue;
                }

                // 1. Vectorized falsification across all zones of `unit`.
                let mut falsified = vec![false; nzones];
                for fproof in groups[g_idx].falsify_proofs.iter().flatten() {
                    if let Ok(mask) = drive_with_pump(
                        EvidenceEvaluator::eval_proof(
                            fproof,
                            evidence.as_ref(),
                            &bounds,
                            &mut io_cx,
                            &mut prune_ctx,
                        ),
                        &pump,
                    )
                    .await
                    {
                        for (z, slot) in falsified
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if mask.value(z) {
                                *slot = true;
                            }
                        }
                    }
                }

                // 2. Vectorized satisfaction across surviving zones when predicates exist.
                let mut all_satisfied = vec![true; nzones];
                if !pushed_preds.is_empty() {
                    for sproof_opt in &groups[g_idx].satisfy_proofs {
                        let Some(sproof) = sproof_opt else {
                            all_satisfied.fill(false);
                            break;
                        };
                        match drive_with_pump(
                            EvidenceEvaluator::eval_proof(
                                sproof,
                                evidence.as_ref(),
                                &bounds,
                                &mut io_cx,
                                &mut prune_ctx,
                            ),
                            &pump,
                        )
                        .await
                        {
                            Ok(mask) => {
                                for (z, sat_slot) in
                                    all_satisfied.iter_mut().enumerate().take(nzones)
                                {
                                    if z >= mask.len() || !mask.value(z) {
                                        *sat_slot = false;
                                    }
                                }
                            }
                            Err(_) => {
                                all_satisfied.fill(false);
                                break;
                            }
                        }
                    }
                }

                let live_mask = ZoneMask {
                    live: (0..nzones)
                        .map(|z| !falsified[z] && all_satisfied[z])
                        .collect(),
                };
                let has_any_satisfied = live_mask.live.iter().any(|&b| b);

                let num_reqs = groups[g_idx].requests.len();
                let mut per_req_partials: Vec<Option<Vec<Option<Scalar>>>> =
                    Vec::with_capacity(num_reqs);
                if has_any_satisfied {
                    for req in &groups[g_idx].requests {
                        let partials = drive_with_pump(
                            evidence.eval_aggregate(req, &live_mask, &mut io_cx),
                            &pump,
                        )
                        .await
                        .ok()
                        .filter(|v| v.len() == nzones);
                        per_req_partials.push(partials);
                    }
                } else {
                    per_req_partials.resize_with(num_reqs, || None);
                }

                for z in 0..nzones {
                    let Some(z_range) = bounds.range(z) else {
                        continue;
                    };
                    if z_range.start >= z_range.end {
                        continue;
                    }
                    if falsified[z] {
                        folded_zones += 1;
                        continue;
                    }

                    if ScanAggState::can_pushdown(all_satisfied[z]) {
                        let mut missing_slots = Vec::new();
                        for (idx, partials_slot) in
                            per_req_partials.iter().enumerate().take(num_reqs)
                        {
                            let partial_opt = partials_slot
                                .as_ref()
                                .and_then(|v| v.get(z))
                                .and_then(Option::as_ref);
                            if let Some(partial) = partial_opt
                                && groups[g_idx].agg_state.fold_partial(idx, partial).is_ok()
                            {
                                // Folded in 0 leaf I/O via `AccumulatorRef::combine_partials`!
                            } else {
                                missing_slots.push(idx);
                            }
                        }
                        if missing_slots.is_empty() {
                            folded_zones += 1;
                        } else {
                            fallback_zones += 1;
                            let sliced = WindowedPlan::slice(data, z_range);
                            groups[g_idx].push_satisfied_fallback(missing_slots, sliced);
                        }
                    } else {
                        fallback_zones += 1;
                        let sliced = WindowedPlan::slice(data, z_range);
                        groups[g_idx].uncertain_plans.push(sliced);
                    }
                }
            }
        }

        let mut fallback_scans = Vec::new();
        for (group_idx, group) in groups.iter_mut().enumerate() {
            // 1. Scan satisfied zones that had partial `None` fallback slots (0 filter columns read!).
            for (missing_slots, plans) in std::mem::take(&mut group.satisfied_fallback_by_slots) {
                let sub_requests: Vec<AggRequest> = missing_slots
                    .iter()
                    .map(|&s| group.requests[s].clone())
                    .collect();
                if let Some(scan) = open_aggregate_scan(
                    plans,
                    &group.dtype,
                    None,
                    sub_requests,
                    &scheduler,
                    self.source.vortex_session(),
                    self.source.kv_cache(),
                    self.output_partitions,
                ) {
                    fallback_scans.push(SharedFallbackScan {
                        group_idx,
                        missing_slots: Some(missing_slots),
                        scan,
                    });
                }
            }

            // 2. Scan uncertain boundary zones with full pushed predicates active!
            let uncertain = std::mem::take(&mut group.uncertain_plans);
            if !uncertain.is_empty()
                && let Some(scan) = open_aggregate_scan(
                    uncertain,
                    &group.dtype,
                    group.combined_filter.clone(),
                    group.requests.clone(),
                    &scheduler,
                    self.source.vortex_session(),
                    self.source.kv_cache(),
                    self.output_partitions,
                )
            {
                fallback_scans.push(SharedFallbackScan {
                    group_idx,
                    missing_slots: None,
                    scan,
                });
            }
        }

        let group_dtypes = groups.iter().map(|g| g.dtype.clone()).collect();
        Ok(SharedAggScanState {
            pump,
            folded_groups: Mutex::new(Some(groups)),
            group_dtypes,
            fallback_scans,
            folded_zones,
            fallback_zones,
            remaining_partitions: AtomicUsize::new(self.output_partitions.max(1)),
        })
    }

    async fn execute_partition(
        &self,
        partition: usize,
        ticket: AggStreamTicket,
    ) -> DFResult<Option<RecordBatch>> {
        let shared = ticket
            .slot
            .cell
            .get_or_try_init(|| self.init_shared_agg_state())
            .await?;

        let mut local_results: Vec<(usize, Option<&Vec<usize>>, ScanAggState)> =
            Vec::with_capacity(shared.fallback_scans.len());
        for fb in &shared.fallback_scans {
            let state = shared
                .pump
                .drive_aggregate(Arc::clone(&fb.scan))
                .await
                .map_err(map_agg_vortex_err)?;
            local_results.push((fb.group_idx, fb.missing_slots.as_ref(), state));
        }

        if shared.remaining_partitions.fetch_sub(1, Ordering::AcqRel) == 1 {
            let pm = shared.pump.metrics();
            self.counters.record(ScandalAggTelemetry {
                zones_folded_zero_io: shared.folded_zones,
                zones_scanned_fallback: shared.fallback_zones,
                physical_gets: pm.physical_gets,
                bytes_transferred: pm.bytes_read,
            });
        }

        if partition == 0 {
            let mut groups = shared
                .folded_groups
                .lock()
                .take()
                .unwrap_or_default();
            for (group_idx, missing_slots_opt, mut state) in local_results {
                if let Some(group) = groups.get_mut(group_idx) {
                    if let Some(missing_slots) = missing_slots_opt {
                        for (src_idx, &dst_idx) in missing_slots.iter().enumerate() {
                            group
                                .agg_state
                                .merge_slot_from(dst_idx, &mut state, src_idx)
                                .map_err(map_agg_vortex_err)?;
                        }
                    } else {
                        group
                            .agg_state
                            .merge_from(&mut state)
                            .map_err(map_agg_vortex_err)?;
                    }
                }
            }

            let mut group_outputs: Vec<Vec<Scalar>> = Vec::with_capacity(groups.len());
            for mut group in groups {
                let scalars = group.agg_state.finish().map_err(map_agg_vortex_err)?;
                group_outputs.push(scalars);
            }

            let batch = finalize_agg_batch(&self.aggs, &group_outputs, &self.output_schema)?;
            Ok(Some(batch))
        } else {
            if local_results.is_empty() {
                return Ok(None);
            }
            let pushed_preds = self.source.pushed_predicates();
            let mut groups: Vec<(usize, DTypeAggGroup)> = Vec::new();
            for (group_idx, missing_slots_opt, mut state) in local_results {
                let pos = if let Some(p) = groups.iter().position(|(idx, _)| *idx == group_idx) {
                    p
                } else {
                    let dtype = shared
                        .group_dtypes
                        .get(group_idx)
                        .cloned()
                        .unwrap_or(DType::Null);
                    let g = DTypeAggGroup::try_new(dtype, &self.aggs, pushed_preds)?;
                    groups.push((group_idx, g));
                    groups.len() - 1
                };
                if let Some(missing_slots) = missing_slots_opt {
                    for (src_idx, &dst_idx) in missing_slots.iter().enumerate() {
                        groups[pos]
                            .1
                            .agg_state
                            .merge_slot_from(dst_idx, &mut state, src_idx)
                            .map_err(map_agg_vortex_err)?;
                    }
                } else {
                    groups[pos]
                        .1
                        .agg_state
                        .merge_from(&mut state)
                        .map_err(map_agg_vortex_err)?;
                }
            }
            let mut group_outputs: Vec<Vec<Scalar>> = Vec::with_capacity(groups.len());
            for (_, mut group) in groups {
                let scalars = group.agg_state.finish().map_err(map_agg_vortex_err)?;
                group_outputs.push(scalars);
            }
            let batch = finalize_agg_batch(&self.aggs, &group_outputs, &self.output_schema)?;
            Ok(Some(batch))
        }
    }
}

impl DisplayAs for ScandalAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalAggExec: format={:?}, mode={:?}, aggs=[",
            self.source.format(),
            self.mode
        )?;
        let tbl = self.source.table_schema();
        for (i, agg) in self.aggs.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            match agg {
                ScandalAggExpr::CountStar => write!(f, "COUNT(*)")?,
                ScandalAggExpr::CountCol { col } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "COUNT({cname})")?;
                }
                ScandalAggExpr::CountExpr { expr, .. } => write!(f, "COUNT({expr})")?,
                ScandalAggExpr::Min { col, .. } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "MIN({cname})")?;
                }
                ScandalAggExpr::MinExpr { expr, .. } => write!(f, "MIN({expr})")?,
                ScandalAggExpr::Max { col, .. } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "MAX({cname})")?;
                }
                ScandalAggExpr::MaxExpr { expr, .. } => write!(f, "MAX({expr})")?,
                ScandalAggExpr::Sum { col, .. } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "SUM({cname})")?;
                }
                ScandalAggExpr::SumExpr { expr, .. } => write!(f, "SUM({expr})")?,
                ScandalAggExpr::AvgPartial { expr, .. }
                | ScandalAggExpr::AvgSingle { expr, .. } => write!(f, "AVG({expr})")?,
            }
        }
        write!(f, "]")?;
        if !self.source.pushed_predicates().is_empty() {
            write!(f, ", filters={}", self.source.pushed_predicates().len())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ScandalAggExec {
    fn name(&self) -> &'static str {
        "ScandalAggExec"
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
                "ScandalAggExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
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
                "ScandalAggExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            Arc::clone(&self.source),
            self.mode,
            self.aggs.clone(),
            Arc::clone(&self.output_schema),
            self.output_partitions,
        )))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        let mut stats = Statistics::new_unknown(&self.output_schema);
        stats.num_rows = Precision::Exact(1);
        Ok(Arc::new(stats))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.output_partitions {
            return Err(DataFusionError::Internal(format!(
                "Partition {partition} out of range for ScandalAggExec with {} partitions",
                self.output_partitions
            )));
        }
        let out_schema = Arc::clone(&self.output_schema);
        let ticket = AggStreamTicket::acquire(&self.shared_state, self.output_partitions);

        let exec_clone = Self {
            source: Arc::clone(&self.source),
            mode: self.mode,
            aggs: self.aggs.clone(),
            output_schema: Arc::clone(&self.output_schema),
            output_partitions: self.output_partitions,
            cache: Arc::clone(&self.cache),
            metrics: self.metrics.clone(),
            counters: Arc::clone(&self.counters),
            shared_state: Arc::clone(&self.shared_state),
        };
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let single_fut = async move {
            let batch_opt = exec_clone.execute_partition(partition, ticket).await?;
            if let Some(ref batch) = batch_opt {
                baseline.record_output(batch.num_rows());
            }
            baseline.done();
            Ok::<Option<RecordBatch>, DataFusionError>(batch_opt)
        };
        let stream = futures::stream::StreamExt::filter_map(
            futures::stream::once(single_fut),
            |res| async move {
                match res {
                    Ok(Some(batch)) => Some(Ok(batch)),
                    Ok(None) => None,
                    Err(e) => Some(Err(e)),
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

fn find_or_insert_group(
    groups: &mut Vec<DTypeAggGroup>,
    dtype: &DType,
    aggs: &[ScandalAggExpr],
    pushed_preds: &[PushedPredicate],
) -> DFResult<usize> {
    if let Some(pos) = groups.iter().position(|g| &g.dtype == dtype) {
        return Ok(pos);
    }
    let idx = groups.len();
    groups.push(DTypeAggGroup::try_new(dtype.clone(), aggs, pushed_preds)?);
    Ok(idx)
}

fn map_agg_vortex_err(err: VortexError) -> DataFusionError {
    let msg = err.to_string();
    if msg.contains("Arithmetic overflow in SUM aggregate") {
        DataFusionError::Execution("Arithmetic overflow in Int64 SUM aggregate".to_string())
    } else {
        vortex_to_df_err(err)
    }
}

#[expect(clippy::too_many_arguments)]
fn open_aggregate_scan(
    plans: Vec<Arc<Plan>>,
    dtype: &DType,
    filter: Option<BoundExpression>,
    requests: Vec<AggRequest>,
    scheduler: &Arc<IoScheduler>,
    session: &vortex_session::VortexSession,
    kv_cache: Option<&Arc<scandal::ScanKvCache>>,
    expected_workers: usize,
) -> Option<Arc<Scan>> {
    let total_rows: u64 = plans.iter().map(|p| p.row_count()).sum();
    if total_rows == 0 || requests.is_empty() {
        return None;
    }
    let root = if plans.len() == 1 {
        Arc::clone(&plans[0])
    } else {
        Arc::new(Plan::Concat {
            row_count: total_rows,
            dtype: dtype.clone(),
            children: plans,
        })
    };
    let bp = Arc::new(Blueprint::compile_aggregates(filter, requests));
    let mut scan_options = ScanOptions::new().with_expected_workers(expected_workers.max(1));
    if let Some(kv) = kv_cache {
        scan_options = scan_options.with_kv_cache(Arc::clone(kv));
    }
    Some(Arc::new(
        Scan::open_with_scheduler(root, bp, Arc::clone(scheduler), OrderMode::Unordered)
            .with_options(scan_options)
            .with_session(session.clone()),
    ))
}

fn flatten_concat_units(plan: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
    match plan.as_ref() {
        Plan::Concat { children, .. } => {
            for c in children {
                flatten_concat_units(c, out);
            }
        }
        Plan::Sequence(seq) => {
            for idx in 0..seq.len() {
                if let Ok(child) = seq.materialize(idx, None) {
                    flatten_concat_units(&child, out);
                }
            }
        }
        _ => out.push(Arc::clone(plan)),
    }
}

#[derive(Clone, Debug)]
enum ExactBound {
    Bool(bool),
    Float32(f32),
    Float64(f64),
    Dyn(DynamicValue),
}

impl ExactBound {
    fn from_scalar(s: &Scalar) -> Option<Self> {
        if s.is_null() {
            return None;
        }
        let storage = s
            .as_extension_opt()
            .map(|e| e.to_storage_scalar())
            .unwrap_or_else(|| s.clone());
        if let Some(b) = storage.as_bool_opt() {
            return b.value().map(Self::Bool);
        }
        if let Some(p) = storage.as_primitive_opt() {
            match p.pvalue()? {
                PValue::F32(v) => return Some(Self::Float32(v)),
                PValue::F64(v) => return Some(Self::Float64(v)),
                _ => {}
            }
        }
        DynamicValue::from_scalar(&storage).map(Self::Dyn)
    }

    fn cmp_total(&self, other: &Self) -> Option<CmpOrdering> {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            // IEEE-754 totalOrder matching Arrow & DataFusion Min/Max (`-0.0 < +0.0`, `+Inf < NaN`).
            (Self::Float32(a), Self::Float32(b)) => Some(a.total_cmp(b)),
            (Self::Float64(a), Self::Float64(b)) => Some(a.total_cmp(b)),
            (Self::Float32(a), Self::Float64(b)) => Some(f64::from(*a).total_cmp(b)),
            (Self::Float64(a), Self::Float32(b)) => Some(a.total_cmp(&f64::from(*b))),
            (Self::Dyn(a), Self::Dyn(b)) => a.partial_cmp_value(b),
            _ => None,
        }
    }

    fn to_df_scalar(&self, target_dt: &DataType) -> DFResult<ScalarValue> {
        match self {
            Self::Bool(b) => Ok(ScalarValue::Boolean(Some(*b))),
            Self::Float32(v) => Ok(match target_dt {
                DataType::Float64 => ScalarValue::Float64(Some(f64::from(*v))),
                _ => ScalarValue::Float32(Some(*v)),
            }),
            #[expect(clippy::cast_possible_truncation)]
            Self::Float64(v) => Ok(match target_dt {
                DataType::Float32 => ScalarValue::Float32(Some(*v as f32)),
                _ => ScalarValue::Float64(Some(*v)),
            }),
            Self::Dyn(dv) => dyn_val_to_df_scalar(dv, target_dt),
        }
    }
}

fn update_exact_bound(slot: &mut Option<ExactBound>, candidate: ExactBound, is_max: bool) {
    match slot {
        None => *slot = Some(candidate),
        Some(cur) => {
            let replace = if is_max {
                candidate.cmp_total(cur) == Some(CmpOrdering::Greater)
            } else {
                candidate.cmp_total(cur) == Some(CmpOrdering::Less)
            };
            if replace {
                *slot = Some(candidate);
            }
        }
    }
}

fn sum_counts_at(slot_idx: usize, group_outputs: &[Vec<Scalar>]) -> u64 {
    let mut total = 0_u64;
    for grp in group_outputs {
        if let Some(sc) = grp.get(slot_idx)
            && !sc.is_null()
            && let Some(n) = sc.as_primitive_opt().and_then(|p| p.as_::<u64>())
        {
            total = total.saturating_add(n);
        }
    }
    total
}

fn finalize_agg_batch(
    aggs: &[ScandalAggExpr],
    group_outputs: &[Vec<Scalar>],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(output_schema.fields().len());
    let mut req_cursor = 0usize;
    let mut out_cursor = 0usize;

    for agg in aggs {
        match agg {
            ScandalAggExpr::CountStar
            | ScandalAggExpr::CountCol { .. }
            | ScandalAggExpr::CountExpr { .. } => {
                let total = sum_counts_at(req_cursor, group_outputs);
                req_cursor += 1;
                out_cursor += 1;
                let count_i64 = i64::try_from(total).unwrap_or(i64::MAX);
                columns.push(Arc::new(Int64Array::from(vec![count_i64])));
            }
            ScandalAggExpr::Min { .. }
            | ScandalAggExpr::MinExpr { .. }
            | ScandalAggExpr::Max { .. }
            | ScandalAggExpr::MaxExpr { .. } => {
                let target_dt = output_schema
                    .fields()
                    .get(out_cursor)
                    .map_or(&DataType::Int64, |f| f.data_type());
                let is_max = matches!(
                    agg,
                    ScandalAggExpr::Max { .. } | ScandalAggExpr::MaxExpr { .. }
                );
                let mut bound: Option<ExactBound> = None;
                for grp in group_outputs {
                    if let Some(sc) = grp.get(req_cursor)
                        && let Some(eb) = ExactBound::from_scalar(sc)
                    {
                        update_exact_bound(&mut bound, eb, is_max);
                    }
                }
                req_cursor += 1;
                out_cursor += 1;
                let sv = match bound {
                    Some(eb) => eb.to_df_scalar(target_dt)?,
                    None => ScalarValue::try_from(target_dt)?,
                };
                columns.push(cast_scalar_to_col(sv, target_dt)?);
            }
            ScandalAggExpr::Sum { .. } | ScandalAggExpr::SumExpr { .. } => {
                let target_dt = output_schema
                    .fields()
                    .get(out_cursor)
                    .map_or(&DataType::Int64, |f| f.data_type());
                let sv = finalize_sum_column(req_cursor, group_outputs, target_dt)?;
                req_cursor += 1;
                out_cursor += 1;
                columns.push(cast_scalar_to_col(sv, target_dt)?);
            }
            ScandalAggExpr::AvgPartial { .. } => {
                let total_cnt = sum_counts_at(req_cursor, group_outputs);
                let sum_sv =
                    finalize_sum_column(req_cursor + 1, group_outputs, &DataType::Float64)?;
                req_cursor += 2;
                out_cursor += 2;
                columns.push(Arc::new(UInt64Array::from(vec![total_cnt])));
                columns.push(sum_sv.to_array_of_size(1)?);
            }
            ScandalAggExpr::AvgSingle { .. } => {
                let total_cnt = sum_counts_at(req_cursor, group_outputs);
                let sum_sv =
                    finalize_sum_column(req_cursor + 1, group_outputs, &DataType::Float64)?;
                req_cursor += 2;
                out_cursor += 1;
                let avg_opt = if total_cnt == 0 {
                    None
                } else if let ScalarValue::Float64(Some(s)) = sum_sv {
                    #[expect(clippy::cast_precision_loss)]
                    Some(s / (total_cnt as f64))
                } else {
                    None
                };
                columns.push(ScalarValue::Float64(avg_opt).to_array_of_size(1)?);
            }
        }
    }
    RecordBatch::try_new(Arc::clone(output_schema), columns).map_err(DataFusionError::from)
}

fn cast_scalar_to_col(sv: ScalarValue, target_dt: &DataType) -> DFResult<ArrowArrayRef> {
    let arr = sv.to_array_of_size(1)?;
    if arr.data_type() == target_dt {
        Ok(arr)
    } else {
        arrow_cast::cast(arr.as_ref(), target_dt).map_err(DataFusionError::from)
    }
}

#[expect(clippy::cast_precision_loss)]
fn finalize_sum_column(
    idx: usize,
    group_outputs: &[Vec<Scalar>],
    target_dt: &DataType,
) -> DFResult<ScalarValue> {
    match target_dt {
        DataType::Int64 => {
            let mut acc: Option<i64> = None;
            for grp in group_outputs {
                let Some(sc) = grp.get(idx) else {
                    continue;
                };
                if sc.is_null() {
                    continue;
                }
                let Some(prim) = sc.as_primitive_opt() else {
                    continue;
                };
                let val_i64 = match prim.pvalue() {
                    Some(PValue::I64(v)) => v,
                    Some(PValue::U64(v)) => i64::try_from(v).map_err(|_| {
                        DataFusionError::Execution(
                            "Arithmetic overflow in Int64 SUM aggregate".to_string(),
                        )
                    })?,
                    _ => continue,
                };
                acc = Some(match acc {
                    None => val_i64,
                    Some(cur) => cur.checked_add(val_i64).ok_or_else(|| {
                        DataFusionError::Execution(
                            "Arithmetic overflow in Int64 SUM aggregate".to_string(),
                        )
                    })?,
                });
            }
            Ok(ScalarValue::Int64(acc))
        }
        DataType::UInt64 => {
            let mut acc: Option<u64> = None;
            for grp in group_outputs {
                let Some(sc) = grp.get(idx) else {
                    continue;
                };
                if sc.is_null() {
                    continue;
                }
                let Some(prim) = sc.as_primitive_opt() else {
                    continue;
                };
                let val_u64 = match prim.pvalue() {
                    Some(PValue::U64(v)) => v,
                    Some(PValue::I64(v)) => u64::try_from(v).map_err(|_| {
                        DataFusionError::Execution(
                            "Arithmetic overflow in UInt64 SUM aggregate".to_string(),
                        )
                    })?,
                    _ => continue,
                };
                acc = Some(match acc {
                    None => val_u64,
                    Some(cur) => cur.checked_add(val_u64).ok_or_else(|| {
                        DataFusionError::Execution(
                            "Arithmetic overflow in UInt64 SUM aggregate".to_string(),
                        )
                    })?,
                });
            }
            Ok(ScalarValue::UInt64(acc))
        }
        _ => {
            let mut acc: Option<f64> = None;
            for grp in group_outputs {
                let Some(sc) = grp.get(idx) else {
                    continue;
                };
                if sc.is_null() {
                    continue;
                }
                if let Some(prim) = sc.as_primitive_opt() {
                    let vf = match prim.pvalue() {
                        Some(PValue::F64(v)) => Some(v),
                        Some(PValue::F32(v)) => Some(f64::from(v)),
                        Some(PValue::I64(v)) => Some(v as f64),
                        Some(PValue::U64(v)) => Some(v as f64),
                        _ => None,
                    };
                    if let Some(v) = vf {
                        acc = Some(acc.map_or(v, |cur| cur + v));
                    }
                }
            }
            match acc {
                Some(v) => Ok(ScalarValue::Float64(Some(v))),
                None => ScalarValue::try_from(target_dt),
            }
        }
    }
}

fn dyn_val_to_f64(dv: &DynamicValue) -> Option<f64> {
    #[expect(clippy::cast_precision_loss)]
    match dv {
        DynamicValue::I64(v) => Some(*v as f64),
        DynamicValue::U64(v) => Some(*v as f64),
        DynamicValue::F64(v) => Some(*v),
        _ => None,
    }
}

#[expect(clippy::cast_possible_truncation)]
fn dyn_val_to_df_scalar(dv: &DynamicValue, target_dt: &DataType) -> DFResult<ScalarValue> {
    let as_i64 = |dv: &DynamicValue| -> Option<i64> {
        match dv {
            DynamicValue::I64(v) => Some(*v),
            DynamicValue::U64(v) => i64::try_from(*v).ok(),
            DynamicValue::F64(v) => Some(*v as i64),
            _ => None,
        }
    };
    let as_u64 = |dv: &DynamicValue| -> Option<u64> {
        match dv {
            DynamicValue::U64(v) => Some(*v),
            DynamicValue::I64(v) => u64::try_from(*v).ok(),
            DynamicValue::F64(v) => Some(*v as u64),
            _ => None,
        }
    };
    Ok(match target_dt {
        DataType::Int8 => ScalarValue::Int8(as_i64(dv).and_then(|v| i8::try_from(v).ok())),
        DataType::Int16 => ScalarValue::Int16(as_i64(dv).and_then(|v| i16::try_from(v).ok())),
        DataType::Int32 => ScalarValue::Int32(as_i64(dv).and_then(|v| i32::try_from(v).ok())),
        DataType::Date32 => ScalarValue::Date32(as_i64(dv).and_then(|v| i32::try_from(v).ok())),
        DataType::Int64 => ScalarValue::Int64(as_i64(dv)),
        DataType::Date64 => ScalarValue::Date64(as_i64(dv)),
        DataType::Timestamp(unit, tz) => {
            let v = as_i64(dv);
            match unit {
                TimeUnit::Second => ScalarValue::TimestampSecond(v, tz.clone()),
                TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(v, tz.clone()),
                TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(v, tz.clone()),
                TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(v, tz.clone()),
            }
        }
        DataType::UInt8 => ScalarValue::UInt8(as_u64(dv).and_then(|v| u8::try_from(v).ok())),
        DataType::UInt16 => ScalarValue::UInt16(as_u64(dv).and_then(|v| u16::try_from(v).ok())),
        DataType::UInt32 => ScalarValue::UInt32(as_u64(dv).and_then(|v| u32::try_from(v).ok())),
        DataType::UInt64 => ScalarValue::UInt64(as_u64(dv)),
        DataType::Float32 => ScalarValue::Float32(dyn_val_to_f64(dv).map(|v| v as f32)),
        DataType::Float64 => ScalarValue::Float64(dyn_val_to_f64(dv)),
        DataType::Utf8 => match dv {
            DynamicValue::Utf8(s) => ScalarValue::Utf8(Some(s.to_string())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        DataType::LargeUtf8 => match dv {
            DynamicValue::Utf8(s) => ScalarValue::LargeUtf8(Some(s.to_string())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        DataType::Utf8View => match dv {
            DynamicValue::Utf8(s) => ScalarValue::Utf8View(Some(s.to_string())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        DataType::Binary => match dv {
            DynamicValue::Bytes(b) => ScalarValue::Binary(Some(b.to_vec())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        DataType::LargeBinary => match dv {
            DynamicValue::Bytes(b) => ScalarValue::LargeBinary(Some(b.to_vec())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        DataType::BinaryView => match dv {
            DynamicValue::Bytes(b) => ScalarValue::BinaryView(Some(b.to_vec())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        _ => ScalarValue::try_from(target_dt)?,
    })
}
