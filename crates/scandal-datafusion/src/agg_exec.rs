//! DataFusion 56 [`ExecutionPlan`] (`ScandalAggExec`) executing ungrouped `COUNT(*)`, `COUNT(col)`,
//! `MIN(col)`, `MAX(col)`, and `SUM(col)` via `scandal::scan::ScanAggState` (0-I/O zone summary
//! folding on satisfied zones + leaf-scan fallback restricted strictly to uncertain boundary zones).

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef as ArrowArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, SchemaRef};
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
use futures::TryStreamExt;
use rustc_hash::FxHashMap;
use scandal::compile::{
    AggFloatOrder, AggKind, Blueprint, CompareOp, FalsifyExpr, PredicateExpr, SatisfyExpr,
    SumEmpty, SumNanPolicy, SumOverflow, ZoneStats,
};
use scandal::host::{DynamicValue, PartitionStream, SharedIoPump};
use scandal::io::IoScheduler;
use scandal::plan::{
    AggOp, AggSpec, ColMask, FieldId, IoCx, Plan, RowSet, RowSpace, Summary, ZoneMask,
};
use scandal::scan::{OrderMode, Scan, ScanAggSlot, ScanAggState};
use scandal::split::WindowedPlan;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_arrow::ArrowSessionExt;

use crate::exec::ScandalExec;
use crate::provider::vortex_to_df_err;

/// Supported pushdown aggregate descriptor lowered onto [`ScandalAggExec`].
#[derive(Clone, Debug)]
pub enum ScandalAggExpr {
    /// `COUNT(*)` / `COUNT(1)`.
    CountStar,
    /// `COUNT(col)` (non-distinct).
    CountCol {
        /// Unprojected table column index.
        col: FieldId,
    },
    /// `MIN(col)` with target Arrow output type.
    Min {
        /// Unprojected table column index.
        col: FieldId,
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
    /// `SUM(col)` with target Arrow output type (`Int64`, `UInt64`, or `Float64`).
    Sum {
        /// Unprojected table column index.
        col: FieldId,
        /// Output Arrow data type.
        data_type: DataType,
    },
}

impl ScandalAggExpr {
    /// Referenced table column, if any.
    #[must_use]
    pub const fn column(&self) -> Option<FieldId> {
        match self {
            Self::CountStar => None,
            Self::CountCol { col }
            | Self::Min { col, .. }
            | Self::Max { col, .. }
            | Self::Sum { col, .. } => Some(*col),
        }
    }

    fn to_scandal_agg_kind(&self) -> AggKind {
        match self {
            Self::CountStar | Self::CountCol { .. } => AggKind::CountStar,
            Self::Min { col, .. } => AggKind::Min {
                col: *col,
                order: AggFloatOrder::SkipNaN,
            },
            Self::Max { col, .. } => AggKind::Max {
                col: *col,
                order: AggFloatOrder::SkipNaN,
            },
            Self::Sum { col, data_type } => {
                let is_int = matches!(data_type, DataType::Int64 | DataType::UInt64);
                let ptype = if is_int { PType::I64 } else { PType::F64 };
                AggKind::Sum {
                    col: *col,
                    accum_type: DType::Primitive(ptype, Nullability::Nullable),
                    overflow: SumOverflow::Checked,
                    empty: SumEmpty::Null,
                    nan_policy: SumNanPolicy::Propagate,
                }
            }
        }
    }

    fn to_zone_agg_spec(&self) -> AggSpec {
        match self {
            Self::CountStar => AggSpec {
                column: None,
                op: AggOp::Count,
            },
            Self::CountCol { col } => AggSpec {
                column: Some(*col),
                op: AggOp::Count,
            },
            Self::Min { col, .. } => AggSpec {
                column: Some(*col),
                op: AggOp::Min,
            },
            Self::Max { col, .. } => AggSpec {
                column: Some(*col),
                op: AggOp::Max,
            },
            Self::Sum { col, .. } => AggSpec {
                column: Some(*col),
                op: AggOp::Sum,
            },
        }
    }
}

/// Telemetry counters recorded by a [`ScandalAggExec`] execution.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ScandalAggTelemetry {
    /// Number of zones answered completely in 0 leaf I/O from `ZoneSource` summaries.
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

/// DataFusion 56 [`ExecutionPlan`] executing ungrouped aggregates directly over [`ScandalExec`]
/// via [`ScanAggState`].
#[derive(Debug)]
pub struct ScandalAggExec {
    source: Arc<ScandalExec>,
    mode: AggregateMode,
    aggs: Vec<ScandalAggExpr>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<SharedAggCounters>,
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
        }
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

    async fn evaluate_single_row(&self) -> DFResult<RecordBatch> {
        let mut zone_cols = Vec::new();
        for pred in self.source.pushed_predicates() {
            collect_predicate_cols(pred, &mut zone_cols);
        }
        for agg in &self.aggs {
            if let Some(col) = agg.column() {
                zone_cols.push(col);
            }
        }
        zone_cols.sort_unstable();
        zone_cols.dedup();

        let (root_plan, _bp, _open_cols, scheduler, pump, _cloud) = self
            .source
            .open_plan_with_zone_cols(&zone_cols, true)
            .await?;

        let kinds: Vec<AggKind> = self
            .aggs
            .iter()
            .map(ScandalAggExpr::to_scandal_agg_kind)
            .collect();
        let mut agg_state = ScanAggState::new(&kinds);
        let mut exact_bounds: Vec<Option<DynamicValue>> = vec![None; self.aggs.len()];

        let mut units = Vec::new();
        flatten_concat_units(&root_plan, &mut units);

        let mut filter_cols = Vec::new();
        for pred in self.source.pushed_predicates() {
            collect_predicate_cols(pred, &mut filter_cols);
        }
        filter_cols.sort_unstable();
        filter_cols.dedup();

        let compiled_falsifiers: Vec<FalsifyExpr> = self
            .source
            .pushed_predicates()
            .iter()
            .map(FalsifyExpr::compile)
            .collect();

        let mut folded_zones = 0_u64;
        let mut fallback_zones = 0_u64;
        let mut uncertain_plans: Vec<Arc<Plan>> = Vec::new();
        // Keyed by sorted bitmask / Vec<usize> of fallback aggregate indices on already-satisfied zones!
        let mut satisfied_fallback_plans: Vec<(Vec<usize>, Arc<Plan>)> = Vec::new();

        {
            let io_scope = scheduler.scope();
            let mut io_sess = scheduler.session(&io_scope);
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&io_scope));
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);

            for unit in units {
                if unit.row_count() == 0 {
                    continue;
                }
                let Plan::Zoned {
                    ref data,
                    ref zones,
                } = *unit
                else {
                    fallback_zones += 1;
                    uncertain_plans.push(unit);
                    continue;
                };
                let bounds = zones.zone_bounds();
                let nzones = bounds.len();
                if nzones == 0 {
                    continue;
                }
                let live_mask = ZoneMask {
                    live: vec![true; nzones],
                };

                // Pre-query sound `ZoneStats` on filter columns when predicates exist.
                let mut filter_col_stats: FxHashMap<FieldId, Vec<(ZoneStats, u64)>> =
                    FxHashMap::default();
                for &fcol in &filter_cols {
                    let vx_col_dtype =
                        self.source
                            .table_schema()
                            .fields()
                            .get(fcol.0)
                            .and_then(|fld| {
                                self.source
                                    .vortex_session()
                                    .arrow()
                                    .from_arrow_field(fld.as_ref())
                                    .ok()
                            });
                    let is_float_col = vx_col_dtype.as_ref().is_some_and(DType::is_float);
                    let has_direct = zones.zone_stats(0, fcol).is_some();
                    let mins = if has_direct {
                        None
                    } else {
                        poll_zone_agg(
                            zones.as_ref(),
                            AggSpec {
                                column: Some(fcol),
                                op: AggOp::Min,
                            },
                            &live_mask,
                            nzones,
                            &mut io_cx,
                            &mut cx,
                        )
                    };
                    let maxs = if has_direct {
                        None
                    } else {
                        poll_zone_agg(
                            zones.as_ref(),
                            AggSpec {
                                column: Some(fcol),
                                op: AggOp::Max,
                            },
                            &live_mask,
                            nzones,
                            &mut io_cx,
                            &mut cx,
                        )
                    };
                    let cnts = if has_direct {
                        None
                    } else {
                        poll_zone_agg(
                            zones.as_ref(),
                            AggSpec {
                                column: Some(fcol),
                                op: AggOp::Count,
                            },
                            &live_mask,
                            nzones,
                            &mut io_cx,
                            &mut cx,
                        )
                    };
                    let mut z_vec = Vec::with_capacity(nzones);
                    for z in 0..nzones {
                        let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
                        if let Some(direct_st) = zones.zone_stats(z, fcol) {
                            z_vec.push((direct_st.clone(), z_rows));
                            continue;
                        }
                        let lo = vx_col_dtype
                            .as_ref()
                            .and_then(|dt| {
                                mins.as_ref()
                                    .and_then(|v| v.get(z))
                                    .and_then(|s| summary_f64_to_typed_scalar(s, dt))
                            })
                            .map(|s| ZoneStats::widen_min_zero(&s));
                        let hi = vx_col_dtype
                            .as_ref()
                            .and_then(|dt| {
                                maxs.as_ref()
                                    .and_then(|v| v.get(z))
                                    .and_then(|s| summary_f64_to_typed_scalar(s, dt))
                            })
                            .map(|s| ZoneStats::widen_max_zero(&s));
                        let null_count = cnts.as_ref().and_then(|v| match v.get(z) {
                            Some(Summary::ExactCount(nn)) if *nn <= z_rows => Some(z_rows - *nn),
                            _ => None,
                        });
                        // `ParquetZoneSource::eval_aggregate(Min/Max)` emits `Summary::Scalar` ONLY
                        // when `st.is_exact && st.nan_count == Some(0)`!
                        let has_exact_bounds = lo.is_some() && hi.is_some();
                        let nan_count = if !is_float_col || has_exact_bounds {
                            Some(0)
                        } else {
                            None
                        };
                        z_vec.push((
                            ZoneStats {
                                min: lo,
                                max: hi,
                                null_count,
                                nan_count,
                                is_exact: has_exact_bounds,
                            },
                            z_rows,
                        ));
                    }
                    filter_col_stats.insert(fcol, z_vec);
                }

                let mut per_agg_summaries: Vec<Option<Vec<Summary>>> =
                    Vec::with_capacity(self.aggs.len());
                for agg in &self.aggs {
                    let summaries = poll_zone_agg(
                        zones.as_ref(),
                        agg.to_zone_agg_spec(),
                        &live_mask,
                        nzones,
                        &mut io_cx,
                        &mut cx,
                    );
                    per_agg_summaries.push(summaries);
                }

                for z in 0..nzones {
                    let Some(z_range) = bounds.range(z) else {
                        continue;
                    };
                    if z_range.start >= z_range.end {
                        continue;
                    }
                    // Check if ANY predicate falsifies zone `z` (pruned in 0 leaf I/O!).
                    if self
                        .source
                        .pushed_predicates()
                        .iter()
                        .zip(&compiled_falsifiers)
                        .any(|(p, cf)| zone_falsifies_pred(p, cf, z, &filter_col_stats))
                    {
                        folded_zones += 1;
                        continue;
                    }
                    let all_satisfied = self
                        .source
                        .pushed_predicates()
                        .iter()
                        .all(|p| zone_satisfies_pred(p, z, &filter_col_stats));

                    if ScanAggState::can_pushdown(RowSpace::Dense, all_satisfied) {
                        let mut missing_slots = Vec::new();
                        for (idx, agg) in self.aggs.iter().enumerate() {
                            let summary_opt =
                                per_agg_summaries[idx].as_ref().and_then(|v| v.get(z));
                            if let Some(summary) = summary_opt
                                && fold_typed_zone_summary(
                                    idx,
                                    agg,
                                    summary,
                                    &mut agg_state,
                                    &mut exact_bounds,
                                )
                            {
                                // Folded in 0 leaf I/O!
                            } else {
                                missing_slots.push(idx);
                            }
                        }
                        if missing_slots.is_empty() {
                            folded_zones += 1;
                        } else {
                            fallback_zones += 1;
                            let sliced = WindowedPlan::slice(data, z_range);
                            satisfied_fallback_plans.push((missing_slots, sliced));
                        }
                    } else {
                        fallback_zones += 1;
                        let sliced = WindowedPlan::slice(data, z_range);
                        uncertain_plans.push(sliced);
                    }
                }
            }
        }

        // 1. Scan satisfied zones that had partial `Summary::Fallback` slots (0 filter columns read!).
        if !satisfied_fallback_plans.is_empty() {
            let mut needed_slot_mask = vec![false; self.aggs.len()];
            for (slots, _) in &satisfied_fallback_plans {
                for &s in slots {
                    needed_slot_mask[s] = true;
                }
            }
            let active_slots: Vec<usize> = needed_slot_mask
                .iter()
                .enumerate()
                .filter_map(|(i, &b)| b.then_some(i))
                .collect();
            let plans_only: Vec<Arc<Plan>> = satisfied_fallback_plans
                .into_iter()
                .map(|(_, p)| p)
                .collect();
            scan_and_fold_plans(
                plans_only,
                None,
                &active_slots,
                &self.aggs,
                self.source.table_schema(),
                &mut agg_state,
                &mut exact_bounds,
                &scheduler,
                &pump,
                self.source.vortex_session(),
            )
            .await?;
        }

        // 2. Scan uncertain boundary zones with full pushed predicates active!
        if !uncertain_plans.is_empty() {
            let combined_filter = match self.source.pushed_predicates().len() {
                0 => None,
                1 => self.source.pushed_predicates().first().cloned(),
                _ => Some(PredicateExpr::And(self.source.pushed_predicates().to_vec())),
            };
            let all_slots: Vec<usize> = (0..self.aggs.len()).collect();
            scan_and_fold_plans(
                uncertain_plans,
                combined_filter.as_ref(),
                &all_slots,
                &self.aggs,
                self.source.table_schema(),
                &mut agg_state,
                &mut exact_bounds,
                &scheduler,
                &pump,
                self.source.vortex_session(),
            )
            .await?;
        }

        let pm = pump.metrics();
        self.counters.record(ScandalAggTelemetry {
            zones_folded_zero_io: folded_zones,
            zones_scanned_fallback: fallback_zones,
            physical_gets: pm.physical_gets,
            bytes_transferred: pm.bytes_read,
        });

        finalize_agg_batch(&self.aggs, agg_state, &exact_bounds, &self.output_schema)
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
                ScandalAggExpr::Min { col, .. } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "MIN({cname})")?;
                }
                ScandalAggExpr::Max { col, .. } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "MAX({cname})")?;
                }
                ScandalAggExpr::Sum { col, .. } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "SUM({cname})")?;
                }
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
        if partition > 0 {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                futures::stream::empty(),
            )));
        }

        let exec_clone = Self {
            source: Arc::clone(&self.source),
            mode: self.mode,
            aggs: self.aggs.clone(),
            output_schema: Arc::clone(&self.output_schema),
            output_partitions: self.output_partitions,
            cache: Arc::clone(&self.cache),
            metrics: self.metrics.clone(),
            counters: Arc::clone(&self.counters),
        };
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let single_fut = async move {
            let batch = exec_clone.evaluate_single_row().await?;
            baseline.record_output(batch.num_rows());
            baseline.done();
            Ok::<RecordBatch, DataFusionError>(batch)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            out_schema,
            futures::stream::once(single_fut),
        )))
    }
}

fn flatten_concat_units(plan: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
    match plan.as_ref() {
        Plan::Concat { children, .. } => {
            for c in children {
                flatten_concat_units(c, out);
            }
        }
        _ => out.push(Arc::clone(plan)),
    }
}

fn collect_predicate_cols(pred: &PredicateExpr, out: &mut Vec<FieldId>) {
    match pred {
        PredicateExpr::Column(c) | PredicateExpr::IsNull(c) | PredicateExpr::IsNotNull(c) => {
            out.push(*c);
        }
        PredicateExpr::Compare { col, .. }
        | PredicateExpr::Contains { col, .. }
        | PredicateExpr::StartsWith { col, .. }
        | PredicateExpr::EndsWith { col, .. }
        | PredicateExpr::Fallible { col, .. } => out.push(*col),
        PredicateExpr::ColCmp { lhs, rhs, .. } => {
            out.push(*lhs);
            out.push(*rhs);
        }
        PredicateExpr::And(children) => {
            for c in children {
                collect_predicate_cols(c, out);
            }
        }
        PredicateExpr::Or(a, b) => {
            collect_predicate_cols(a, out);
            collect_predicate_cols(b, out);
        }
        PredicateExpr::Not(inner) => collect_predicate_cols(inner, out),
        PredicateExpr::CustomScalar { cols, .. } => out.extend_from_slice(cols),
        PredicateExpr::CustomPredicate { cols, .. } => out.extend_from_slice(cols),
        _ => {}
    }
}

fn scalar_to_dyn_val(s: &Scalar) -> Option<DynamicValue> {
    if s.is_null() {
        return None;
    }
    if let Some(ext) = s.as_extension_opt() {
        return DynamicValue::from_scalar(&ext.to_storage_scalar());
    }
    DynamicValue::from_scalar(s)
}

#[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn summary_f64_to_typed_scalar(summary: &Summary, target_dtype: &DType) -> Option<Scalar> {
    let Summary::Scalar(sc) = summary else {
        return None;
    };
    if sc.dtype().eq_ignore_nullability(target_dtype) {
        return Some(sc.clone());
    }
    let prim = sc.as_primitive_opt()?;
    let v_f64 = match prim.pvalue()? {
        PValue::F64(v) if !v.is_nan() => v,
        PValue::F32(v) if !v.is_nan() => f64::from(v),
        PValue::I64(v) => v as f64,
        _ => return None,
    };
    let nul = target_dtype.nullability();
    match target_dtype {
        DType::Primitive(ptype, _) => match ptype {
            PType::F32 => Some(Scalar::primitive(v_f64 as f32, nul)),
            PType::F64 => Some(Scalar::primitive(v_f64, nul)),
            PType::I8 if v_f64.is_finite() && v_f64.fract() == 0.0 => {
                let i = v_f64 as i64;
                i8::try_from(i).ok().map(|x| Scalar::primitive(x, nul))
            }
            PType::I16 if v_f64.is_finite() && v_f64.fract() == 0.0 => {
                let i = v_f64 as i64;
                i16::try_from(i).ok().map(|x| Scalar::primitive(x, nul))
            }
            PType::I32 if v_f64.is_finite() && v_f64.fract() == 0.0 => {
                let i = v_f64 as i64;
                i32::try_from(i).ok().map(|x| Scalar::primitive(x, nul))
            }
            PType::I64
                if v_f64.is_finite()
                    && v_f64.fract() == 0.0
                    && v_f64.abs() <= 9_007_199_254_740_992.0 =>
            {
                Some(Scalar::primitive(v_f64 as i64, nul))
            }
            PType::U8 if v_f64.is_finite() && v_f64 >= 0.0 && v_f64.fract() == 0.0 => {
                let u = v_f64 as u64;
                u8::try_from(u).ok().map(|x| Scalar::primitive(x, nul))
            }
            PType::U16 if v_f64.is_finite() && v_f64 >= 0.0 && v_f64.fract() == 0.0 => {
                let u = v_f64 as u64;
                u16::try_from(u).ok().map(|x| Scalar::primitive(x, nul))
            }
            PType::U32 if v_f64.is_finite() && v_f64 >= 0.0 && v_f64.fract() == 0.0 => {
                let u = v_f64 as u64;
                u32::try_from(u).ok().map(|x| Scalar::primitive(x, nul))
            }
            PType::U64
                if v_f64.is_finite()
                    && v_f64 >= 0.0
                    && v_f64.fract() == 0.0
                    && v_f64 <= 9_007_199_254_740_992.0 =>
            {
                Some(Scalar::primitive(v_f64 as u64, nul))
            }
            _ => None,
        },
        _ => None,
    }
}

fn poll_zone_agg(
    zones: &dyn scandal::plan::ZoneSource,
    spec: AggSpec,
    live_mask: &ZoneMask,
    nzones: usize,
    io_cx: &mut IoCx<'_>,
    cx: &mut Context<'_>,
) -> Option<Vec<Summary>> {
    let mut fut = zones.eval_aggregate(&spec, live_mask, io_cx);
    match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
        _ => None,
    }
}

const fn negate_compare_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::NotEq,
        CompareOp::NotEq => CompareOp::Eq,
        CompareOp::Lt => CompareOp::Gte,
        CompareOp::Lte => CompareOp::Gt,
        CompareOp::Gt => CompareOp::Lte,
        CompareOp::Gte => CompareOp::Lt,
    }
}

fn zone_falsifies_pred(
    pred: &PredicateExpr,
    compiled: &FalsifyExpr,
    z: usize,
    stats: &FxHashMap<FieldId, Vec<(ZoneStats, u64)>>,
) -> bool {
    if let PredicateExpr::IsNotNull(col) = pred
        && let Some((st, zone_rows)) = stats.get(col).and_then(|v| v.get(z))
        && st.null_count == Some(*zone_rows)
    {
        return true;
    }
    compiled.eval(&|col| stats.get(&col).and_then(|v| v.get(z)).map(|(st, _)| st))
}

fn zone_satisfies_pred(
    pred: &PredicateExpr,
    z: usize,
    stats: &FxHashMap<FieldId, Vec<(ZoneStats, u64)>>,
) -> bool {
    match pred {
        PredicateExpr::Literal(true) | PredicateExpr::Exists => true,
        PredicateExpr::And(children) => children.iter().all(|c| zone_satisfies_pred(c, z, stats)),
        PredicateExpr::Or(a, b) => {
            zone_satisfies_pred(a, z, stats) || zone_satisfies_pred(b, z, stats)
        }
        PredicateExpr::IsNotNull(col) => stats
            .get(col)
            .and_then(|v| v.get(z))
            .is_some_and(|(st, _)| st.null_count == Some(0)),
        PredicateExpr::IsNull(col) => stats
            .get(col)
            .and_then(|v| v.get(z))
            .is_some_and(|(st, zone_rows)| st.null_count == Some(*zone_rows)),
        PredicateExpr::Compare { op, mode, col, lit } => {
            if lit.is_null() {
                return false;
            }
            let Some((st, _)) = stats.get(col).and_then(|v| v.get(z)) else {
                return false;
            };
            // Every row in the zone must be non-null, non-NaN, and backed by exact non-truncated
            // bounds; under those invariants, `forall x: x op lit` <=> `not exists x: x (~op) lit`!
            if !st.is_exact || st.null_count != Some(0) || st.nan_count != Some(0) {
                return false;
            }
            let negated = PredicateExpr::Compare {
                op: negate_compare_op(*op),
                mode: *mode,
                col: *col,
                lit: lit.clone(),
            };
            FalsifyExpr::compile(&negated).eval(&|c| (c == *col).then_some(st))
        }
        other => SatisfyExpr::compile(other)
            .eval(&|col| stats.get(&col).and_then(|v| v.get(z)).map(|(st, _)| st)),
    }
}

fn fold_typed_zone_summary(
    idx: usize,
    agg: &ScandalAggExpr,
    summary: &Summary,
    agg_state: &mut ScanAggState,
    exact_bounds: &mut [Option<DynamicValue>],
) -> bool {
    match (agg, summary) {
        (ScandalAggExpr::CountStar | ScandalAggExpr::CountCol { .. }, Summary::ExactCount(_)) => {
            agg_state.fold_summary(idx, summary)
        }
        (ScandalAggExpr::Min { .. }, Summary::Scalar(s)) => {
            let Some(dv) = scalar_to_dyn_val(s) else {
                return false;
            };
            if let Some(f) = dyn_val_to_f64(&dv) {
                let _ = agg_state.fold_summary(idx, &Summary::Scalar(Scalar::from(f)));
            }
            update_exact_bound(&mut exact_bounds[idx], dv, false);
            true
        }
        (ScandalAggExpr::Max { .. }, Summary::Scalar(s)) => {
            let Some(dv) = scalar_to_dyn_val(s) else {
                return false;
            };
            if let Some(f) = dyn_val_to_f64(&dv) {
                let _ = agg_state.fold_summary(idx, &Summary::Scalar(Scalar::from(f)));
            }
            update_exact_bound(&mut exact_bounds[idx], dv, true);
            true
        }
        (ScandalAggExpr::Sum { data_type, .. }, Summary::Scalar(s)) => {
            let is_int = matches!(data_type, DataType::Int64 | DataType::UInt64);
            if is_int {
                let Some(v) = scalar_to_i64_exact(s) else {
                    return false;
                };
                agg_state.fold_summary(idx, &Summary::Scalar(Scalar::from(v)))
            } else {
                let Some(dv) = scalar_to_dyn_val(s) else {
                    return false;
                };
                let Some(v) = dyn_val_to_f64(&dv) else {
                    return false;
                };
                agg_state.fold_summary(idx, &Summary::Scalar(Scalar::from(v)))
            }
        }
        _ => false,
    }
}

fn update_exact_bound(slot: &mut Option<DynamicValue>, candidate: DynamicValue, is_max: bool) {
    match slot {
        None => *slot = Some(candidate),
        Some(cur) => {
            let replace = if is_max {
                candidate.partial_cmp_value(cur) == Some(CmpOrdering::Greater)
            } else {
                candidate.partial_cmp_value(cur) == Some(CmpOrdering::Less)
            };
            if replace {
                *slot = Some(candidate);
            }
        }
    }
}

fn dyn_val_to_f64(dv: &DynamicValue) -> Option<f64> {
    match dv {
        DynamicValue::I64(v) => Some(*v as f64),
        DynamicValue::U64(v) => Some(*v as f64),
        DynamicValue::F64(v) => Some(*v),
        _ => None,
    }
}

fn scalar_to_i64_exact(s: &Scalar) -> Option<i64> {
    let prim = s.as_primitive_opt()?;
    match prim.pvalue()? {
        PValue::I8(v) => Some(i64::from(v)),
        PValue::I16(v) => Some(i64::from(v)),
        PValue::I32(v) => Some(i64::from(v)),
        PValue::I64(v) => Some(v),
        PValue::U8(v) => Some(i64::from(v)),
        PValue::U16(v) => Some(i64::from(v)),
        PValue::U32(v) => Some(i64::from(v)),
        PValue::U64(v) => i64::try_from(v).ok(),
        PValue::F64(v)
            if v.is_finite() && v.fract() == 0.0 && v.abs() <= 9_007_199_254_740_992.0 =>
        {
            #[expect(clippy::cast_possible_truncation)]
            Some(v as i64)
        }
        _ => None,
    }
}

#[expect(clippy::too_many_arguments)]
async fn scan_and_fold_plans(
    plans: Vec<Arc<Plan>>,
    filter: Option<&PredicateExpr>,
    active_slots: &[usize],
    aggs: &[ScandalAggExpr],
    table_schema: &SchemaRef,
    agg_state: &mut ScanAggState,
    exact_bounds: &mut [Option<DynamicValue>],
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
    session: &vortex_session::VortexSession,
) -> DFResult<()> {
    let mut proj_cols_vec: Vec<FieldId> = Vec::new();
    for &slot in active_slots {
        if let Some(col) = aggs[slot].column() {
            proj_cols_vec.push(col);
        }
    }
    proj_cols_vec.sort_unstable();
    proj_cols_vec.dedup();

    let proj_schema_fields: Vec<_> = proj_cols_vec
        .iter()
        .filter_map(|fid| table_schema.fields().get(fid.0).cloned())
        .collect();
    let proj_schema = Arc::new(Schema::new(proj_schema_fields));

    let total_rows: u64 = plans.iter().map(|p| p.row_count()).sum();
    if total_rows == 0 {
        return Ok(());
    }
    let dtype = plans
        .first()
        .and_then(|p| crate::exec::infer_plan_dtype(p).ok())
        .unwrap_or(DType::Null);
    let root = if plans.len() == 1 {
        Arc::clone(&plans[0])
    } else {
        Arc::new(Plan::Concat {
            row_count: total_rows,
            row_space: RowSpace::Dense,
            dtype,
            children: plans,
        })
    };

    let proj_mask = ColMask::from_indices(proj_cols_vec.clone());
    let bp = Arc::new(Blueprint::compile(
        filter,
        proj_mask,
        Vec::new(),
        RowSpace::Dense,
    ));
    let scan = Arc::new(
        Scan::open_with_scheduler(root, bp, Arc::clone(scheduler), OrderMode::Unordered)
            .with_session(session.clone()),
    );
    let mut ps = PartitionStream::new(scan, Arc::clone(pump));
    if !proj_schema.fields().is_empty() {
        ps = ps.with_schema(proj_schema);
    }

    while let Some(batch) = ps.try_next().await.map_err(vortex_to_df_err)? {
        let n = batch.num_rows();
        if n == 0 {
            continue;
        }
        for &slot in active_slots {
            match &aggs[slot] {
                ScandalAggExpr::CountStar => {
                    let _ = agg_state
                        .fold_summary(slot, &Summary::ExactCount(u64::try_from(n).unwrap_or(0)));
                }
                ScandalAggExpr::CountCol { col } => {
                    if let Ok(pos) = proj_cols_vec.binary_search(col)
                        && let Some(arr) = batch.columns().get(pos)
                    {
                        let non_null = n.saturating_sub(arr.null_count());
                        let _ = agg_state.fold_summary(
                            slot,
                            &Summary::ExactCount(u64::try_from(non_null).unwrap_or(0)),
                        );
                    }
                }
                ScandalAggExpr::Min { col, .. } => {
                    if let Ok(pos) = proj_cols_vec.binary_search(col)
                        && let Some(arr) = batch.columns().get(pos)
                    {
                        fold_arrow_minmax(arr, false, &mut exact_bounds[slot]);
                    }
                }
                ScandalAggExpr::Max { col, .. } => {
                    if let Ok(pos) = proj_cols_vec.binary_search(col)
                        && let Some(arr) = batch.columns().get(pos)
                    {
                        fold_arrow_minmax(arr, true, &mut exact_bounds[slot]);
                    }
                }
                ScandalAggExpr::Sum { col, .. } => {
                    if let Ok(pos) = proj_cols_vec.binary_search(col)
                        && let Some(arr) = batch.columns().get(pos)
                    {
                        fold_arrow_sum(arr, &mut agg_state.slots[slot]);
                    }
                }
            }
        }
    }
    let _ = RowSet::empty();
    Ok(())
}

fn fold_arrow_minmax(arr: &ArrowArrayRef, is_max: bool, bound: &mut Option<DynamicValue>) {
    if arr.len() == arr.null_count() {
        return;
    }
    macro_rules! scan_int {
        ($t:ty, $conv:ident) => {{
            let a = arr.as_primitive::<$t>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    update_exact_bound(bound, DynamicValue::$conv(a.value(i).into()), is_max);
                }
            }
        }};
    }
    match arr.data_type() {
        DataType::Int8 => scan_int!(Int8Type, I64),
        DataType::Int16 => scan_int!(Int16Type, I64),
        DataType::Int32 => scan_int!(Int32Type, I64),
        DataType::Date32 => scan_int!(Date32Type, I64),
        DataType::Int64 => scan_int!(Int64Type, I64),
        DataType::Date64 => scan_int!(Date64Type, I64),
        DataType::UInt8 => scan_int!(UInt8Type, U64),
        DataType::UInt16 => scan_int!(UInt16Type, U64),
        DataType::UInt32 => scan_int!(UInt32Type, U64),
        DataType::UInt64 => scan_int!(UInt64Type, U64),
        DataType::Float32 => {
            let a = arr.as_primitive::<Float32Type>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    let v = f64::from(a.value(i));
                    if !v.is_nan() {
                        update_exact_bound(bound, DynamicValue::F64(v), is_max);
                    }
                }
            }
        }
        DataType::Float64 => {
            let a = arr.as_primitive::<Float64Type>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    let v = a.value(i);
                    if !v.is_nan() {
                        update_exact_bound(bound, DynamicValue::F64(v), is_max);
                    }
                }
            }
        }
        DataType::Utf8 => {
            let a = arr.as_string::<i32>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    update_exact_bound(bound, DynamicValue::from(a.value(i)), is_max);
                }
            }
        }
        DataType::Utf8View => {
            let a = arr.as_string_view();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    update_exact_bound(bound, DynamicValue::from(a.value(i)), is_max);
                }
            }
        }
        _ => {}
    }
}

fn fold_arrow_sum(arr: &ArrowArrayRef, slot: &mut ScanAggSlot) {
    if arr.len() == arr.null_count() {
        return;
    }
    let ScanAggSlot::Sum { acc, is_i64 } = slot else {
        return;
    };
    if *is_i64 {
        macro_rules! sum_int {
            ($t:ty) => {{
                let a = arr.as_primitive::<$t>();
                for i in 0..a.len() {
                    if a.is_valid(i) {
                        acc.push_i64(i64::try_from(a.value(i)).unwrap_or(0));
                    }
                }
            }};
        }
        match arr.data_type() {
            DataType::Int8 => sum_int!(Int8Type),
            DataType::Int16 => sum_int!(Int16Type),
            DataType::Int32 => sum_int!(Int32Type),
            DataType::Int64 => sum_int!(Int64Type),
            DataType::UInt8 => sum_int!(UInt8Type),
            DataType::UInt16 => sum_int!(UInt16Type),
            DataType::UInt32 => sum_int!(UInt32Type),
            DataType::UInt64 => {
                let a = arr.as_primitive::<UInt64Type>();
                for i in 0..a.len() {
                    if a.is_valid(i) {
                        match i64::try_from(a.value(i)) {
                            Ok(v) => acc.push_i64(v),
                            Err(_) => {
                                acc.push_i64(i64::MAX);
                                acc.push_i64(i64::MAX);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    } else {
        match arr.data_type() {
            DataType::Float32 => {
                let a = arr.as_primitive::<Float32Type>();
                for i in 0..a.len() {
                    if a.is_valid(i) {
                        acc.push_f64(f64::from(a.value(i)));
                    }
                }
            }
            DataType::Float64 => {
                let a = arr.as_primitive::<Float64Type>();
                for i in 0..a.len() {
                    if a.is_valid(i) {
                        acc.push_f64(a.value(i));
                    }
                }
            }
            _ => {}
        }
    }
}

fn finalize_agg_batch(
    aggs: &[ScandalAggExpr],
    agg_state: ScanAggState,
    exact_bounds: &[Option<DynamicValue>],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(aggs.len());
    for (idx, (agg, slot)) in aggs.iter().zip(agg_state.slots).enumerate() {
        let target_dt = output_schema
            .fields()
            .get(idx)
            .map_or(&DataType::Int64, |f| f.data_type());
        let sv = match (agg, slot) {
            (
                ScandalAggExpr::CountStar | ScandalAggExpr::CountCol { .. },
                ScanAggSlot::CountStar(n),
            ) => ScalarValue::Int64(Some(i64::try_from(n).unwrap_or(i64::MAX))),
            (ScandalAggExpr::Min { .. } | ScandalAggExpr::Max { .. }, _) => {
                match &exact_bounds[idx] {
                    Some(dv) => dyn_val_to_df_scalar(dv, target_dt)?,
                    None => ScalarValue::try_from(target_dt)?,
                }
            }
            (ScandalAggExpr::Sum { .. }, ScanAggSlot::Sum { acc, is_i64 }) => {
                if is_i64 {
                    match acc.finish_i64() {
                        scandal::morsel::SumResult::Value(v) => match i64::try_from(v) {
                            Ok(v64) => ScalarValue::Int64(Some(v64)),
                            Err(_) => {
                                return Err(DataFusionError::Execution(
                                    "Arithmetic overflow in Int64 SUM aggregate".to_string(),
                                ));
                            }
                        },
                        scandal::morsel::SumResult::Null => ScalarValue::Int64(None),
                        scandal::morsel::SumResult::Overflow => {
                            return Err(DataFusionError::Execution(
                                "Arithmetic overflow in Int64 SUM aggregate".to_string(),
                            ));
                        }
                    }
                } else {
                    match acc.finish_f64() {
                        Some(v) => ScalarValue::Float64(Some(v)),
                        None => ScalarValue::try_from(target_dt)?,
                    }
                }
            }
            _ => ScalarValue::try_from(target_dt)?,
        };
        let arr = sv.to_array_of_size(1)?;
        let casted = if arr.data_type() == target_dt {
            arr
        } else {
            arrow_cast::cast(arr.as_ref(), target_dt).map_err(DataFusionError::from)?
        };
        columns.push(casted);
    }
    RecordBatch::try_new(Arc::clone(output_schema), columns).map_err(DataFusionError::from)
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
        DataType::Utf8View => match dv {
            DynamicValue::Utf8(s) => ScalarValue::Utf8View(Some(s.to_string())),
            _ => ScalarValue::try_from(target_dt)?,
        },
        _ => ScalarValue::try_from(target_dt)?,
    })
}
