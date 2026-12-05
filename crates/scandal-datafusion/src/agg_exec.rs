//! DataFusion 56 [`ExecutionPlan`] (`ScandalAggExec`) executing ungrouped `COUNT(*)`, `COUNT(col)`,
//! `MIN(col)`, `MAX(col)`, and `SUM(col)` via open Vortex v3 `AggRequest` + `AccumulatorRef`
//! (`ScanAggState` + `Emit::Aggregate`), folding satisfied zones in 0 leaf I/O and scanning only
//! uncertain/fallback zones.

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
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
use rustc_hash::FxHashMap;
use scandal::compile::{Blueprint, CompareOp, FalsifyExpr, PredicateExpr, SatisfyExpr, ZoneStats};
use scandal::host::{DynamicValue, SharedIoPump};
use scandal::io::IoScheduler;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, FieldId, IoCx, NumericalAggregateOpts,
    Plan, ZoneMask,
};
use scandal::scan::{OrderMode, Scan, ScanAggState};
use scandal::split::WindowedPlan;
use vortex_array::aggregate_fn::fns::{
    count::Count as VxCount, max::Max, min::Min, nan_count::NanCount, sum_v2::SumV2,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::{PValue, Scalar};
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexError;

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

    /// Lowers this descriptor into an open Vortex v3 [`AggRequest`] over `root_dtype`.
    pub fn to_agg_request(&self, root_dtype: &DType) -> DFResult<AggRequest> {
        match self {
            Self::CountStar => Ok(AggRequest::row_count()),
            Self::CountCol { col } => AggRequest::top_field(
                root_dtype,
                *col,
                VxCount.bind(NumericalAggregateOpts { skip_nans: false }),
            )
            .map_err(vortex_to_df_err),
            Self::Min { col, .. } => AggRequest::top_field(
                root_dtype,
                *col,
                Min.bind(NumericalAggregateOpts { skip_nans: true }),
            )
            .map_err(vortex_to_df_err),
            Self::Max { col, .. } => AggRequest::top_field(
                root_dtype,
                *col,
                Max.bind(NumericalAggregateOpts { skip_nans: true }),
            )
            .map_err(vortex_to_df_err),
            Self::Sum { col, .. } => AggRequest::top_field(
                root_dtype,
                *col,
                SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
            )
            .map_err(vortex_to_df_err),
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

struct DTypeAggGroup {
    dtype: DType,
    requests: Vec<AggRequest>,
    agg_state: ScanAggState,
    satisfied_fallback_by_slots: Vec<(Vec<usize>, Vec<Arc<Plan>>)>,
    uncertain_plans: Vec<Arc<Plan>>,
}

impl DTypeAggGroup {
    fn try_new(dtype: DType, aggs: &[ScandalAggExpr]) -> DFResult<Self> {
        let requests: Vec<AggRequest> = aggs
            .iter()
            .map(|a| a.to_agg_request(&dtype))
            .collect::<DFResult<_>>()?;
        let agg_state = ScanAggState::try_new(&requests).map_err(map_agg_vortex_err)?;
        Ok(Self {
            dtype,
            requests,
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

/// DataFusion 56 [`ExecutionPlan`] executing ungrouped aggregates directly over [`ScandalExec`]
/// via [`ScanAggState`] (`AggregateFnRef` + `AccumulatorRef`).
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

        let fallback_schema_dtype = self
            .source
            .vortex_session()
            .arrow()
            .from_arrow_schema(self.source.table_schema().as_ref())
            .unwrap_or(DType::Null);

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

        let mut groups: Vec<DTypeAggGroup> = Vec::new();
        let mut folded_zones = 0_u64;
        let mut fallback_zones = 0_u64;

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
                let unit_dtype = crate::exec::infer_plan_dtype(&unit)
                    .unwrap_or_else(|_| fallback_schema_dtype.clone());
                let g_idx = find_or_insert_group(&mut groups, &unit_dtype, &self.aggs)?;

                let Plan::Zoned {
                    ref data,
                    ref zones,
                } = *unit
                else {
                    fallback_zones += 1;
                    groups[g_idx].uncertain_plans.push(unit);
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

                // Query sound `ZoneStats` on filter columns when predicates exist.
                let mut filter_col_stats: FxHashMap<FieldId, Vec<(ZoneStats, u64)>> =
                    FxHashMap::default();
                for &fcol in &filter_cols {
                    let has_direct = zones.zone_stats(0, fcol).is_some();
                    let mins = if has_direct {
                        None
                    } else {
                        AggRequest::top_field(
                            &unit_dtype,
                            fcol,
                            Min.bind(NumericalAggregateOpts { skip_nans: true }),
                        )
                        .ok()
                        .and_then(|req| {
                            poll_zone_agg(
                                zones.as_ref(),
                                &req,
                                &live_mask,
                                nzones,
                                &mut io_cx,
                                &mut cx,
                            )
                        })
                    };
                    let maxs = if has_direct {
                        None
                    } else {
                        AggRequest::top_field(
                            &unit_dtype,
                            fcol,
                            Max.bind(NumericalAggregateOpts { skip_nans: true }),
                        )
                        .ok()
                        .and_then(|req| {
                            poll_zone_agg(
                                zones.as_ref(),
                                &req,
                                &live_mask,
                                nzones,
                                &mut io_cx,
                                &mut cx,
                            )
                        })
                    };
                    let cnts = if has_direct {
                        None
                    } else {
                        AggRequest::top_field(
                            &unit_dtype,
                            fcol,
                            VxCount.bind(NumericalAggregateOpts { skip_nans: false }),
                        )
                        .ok()
                        .and_then(|req| {
                            poll_zone_agg(
                                zones.as_ref(),
                                &req,
                                &live_mask,
                                nzones,
                                &mut io_cx,
                                &mut cx,
                            )
                        })
                    };

                    let is_float_col = match &unit_dtype {
                        DType::Struct(sf, _) => {
                            sf.field_by_index(fcol.0).is_some_and(|dt| dt.is_float())
                        }
                        dt => dt.is_float(),
                    };
                    let nans = if has_direct || !is_float_col {
                        None
                    } else {
                        AggRequest::top_field(
                            &unit_dtype,
                            fcol,
                            NanCount.bind(AggregateEmptyOptions),
                        )
                        .ok()
                        .and_then(|req| {
                            poll_zone_agg(
                                zones.as_ref(),
                                &req,
                                &live_mask,
                                nzones,
                                &mut io_cx,
                                &mut cx,
                            )
                        })
                    };

                    let mut z_vec = Vec::with_capacity(nzones);
                    for z in 0..nzones {
                        let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
                        if let Some(direct_st) = zones.zone_stats(z, fcol) {
                            z_vec.push((direct_st.into_owned(), z_rows));
                            continue;
                        }
                        let lo = mins
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref)
                            .filter(|s| !s.is_null())
                            .map(ZoneStats::widen_min_zero);
                        let hi = maxs
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref)
                            .filter(|s| !s.is_null())
                            .map(ZoneStats::widen_max_zero);
                        let null_count = cnts
                            .as_ref()
                            .and_then(|v| v.get(z))
                            .and_then(Option::as_ref)
                            .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                            .filter(|&nn| nn <= z_rows)
                            .map(|nn| z_rows - nn);
                        let has_exact_bounds = lo.is_some() && hi.is_some();
                        let nan_count = if !is_float_col {
                            Some(0)
                        } else {
                            nans.as_ref()
                                .and_then(|v| v.get(z))
                                .and_then(Option::as_ref)
                                .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                                .filter(|&nc| nc <= z_rows)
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

                let mut per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> =
                    Vec::with_capacity(self.aggs.len());
                for req in &groups[g_idx].requests {
                    let partials =
                        poll_zone_agg(zones.as_ref(), req, &live_mask, nzones, &mut io_cx, &mut cx);
                    per_agg_partials.push(partials);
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

                    if ScanAggState::can_pushdown(all_satisfied) {
                        let mut missing_slots = Vec::new();
                        for idx in 0..self.aggs.len() {
                            let partial_opt = per_agg_partials[idx]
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

        let combined_filter = match self.source.pushed_predicates().len() {
            0 => None,
            1 => self.source.pushed_predicates().first().cloned(),
            _ => Some(PredicateExpr::And(self.source.pushed_predicates().to_vec())),
        };

        let mut group_outputs: Vec<Vec<Scalar>> = Vec::with_capacity(groups.len());
        for mut group in groups {
            // 1. Scan satisfied zones that had partial `None` fallback slots (0 filter columns read!).
            for (missing_slots, plans) in group.satisfied_fallback_by_slots {
                let sub_requests: Vec<AggRequest> = missing_slots
                    .iter()
                    .map(|&s| group.requests[s].clone())
                    .collect();
                if let Some(mut sub_state) = run_aggregate_scan(
                    plans,
                    &group.dtype,
                    None,
                    sub_requests,
                    &scheduler,
                    &pump,
                    self.source.vortex_session(),
                )
                .await?
                {
                    for (src_idx, &dst_idx) in missing_slots.iter().enumerate() {
                        group
                            .agg_state
                            .merge_slot_from(dst_idx, &mut sub_state, src_idx)
                            .map_err(map_agg_vortex_err)?;
                    }
                }
            }

            // 2. Scan uncertain boundary zones with full pushed predicates active!
            if !group.uncertain_plans.is_empty()
                && let Some(mut unc_state) = run_aggregate_scan(
                    group.uncertain_plans,
                    &group.dtype,
                    combined_filter.as_ref(),
                    group.requests.clone(),
                    &scheduler,
                    &pump,
                    self.source.vortex_session(),
                )
                .await?
            {
                group
                    .agg_state
                    .merge_from(&mut unc_state)
                    .map_err(map_agg_vortex_err)?;
            }

            let scalars = group.agg_state.finish().map_err(map_agg_vortex_err)?;
            group_outputs.push(scalars);
        }

        let pm = pump.metrics();
        self.counters.record(ScandalAggTelemetry {
            zones_folded_zero_io: folded_zones,
            zones_scanned_fallback: fallback_zones,
            physical_gets: pm.physical_gets,
            bytes_transferred: pm.bytes_read,
        });

        finalize_agg_batch(&self.aggs, &group_outputs, &self.output_schema)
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

fn find_or_insert_group(
    groups: &mut Vec<DTypeAggGroup>,
    dtype: &DType,
    aggs: &[ScandalAggExpr],
) -> DFResult<usize> {
    if let Some(pos) = groups.iter().position(|g| &g.dtype == dtype) {
        return Ok(pos);
    }
    let idx = groups.len();
    groups.push(DTypeAggGroup::try_new(dtype.clone(), aggs)?);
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

async fn run_aggregate_scan(
    plans: Vec<Arc<Plan>>,
    dtype: &DType,
    filter: Option<&PredicateExpr>,
    requests: Vec<AggRequest>,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
    session: &vortex_session::VortexSession,
) -> DFResult<Option<ScanAggState>> {
    let total_rows: u64 = plans.iter().map(|p| p.row_count()).sum();
    if total_rows == 0 || requests.is_empty() {
        return Ok(None);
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
    let scan = Arc::new(
        Scan::open_with_scheduler(root, bp, Arc::clone(scheduler), OrderMode::Unordered)
            .with_session(session.clone()),
    );
    pump.drive_aggregate(scan)
        .await
        .map(Some)
        .map_err(map_agg_vortex_err)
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

fn poll_zone_agg(
    zones: &dyn scandal::plan::ZoneSource,
    req: &AggRequest,
    live_mask: &ZoneMask,
    nzones: usize,
    io_cx: &mut IoCx<'_>,
    cx: &mut Context<'_>,
) -> Option<Vec<Option<Scalar>>> {
    let mut fut = zones.eval_aggregate(req, live_mask, io_cx);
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
        PredicateExpr::Literal(true) => true,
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

fn scalar_to_dyn_val(s: &Scalar) -> Option<DynamicValue> {
    if s.is_null() {
        return None;
    }
    if let Some(ext) = s.as_extension_opt() {
        return DynamicValue::from_scalar(&ext.to_storage_scalar());
    }
    DynamicValue::from_scalar(s)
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

fn finalize_agg_batch(
    aggs: &[ScandalAggExpr],
    group_outputs: &[Vec<Scalar>],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(aggs.len());
    for (idx, agg) in aggs.iter().enumerate() {
        let target_dt = output_schema
            .fields()
            .get(idx)
            .map_or(&DataType::Int64, |f| f.data_type());
        let sv = match agg {
            ScandalAggExpr::CountStar | ScandalAggExpr::CountCol { .. } => {
                let mut total = 0_u64;
                for grp in group_outputs {
                    if let Some(sc) = grp.get(idx)
                        && let Some(n) = sc.as_primitive_opt().and_then(|p| p.as_::<u64>())
                    {
                        total = total.saturating_add(n);
                    }
                }
                ScalarValue::Int64(Some(i64::try_from(total).unwrap_or(i64::MAX)))
            }
            ScandalAggExpr::Min { .. } | ScandalAggExpr::Max { .. } => {
                let is_max = matches!(agg, ScandalAggExpr::Max { .. });
                let mut bound: Option<DynamicValue> = None;
                for grp in group_outputs {
                    if let Some(sc) = grp.get(idx)
                        && let Some(dv) = scalar_to_dyn_val(sc)
                    {
                        update_exact_bound(&mut bound, dv, is_max);
                    }
                }
                match bound {
                    Some(dv) => dyn_val_to_df_scalar(&dv, target_dt)?,
                    None => ScalarValue::try_from(target_dt)?,
                }
            }
            ScandalAggExpr::Sum { .. } => finalize_sum_column(idx, group_outputs, target_dt)?,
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
