//! DataFusion 56 [`ExecutionPlan`] (`ScandalAggExec`) executing ungrouped `COUNT(*)`, `COUNT(expr)`,
//! `MIN(expr)`, `MAX(expr)`, `SUM(expr)`, and `AVG(expr)` via open Vortex v3 `AggRequest` +
//! `AccumulatorRef` (`ScanAggState` + `Emit::Aggregate`), folding satisfied zones in 0 leaf I/O
//! and scanning only uncertain/fallback zones.
//! Distinct counts stream bounded key sets to the native DataFusion final aggregate.

mod distinct;
mod partial;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::provider::TableIo;
use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, UInt64Array};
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
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, Emit, FieldId,
    NumericalAggregateOpts, TotalOrderFloatExtremum, TotalOrderFloatOpts,
};
use scandal::scan::{OrderMode, Scan};
use scandal_tokio::{SharedScanLease, StreamLease};
use vortex_array::aggregate_fn::fns::{count::Count as VxCount, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_datafusion::convert::TryToDataFusion;
use vortex_error::VortexError;
use vortex_expr::Expression;

use self::distinct::DistinctCount;
use crate::exec::ScandalExec;
use crate::exec::execution::{Execution, RunState};
use crate::expr::{OpenTimeDynamicPruning, PushedPredicate};
use crate::provider::vortex_to_df_err;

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
    /// Exact `COUNT(DISTINCT col)` on an Int64 column in partial mode.
    CountDistinct {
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
            | Self::CountDistinct { col }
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
            | Self::CountDistinct { col }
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
            Self::CountDistinct { col } => {
                out.push(
                    AggRequest::top_field(
                        root_dtype,
                        *col,
                        DistinctCount.bind(AggregateEmptyOptions),
                    )
                    .map_err(vortex_to_df_err)?,
                );
            }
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
/// Pump traffic includes concurrent users of the same runtime.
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

struct SharedAggScanState {
    io: TableIo,
    scan: Arc<Scan>,
    lease: StreamLease,
    counters: Arc<SharedAggCounters>,
}

impl RunState for SharedAggScanState {
    fn is_exhausted(&self) -> bool {
        self.scan.is_exhausted()
    }

    fn cancel(&self) {
        self.scan.cancel();
    }

    fn finish(&self) {
        let metrics = self.io.metrics();
        let telemetry = self.scan.telemetry();
        self.counters.record(ScandalAggTelemetry {
            physical_gets: metrics.physical_gets,
            bytes_transferred: metrics.bytes_read,
            zones_folded_zero_io: telemetry.zones_folded_zero_io,
            zones_scanned_fallback: telemetry.zones_scanned_fallback,
        });
    }
}

/// DataFusion 56 [`ExecutionPlan`] executing ungrouped aggregates directly over [`ScandalExec`]
/// via [`scandal::scan::ScanAggState`] (`AggregateFnRef` + `AccumulatorRef`).
pub struct ScandalAggExec {
    source: Arc<ScandalExec>,
    mode: AggregateMode,
    aggs: Arc<[ScandalAggExpr]>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    counters: Arc<SharedAggCounters>,
    execution: Execution<SharedAggScanState>,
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
            if aggs.iter().any(ScandalAggExpr::requires_streaming_partial) {
                EmissionType::Incremental
            } else {
                EmissionType::Final
            },
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Arc::new(SharedAggCounters::new(&metrics));
        Self {
            source,
            mode,
            aggs: aggs.into(),
            output_schema,
            output_partitions: partitions,
            cache,
            metrics,
            counters,
            execution: Execution::default(),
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

    /// Whether this plan produces an incremental stream of native partial states.
    #[must_use]
    pub fn streams_partials(&self) -> bool {
        self.aggs
            .iter()
            .any(ScandalAggExpr::requires_streaming_partial)
    }

    /// Live telemetry snapshot after execution.
    #[must_use]
    pub fn telemetry(&self) -> ScandalAggTelemetry {
        self.counters.snapshot()
    }

    async fn init_shared_agg_state(
        source: Arc<ScandalExec>,
        aggs: Arc<[ScandalAggExpr]>,
        output_partitions: usize,
        counters: Arc<SharedAggCounters>,
    ) -> DFResult<SharedAggScanState> {
        let streaming = aggs.iter().any(ScandalAggExpr::requires_streaming_partial);
        let pushed_preds = source.pushed_predicates();
        let all_aggs_zone_foldable = aggs.iter().all(|a| {
            matches!(
                a,
                ScandalAggExpr::CountStar
                    | ScandalAggExpr::CountCol { .. }
                    | ScandalAggExpr::Min { .. }
                    | ScandalAggExpr::Max { .. }
                    | ScandalAggExpr::Sum { .. }
            )
        });
        let all_preds_zone_provable = pushed_preds.is_empty()
            || pushed_preds.iter().all(|p| {
                p.expr()
                    .bind(source.table().plan().dtype())
                    .ok()
                    .and_then(|b| EvidenceEvaluator::compile_falsify(&b))
                    .is_some()
            });
        // A DISTINCT measure needs keys, but its companions can still use
        // metadata. Request statistics only for the independent measures.
        let can_zone_fold = (streaming || all_aggs_zone_foldable) && all_preds_zone_provable;

        let mut zone_cols = Vec::new();
        if can_zone_fold {
            for pred in pushed_preds {
                zone_cols.extend_from_slice(pred.referenced_cols());
            }
            for agg in aggs.iter().filter(|agg| !agg.requires_streaming_partial()) {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let compile = |dtype: &DType, preds: &[PushedPredicate]| {
            let filter =
                PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
            let mut requests = Vec::with_capacity(aggs.len() * 2);
            for agg in aggs.iter() {
                agg.push_agg_requests(dtype, &mut requests)?;
            }
            let blueprint = Blueprint::compile_emit_with_session(
                filter,
                Emit::Aggregate(requests),
                source.vortex_session(),
            );
            // Union preserves the set regardless of worker order or batch boundaries.
            Ok(Arc::new(blueprint.with_commutative_aggregates(|req| {
                req.func.is::<DistinctCount>()
            })))
        };
        let opened = source
            .open_plan_for_custom_blueprint(
                &zone_cols,
                &[],
                output_partitions,
                &OpenTimeDynamicPruning::default(),
                compile,
            )
            .await?;

        // All files contribute to the same table-bound requests in scan order.
        // Regrouping by physical type could change checked SUM overflow.
        let builder = opened.scan_builder(&source, OrderMode::Unordered)?;
        let scan = Arc::new(if streaming {
            builder
                .start_partials(partial::MAX_INPUT_ROWS)
                .map_err(map_agg_vortex_err)?
        } else {
            builder.start()
        });
        // Keep pump interest between workers. The execution owns cancellation.
        let mut lease = SharedScanLease::new(Arc::clone(&scan))
            .with_pump(Arc::clone(&opened.io.pump))
            .acquire();
        lease.mark_completed_cleanly();
        Ok(SharedAggScanState {
            io: opened.io,
            scan,
            lease,
            counters,
        })
    }
}

impl DisplayAs for ScandalAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalAggExec: format={}, mode={:?}, aggs=[",
            self.source.format_names(),
            self.mode
        )?;
        let tbl = self.source.table_schema();
        for (i, agg) in self.aggs.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            match agg {
                ScandalAggExpr::CountStar => write!(f, "COUNT(*)")?,
                ScandalAggExpr::CountDistinct { col } => {
                    let cname = tbl.fields().get(col.0).map_or("?", |fl| fl.name().as_str());
                    write!(f, "COUNT(DISTINCT {cname})")?;
                }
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
            self.source.reset_scan(),
            self.mode,
            self.aggs.to_vec(),
            Arc::clone(&self.output_schema),
            self.output_partitions,
        )))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        let mut stats = Statistics::new_unknown(&self.output_schema);
        let rows = match args.partition() {
            None => self.output_partitions,
            Some(p) if p < self.output_partitions => 1,
            Some(p) => {
                return Err(DataFusionError::Internal(format!(
                    "Partition index {p} out of bounds for {} partitions",
                    self.output_partitions
                )));
            }
        };
        if !self.streams_partials() {
            stats.num_rows = Precision::Exact(rows);
        }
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
        let streaming = self.streams_partials();
        if streaming
            && (!matches!(self.mode, AggregateMode::Partial)
                || !self
                    .aggs
                    .iter()
                    .all(ScandalAggExpr::supports_streaming_partial)
                || self.output_schema.fields().len() != self.aggs.len())
        {
            return Err(DataFusionError::Plan(
                "Streaming DISTINCT requires a supported partial aggregate schema".into(),
            ));
        }
        let ticket = self
            .execution
            .claim(partition, self.output_partitions, || {
                Self::init_shared_agg_state(
                    Arc::clone(&self.source),
                    Arc::clone(&self.aggs),
                    self.output_partitions,
                    Arc::clone(&self.counters),
                )
            })?;
        let aggs = Arc::clone(&self.aggs);
        let out_schema = Arc::clone(&self.output_schema);
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        if streaming {
            return Ok(partial::stream(ticket, aggs, out_schema, baseline));
        }
        let schema = Arc::clone(&out_schema);
        let stream = futures::stream::once(async move {
            let batch = if let Some(mut ticket) = ticket {
                let shared = ticket.start().await?;
                // Dropping a worker loses any partials it has already accumulated.
                ticket.require_completion();
                let mut state = shared
                    .lease
                    .drive_partial()
                    .await
                    .map_err(|err| ticket.fail(map_agg_vortex_err(err)))?;
                ticket.check()?;
                let values = state
                    .finish()
                    .map_err(|err| ticket.fail(map_agg_vortex_err(err)))?;
                let batch = output_agg_batch(&aggs, values.into_iter().map(Some), &schema)
                    .map_err(|err| ticket.fail(err))?;
                ticket.check()?;
                ticket.complete();
                batch
            } else {
                // A late partition still contributes one identity row to the final merge.
                output_agg_batch(&aggs, std::iter::repeat(None), &schema)?
            };
            baseline.record_output(batch.num_rows());
            baseline.done();
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

fn map_agg_vortex_err(err: VortexError) -> DataFusionError {
    let msg = err.to_string();
    if msg.contains("Arithmetic overflow in SUM aggregate") {
        DataFusionError::Execution("Arithmetic overflow in Int64 SUM aggregate".to_string())
    } else {
        vortex_to_df_err(err)
    }
}

/// Translate one worker's slots into DataFusion's output schema. A late
/// partition supplies absent slots, distinct from a real, possibly null scalar.
fn output_agg_batch(
    aggs: &[ScandalAggExpr],
    mut slots: impl Iterator<Item = Option<Scalar>>,
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(output_schema.fields().len());
    let mut next = || {
        slots
            .next()
            .ok_or_else(|| DataFusionError::Internal("Missing aggregate slot".into()))
    };
    for agg in aggs {
        let value = next()?;
        let target = output_schema
            .fields()
            .get(columns.len())
            .ok_or_else(|| DataFusionError::Internal("Missing aggregate output field".into()))?
            .data_type();
        match agg {
            ScandalAggExpr::CountDistinct { .. } => {
                let state = value
                    .ok_or_else(|| DataFusionError::Internal("Missing DISTINCT state".into()))?;
                columns.push(DistinctCount::arrow_state(&state, target)?);
            }
            ScandalAggExpr::CountStar
            | ScandalAggExpr::CountCol { .. }
            | ScandalAggExpr::CountExpr { .. } => {
                let count = i64::try_from(count_value(value.as_ref())?)
                    .map_err(|_| DataFusionError::Execution("COUNT overflowed i64".into()))?;
                columns.push(Arc::new(Int64Array::from(vec![count])));
            }
            ScandalAggExpr::Min { .. }
            | ScandalAggExpr::MinExpr { .. }
            | ScandalAggExpr::Max { .. }
            | ScandalAggExpr::MaxExpr { .. }
            | ScandalAggExpr::Sum { .. }
            | ScandalAggExpr::SumExpr { .. } => {
                columns.push(output_scalar(value.as_ref(), target)?.to_array_of_size(1)?);
            }
            ScandalAggExpr::AvgPartial { .. } | ScandalAggExpr::AvgSingle { .. } => {
                let count = count_value(value.as_ref())?;
                let sum = output_scalar(next()?.as_ref(), &DataType::Float64)?;
                if matches!(agg, ScandalAggExpr::AvgPartial { .. }) {
                    // DataFusion uses two null slots as the empty AVG state.
                    columns.push(Arc::new(UInt64Array::from(vec![
                        (count != 0).then_some(count),
                    ])));
                    columns.push(sum.to_array_of_size(1)?);
                } else {
                    let avg = match sum {
                        #[expect(clippy::cast_precision_loss)]
                        ScalarValue::Float64(Some(sum)) if count != 0 => Some(sum / count as f64),
                        _ => None,
                    };
                    columns.push(ScalarValue::Float64(avg).to_array_of_size(1)?);
                }
            }
        }
    }
    RecordBatch::try_new(Arc::clone(output_schema), columns).map_err(DataFusionError::from)
}

fn count_value(value: Option<&Scalar>) -> DFResult<u64> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(0);
    };
    value
        .as_primitive_opt()
        .and_then(|p| p.as_::<u64>())
        .ok_or_else(|| DataFusionError::Internal("Invalid COUNT state".into()))
}

fn output_scalar(value: Option<&Scalar>, target: &DataType) -> DFResult<ScalarValue> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return ScalarValue::try_from(target);
    };
    let scalar: ScalarValue = value.try_to_df().map_err(vortex_to_df_err)?;
    if scalar.data_type() == *target {
        Ok(scalar)
    } else {
        scalar.cast_to(target)
    }
}
