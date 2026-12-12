//! DataFusion 56 [`ExecutionPlan`] (`ScandalAggExec`) executing ungrouped `COUNT(*)`, `COUNT(expr)`,
//! `MIN(expr)`, `MAX(expr)`, `SUM(expr)`, and `AVG(expr)` via open Vortex v3 `AggRequest` +
//! `AccumulatorRef` (`ScanAggState` + `Emit::Aggregate`), folding satisfied zones in 0 leaf I/O
//! and scanning only uncertain/fallback zones.
//! Distinct counts stream bounded key sets to the native DataFusion final aggregate.

mod distinct;
mod partial;

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::provider::TableIo;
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
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, Emit, FieldId,
    NumericalAggregateOpts, TotalOrderFloatExtremum, TotalOrderFloatOpts,
};
use scandal::scan::Scan;
use scandal_tokio::{SharedScanLease, StreamLease};
use vortex_array::aggregate_fn::fns::{count::Count as VxCount, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::dtype::DType;
use vortex_array::scalar::{PValue, Scalar};
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexError;
use vortex_expr::Expression;

use self::distinct::DistinctCount;
use crate::exec::ScandalExec;
use crate::exec::execution::{Execution, RunState};
use crate::expr::{DynamicValue, OpenTimeDynamicPruning, PushedPredicate};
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
    scans: Vec<(Arc<Scan>, StreamLease)>,
    counters: Arc<SharedAggCounters>,
}

impl RunState for SharedAggScanState {
    fn is_exhausted(&self) -> bool {
        self.scans.iter().all(|(scan, _)| scan.is_exhausted())
    }

    fn cancel(&self) {
        for (scan, _) in &self.scans {
            scan.cancel();
        }
    }

    fn finish(&self) {
        let metrics = self.io.metrics();
        let mut totals = ScandalAggTelemetry {
            physical_gets: metrics.physical_gets,
            bytes_transferred: metrics.bytes_read,
            ..Default::default()
        };
        for (scan, _) in &self.scans {
            let t = scan.telemetry();
            totals.zones_folded_zero_io = totals
                .zones_folded_zero_io
                .saturating_add(t.zones_folded_zero_io);
            totals.zones_scanned_fallback = totals
                .zones_scanned_fallback
                .saturating_add(t.zones_scanned_fallback);
        }
        self.counters.record(totals);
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
        let fallback_schema_dtype = source
            .vortex_session()
            .arrow()
            .from_arrow_schema(source.table_schema().as_ref())
            .unwrap_or(DType::Null);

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
                    .bind(&fallback_schema_dtype)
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

        let io = opened.io.clone();
        let scans = opened
            .aggregate_builders(&source, compile)?
            .into_iter()
            .map(|builder| {
                let scan = Arc::new(if streaming {
                    builder
                        .start_partials(partial::MAX_INPUT_ROWS)
                        .map_err(map_agg_vortex_err)?
                } else {
                    builder.start()
                });
                // Keep pump interest between workers. The execution owns cancellation.
                let mut lease = SharedScanLease::new(Arc::clone(&scan))
                    .with_pump(Arc::clone(&io.pump))
                    .acquire();
                lease.mark_completed_cleanly();
                Ok((scan, lease))
            })
            .collect::<DFResult<Vec<_>>>()?;
        Ok(SharedAggScanState {
            io,
            scans,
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
                let mut group_outputs = Vec::with_capacity(shared.scans.len());
                for (_, lease) in &shared.scans {
                    ticket.check()?;
                    let mut state = lease
                        .drive_partial()
                        .await
                        .map_err(|err| ticket.fail(map_agg_vortex_err(err)))?;
                    ticket.check()?;
                    group_outputs.push(
                        state
                            .finish()
                            .map_err(|err| ticket.fail(map_agg_vortex_err(err)))?,
                    );
                }
                let batch = output_agg_batch(&aggs, &group_outputs, &schema)
                    .map_err(|err| ticket.fail(err))?;
                ticket.check()?;
                ticket.complete();
                batch
            } else {
                // A late partition still contributes one identity row to the final merge.
                output_agg_batch(&aggs, &[], &schema)?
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

fn output_agg_batch(
    aggs: &[ScandalAggExpr],
    group_outputs: &[Vec<Scalar>],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(output_schema.fields().len());
    let mut req_cursor = 0usize;
    let mut out_cursor = 0usize;

    for agg in aggs {
        match agg {
            ScandalAggExpr::CountDistinct { .. } => {
                // Only a single streamed partial can pass through here. Combining
                // cardinalities across groups would double count overlapping keys.
                let [group] = group_outputs else {
                    return Err(DataFusionError::Internal(
                        "Expected one DISTINCT partial".into(),
                    ));
                };
                let state = group
                    .get(req_cursor)
                    .ok_or_else(|| DataFusionError::Internal("Missing DISTINCT state".into()))?;
                columns.push(DistinctCount::arrow_state(
                    state,
                    output_schema.field(out_cursor).data_type(),
                )?);
                req_cursor += 1;
                out_cursor += 1;
            }
            ScandalAggExpr::CountStar
            | ScandalAggExpr::CountCol { .. }
            | ScandalAggExpr::CountExpr { .. } => {
                let total = sum_counts_at(req_cursor, group_outputs);
                req_cursor += 1;
                out_cursor += 1;
                let count_i64 = i64::try_from(total)
                    .map_err(|_| DataFusionError::Execution("COUNT overflowed i64".into()))?;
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
                // DataFusion uses two null slots as the empty AVG state.
                columns.push(Arc::new(UInt64Array::from(vec![
                    (total_cnt != 0).then_some(total_cnt),
                ])));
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
