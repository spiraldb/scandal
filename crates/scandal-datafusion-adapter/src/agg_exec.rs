//! DataFusion 56 [`ExecutionPlan`] (`ScandalAggExec`) executing ungrouped `COUNT(*)`, `COUNT(expr)`,
//! `MIN(expr)`, `MAX(expr)`, `SUM(expr)`, and `AVG(expr)` via open Vortex v3 `AggRequest` +
//! `AccumulatorRef` (`AccumulatorSet` + `Emit::Aggregate`), folding satisfied zones in 0 leaf I/O
//! and scanning only uncertain/fallback zones.
//! Distinct counts stream bounded key sets to the native DataFusion final aggregate.

mod distinct;
mod partial;

use parking_lot::Mutex;
use std::fmt;
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions, SchedulingType,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use scandal::compile::EvidenceEvaluator;
use scandal::host::HostScanTelemetry;
use scandal::operator::scan::Scan;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, Emit, FieldOrdinal,
    IntegerSum, NumericalAggregateOpts, SumWidth, TotalOrderFloatExtremum, TotalOrderFloatOpts,
};
use vortex_array::aggregate_fn::fns::{count::Count as VxCount, max::Max, min::Min, sum_v2::SumV2};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{
    ScalarFnVTableExt,
    builtin::{cast::Cast, get_item::GetItem},
};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_arrow::ExecuteArrowExt;
use vortex_expr::Expression;

use self::distinct::DistinctCount;
use crate::exec::execution::{Execution, RunState};
use crate::exec::{ScandalExec, SharedScanState};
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
        col: FieldOrdinal,
    },
    /// Exact `COUNT(DISTINCT col)` on an Int64 column in partial mode.
    CountDistinct {
        /// Unprojected table column index.
        col: FieldOrdinal,
    },
    /// `COUNT(expr)` over an arbitrary non-distinct scalar expression.
    CountExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
    },
    /// `MIN(col)` with target Arrow output type.
    Min {
        /// Unprojected table column index.
        col: FieldOrdinal,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MIN(expr)` over an arbitrary scalar expression.
    MinExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MAX(col)` with target Arrow output type.
    Max {
        /// Unprojected table column index.
        col: FieldOrdinal,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `MAX(expr)` over an arbitrary scalar expression.
    MaxExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `SUM(col)` with target Arrow output type (`Int64`, `UInt64`, or `Float64`).
    Sum {
        /// Unprojected table column index.
        col: FieldOrdinal,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `SUM(expr)` over an arbitrary scalar expression.
    SumExpr {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
        /// Output Arrow data type.
        data_type: DataType,
    },
    /// `AVG(expr)` in `AggregateMode::Partial` (`[count: UInt64, sum: Float64 | Decimal64 | Decimal128]`).
    AvgPartial {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
        /// Target Arrow sum state type (`Float64`, `Decimal64`, or `Decimal128`).
        sum_data_type: DataType,
    },
    /// `AVG(expr)` in `AggregateMode::Single` (`Float64`).
    AvgSingle {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
    },
}

impl ScandalAggExpr {
    /// Whether to request zone statistics for this measure. Requested columns
    /// become layout requirements. Exact answers still need coverage and
    /// compatible aggregate state.
    pub(crate) fn prefers_zone_stats(&self) -> bool {
        matches!(
            self,
            Self::CountStar
                | Self::CountCol { .. }
                | Self::Min { .. }
                | Self::Max { .. }
                | Self::Sum { .. }
        )
    }

    /// Appends all referenced top-level table columns into `out`.
    pub fn collect_referenced_cols(&self, out: &mut Vec<FieldOrdinal>) {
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
                cols,
                non_null,
                sum_data_type: DataType::Float64,
            } => Self::AvgSingle {
                expr,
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
            Self::Sum { col, data_type } => {
                out.push(
                    AggRequest::top_field(root_dtype, *col, bind_sum_fn(data_type)?)
                        .map_err(vortex_to_df_err)?,
                );
            }
            Self::SumExpr {
                expr, data_type, ..
            } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                out.push(AggRequest::expr(bound, bind_sum_fn(data_type)?));
            }
            Self::AvgPartial {
                expr,
                non_null,
                sum_data_type,
                ..
            } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                let opts = NumericalAggregateOpts { skip_nans: false };
                let count_bound = if bound.as_opt::<Cast>().is_some()
                    && matches!(bound.dtype(), DType::Primitive(PType::F64, _))
                    && bound.children().len() == 1
                    && (bound.child(0).dtype().is_int() || bound.child(0).dtype().is_float())
                {
                    bound.child(0).clone()
                } else {
                    bound.clone()
                };
                out.push(if *non_null {
                    AggRequest::row_count()
                } else if let Some(col) = top_field_ordinal(&count_bound, root_dtype) {
                    AggRequest::top_field(root_dtype, col, VxCount.bind(opts))
                        .map_err(vortex_to_df_err)?
                } else {
                    AggRequest::expr(count_bound, VxCount.bind(opts))
                });
                if matches!(
                    sum_data_type,
                    DataType::Decimal64(_, _) | DataType::Decimal128(_, _)
                ) {
                    if let Some(col) = top_field_ordinal(&bound, root_dtype) {
                        out.push(
                            AggRequest::top_field(root_dtype, col, SumV2.bind(opts))
                                .map_err(vortex_to_df_err)?,
                        );
                    } else {
                        out.push(AggRequest::expr(bound, SumV2.bind(opts)));
                    }
                } else {
                    let target = DType::Primitive(PType::F64, bound.dtype().nullability());
                    if bound.dtype() == &target {
                        if let Some(col) = top_field_ordinal(&bound, root_dtype) {
                            out.push(
                                AggRequest::top_field(root_dtype, col, SumV2.bind(opts))
                                    .map_err(vortex_to_df_err)?,
                            );
                        } else {
                            out.push(AggRequest::expr(bound, SumV2.bind(opts)));
                        }
                    } else {
                        let sum_input = BoundExpression::try_new(Cast.bind(target), [bound])
                            .and_then(|b| b.optimize_recursive())
                            .map_err(vortex_to_df_err)?;
                        out.push(AggRequest::expr(sum_input, SumV2.bind(opts)));
                    }
                }
            }
            Self::AvgSingle { expr, non_null, .. } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                // Peel lossless numeric -> F64 casts for COUNT so nullable AVG(col)
                // reads the raw column (enabling null_count metadata and avoiding
                // an extra F64 cast allocation solely to count non-nulls).
                let count_bound = if bound.as_opt::<Cast>().is_some()
                    && matches!(bound.dtype(), DType::Primitive(PType::F64, _))
                    && bound.children().len() == 1
                    && (bound.child(0).dtype().is_int() || bound.child(0).dtype().is_float())
                {
                    bound.child(0).clone()
                } else {
                    bound.clone()
                };
                let opts = NumericalAggregateOpts { skip_nans: false };
                out.push(if *non_null {
                    AggRequest::row_count()
                } else if let Some(col) = top_field_ordinal(&count_bound, root_dtype) {
                    AggRequest::top_field(root_dtype, col, VxCount.bind(opts))
                        .map_err(vortex_to_df_err)?
                } else {
                    AggRequest::expr(count_bound, VxCount.bind(opts))
                });
                // DataFusion's AVG state contains a Float64 sum. Cast each
                // input before reduction, even for a direct integer column.
                // Casting the final integer partial changes overflow and rounding.
                let target = DType::Primitive(PType::F64, bound.dtype().nullability());
                if bound.dtype() == &target {
                    if let Some(col) = top_field_ordinal(&bound, root_dtype) {
                        out.push(
                            AggRequest::top_field(root_dtype, col, SumV2.bind(opts))
                                .map_err(vortex_to_df_err)?,
                        );
                    } else {
                        out.push(AggRequest::expr(bound, SumV2.bind(opts)));
                    }
                } else {
                    let sum_input = BoundExpression::try_new(Cast.bind(target), [bound])
                        .and_then(|b| b.optimize_recursive())
                        .map_err(vortex_to_df_err)?;
                    out.push(AggRequest::expr(sum_input, SumV2.bind(opts)));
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

fn top_field_ordinal(expr: &BoundExpression, root_dtype: &DType) -> Option<FieldOrdinal> {
    let name = expr.as_opt::<GetItem>()?;
    expr.child(0).is_root().then_some(())?;
    root_dtype
        .as_struct_fields_opt()?
        .find(name.as_ref())
        .map(FieldOrdinal)
}

fn bind_sum_fn(data_type: &DataType) -> DFResult<AggregateFnRef> {
    match data_type {
        DataType::Int64 | DataType::UInt64 => Ok(IntegerSum.bind(SumWidth::Wrapping)),
        DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _) => Ok(SumV2.bind(NumericalAggregateOpts { skip_nans: false })),
        _ => Err(DataFusionError::Plan(format!(
            "Unsupported SUM output type {data_type}"
        ))),
    }
}

impl ScandalExec {
    /// The same partial-state and merge contract applies with or without group keys.
    pub(crate) fn compile_aggregates(
        &self,
        dtype: &DType,
        preds: &[PushedPredicate],
        aggs: &[ScandalAggExpr],
        keys: &[Expression],
    ) -> DFResult<ScanRequest> {
        let filter = PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
        let mut requests = Vec::with_capacity(aggs.len() * 2);
        for agg in aggs {
            agg.push_agg_requests(dtype, &mut requests)?;
        }
        let emit = if keys.is_empty() {
            Emit::scalar_aggregate(requests)
        } else {
            let bound_keys = keys
                .iter()
                .map(|key| {
                    key.bind(dtype)
                        .and_then(|b| b.optimize_recursive())
                        .map_err(vortex_to_df_err)
                })
                .collect::<DFResult<Vec<_>>>()?;
            Emit::grouped_aggregate(bound_keys, requests).map_err(vortex_to_df_err)?
        };
        // Set union is exact. DataFusion also permits floating reductions to
        // round differently across batch boundaries and parallel partitions.
        // For Decimal SumV2, output precision widens by +10 digits (`min(76, p + 10)`),
        // so when exact row count <= 10^10 and `p <= 66`, intermediate sums cannot
        // overflow in any merge order.
        let exact_rows = self.table().plan().row_domain().exact_rows();
        let request = ScanRequest::new_with_session(filter, emit, self.vortex_session())
            .with_reorderable_aggregates(|req| {
                req.func().is::<DistinctCount>()
                    || req.is_floating_sum()
                    || (req.func().is::<SumV2>()
                        && exact_rows.is_some_and(|n| n <= 10_000_000_000)
                        && req.input().is_some_and(|inp| {
                            matches!(inp.dtype(), DType::Decimal(dec, _) if dec.precision() <= 66)
                        }))
            });
        Ok(request)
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
    /// Zones rejected by subtree evidence during scalar aggregation. Excludes
    /// open-time pruning, field probes and later rechecks. Evidence may require I/O.
    pub aggregate_zones_pruned: u64,
    /// Whole lazy nodes answered by summaries, independent of their zone count.
    pub nodes_answered_from_metadata: u64,
    /// Live zones whose remaining aggregate inputs were all answered by metadata.
    pub zones_answered_from_metadata: u64,
    /// Zones with residual rows at the resident metadata decision. A later
    /// field or lazy summary can still answer them.
    pub zones_with_residual_rows: u64,
    /// Reads dispatched by the pump, including driver cache hits.
    pub physical_gets: u64,
    /// Bytes returned to the pump. A storage driver may read a wider range.
    pub bytes_read: u64,
}

/// Publish one completed run to the host. DataFusion's counters accumulate
/// independently across executions of this physical plan.
#[derive(Debug)]
struct SharedAggCounters {
    latest: Mutex<ScandalAggTelemetry>,
    aggregate_zones_pruned: Count,
    nodes_answered_from_metadata: Count,
    zones_answered_from_metadata: Count,
    zones_with_residual_rows: Count,
    physical_gets: Count,
    bytes_read: Count,
}

impl SharedAggCounters {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        let counter = |name| MetricBuilder::new(metrics).global_counter(name);
        Self {
            latest: Mutex::default(),
            aggregate_zones_pruned: counter("aggregate_zones_pruned"),
            nodes_answered_from_metadata: counter("nodes_answered_from_metadata"),
            zones_answered_from_metadata: counter("zones_answered_from_metadata"),
            zones_with_residual_rows: counter("zones_with_residual_rows"),
            physical_gets: counter("physical_gets"),
            bytes_read: counter("bytes_read"),
        }
    }

    fn record(&self, t: &HostScanTelemetry, physical_gets: u64, bytes_read: u64) {
        let snapshot = ScandalAggTelemetry {
            aggregate_zones_pruned: t.aggregate_zones_pruned,
            nodes_answered_from_metadata: t.nodes_answered_from_metadata,
            zones_answered_from_metadata: t.zones_answered_from_metadata,
            zones_with_residual_rows: t.zones_with_residual_rows,
            physical_gets,
            bytes_read,
        };
        let add =
            |count: &Count, value: u64| count.add(usize::try_from(value).unwrap_or(usize::MAX));
        add(
            &self.aggregate_zones_pruned,
            snapshot.aggregate_zones_pruned,
        );
        add(
            &self.nodes_answered_from_metadata,
            snapshot.nodes_answered_from_metadata,
        );
        add(
            &self.zones_answered_from_metadata,
            snapshot.zones_answered_from_metadata,
        );
        add(
            &self.zones_with_residual_rows,
            snapshot.zones_with_residual_rows,
        );
        add(&self.physical_gets, snapshot.physical_gets);
        add(&self.bytes_read, snapshot.bytes_read);
        *self.latest.lock() = snapshot;
    }

    fn snapshot(&self) -> ScandalAggTelemetry {
        *self.latest.lock()
    }
}

struct SharedAggScanState {
    state: SharedScanState,
    counters: Arc<SharedAggCounters>,
}

impl RunState for SharedAggScanState {
    fn scan(&self) -> &Scan {
        self.state.scan()
    }

    fn finish(&self) {
        let metrics = self.state.io.metrics();
        let telemetry = self.scan().telemetry();
        self.counters
            .record(&telemetry, metrics.physical_gets, metrics.bytes_read);
    }
}

/// DataFusion 56 [`ExecutionPlan`] executing ungrouped aggregates directly over [`ScandalExec`]
/// via [`scandal::operator::scan::AccumulatorSet`] (`AggregateFnRef` + `AccumulatorRef`).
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
        let cache = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&output_schema)),
                Partitioning::UnknownPartitioning(partitions),
                if aggs.iter().any(ScandalAggExpr::requires_streaming_partial) {
                    EmissionType::Incremental
                } else {
                    EmissionType::Final
                },
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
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
        context: Arc<TaskContext>,
        source: Arc<ScandalExec>,
        aggs: Arc<[ScandalAggExpr]>,
        output_partitions: usize,
        counters: Arc<SharedAggCounters>,
    ) -> DFResult<SharedAggScanState> {
        let streaming = aggs.iter().any(ScandalAggExpr::requires_streaming_partial);
        let pushed_preds = source.pushed_predicates();
        let predicates_support_pruning = pushed_preds.is_empty()
            || pushed_preds.iter().all(|p| {
                p.expr()
                    .bind(source.table().plan().dtype())
                    .ok()
                    .and_then(|b| EvidenceEvaluator::compile_falsify(&b))
                    .is_some()
            });

        // Request zone statistics per measure so metadata-eligible measures
        // (e.g. SUM(AdvEngineID)) keep 0-I/O zone folding even alongside
        // AVG(col) or COUNT(DISTINCT col).
        let mut zone_cols = Vec::new();
        if predicates_support_pruning {
            // Static predicate columns already belong to the compiled
            // filter. Marking them dynamic forces per-group rechecks.
            for agg in aggs.iter().filter(|agg| agg.prefers_zone_stats()) {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let opened = source.open_plan_for_custom_request(
            &context,
            &zone_cols,
            &[],
            output_partitions,
            &OpenTimeDynamicPruning::default(),
            |dtype, preds| source.compile_aggregates(dtype, preds, &aggs, &[]),
        )?;

        let builder = opened.builder;
        let scan = Arc::new(if streaming {
            builder
                .start_partials(partial::MAX_INPUT_ROWS)
                .map_err(vortex_to_df_err)?
        } else {
            builder.start()
        });
        Ok(SharedAggScanState {
            state: SharedScanState::new(scan, opened.io),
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
        context: Arc<TaskContext>,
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
                    context,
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
        let mut ctx = ExecutionCtx::new(self.source.vortex_session().clone());
        let stream = futures::stream::once(async move {
            let batch = if let Some(mut ticket) = ticket {
                let shared = ticket.start().await?;
                // Once collected from the worker, the partial belongs to this ticket until delivery.
                ticket.require_completion();
                let mut state = shared
                    .state
                    .io
                    .pump
                    .drive_aggregate(Arc::clone(shared.state.scan()))
                    .await
                    .map_err(|err| ticket.fail(vortex_to_df_err(err)))?;
                ticket.check()?;
                let values = state
                    .finish()
                    .map_err(|err| ticket.fail(vortex_to_df_err(err)))?;
                let batch =
                    output_agg_batch(&mut ctx, &aggs, values.into_iter().map(Some), &schema)
                        .map_err(|err| ticket.fail(err))?;
                ticket.check()?;
                ticket.complete();
                batch
            } else {
                // A late partition still contributes one identity row to the final merge.
                output_agg_batch(&mut ctx, &aggs, std::iter::repeat(None), &schema)?
            };
            baseline.record_output(batch.num_rows());
            baseline.done();
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

/// Translate one worker's slots into DataFusion's output schema. A late
/// partition supplies absent slots, distinct from a real, possibly null scalar.
fn output_agg_batch(
    ctx: &mut ExecutionCtx,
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
                columns.push(output_scalar(ctx, value.as_ref(), target)?.to_array_of_size(1)?);
            }
            ScandalAggExpr::AvgPartial { sum_data_type, .. } => {
                let count = count_value(value.as_ref())?;
                let sum = output_scalar(ctx, next()?.as_ref(), sum_data_type)?;
                // DataFusion uses two null slots as the empty AVG state.
                columns.push(Arc::new(UInt64Array::from(vec![
                    (count != 0).then_some(count),
                ])));
                columns.push(sum.to_array_of_size(1)?);
            }
            ScandalAggExpr::AvgSingle { .. } => {
                let count = count_value(value.as_ref())?;
                let sum = output_scalar(ctx, next()?.as_ref(), &DataType::Float64)?;
                let avg = match sum {
                    #[expect(clippy::cast_precision_loss)]
                    ScalarValue::Float64(Some(sum)) if count != 0 => Some(sum / count as f64),
                    _ => None,
                };
                columns.push(ScalarValue::Float64(avg).to_array_of_size(1)?);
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

fn output_scalar(
    ctx: &mut ExecutionCtx,
    value: Option<&Scalar>,
    target: &DataType,
) -> DFResult<ScalarValue> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return ScalarValue::try_from(target);
    };
    let array = ConstantArray::new(value.clone(), 1)
        .into_array()
        .execute_arrow(None, ctx)
        .map_err(vortex_to_df_err)?;
    let scalar = ScalarValue::try_from_array(&array, 0)?;
    if scalar.data_type() == *target {
        Ok(scalar)
    } else {
        scalar.cast_to(target)
    }
}
