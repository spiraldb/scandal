//! Ungrouped scalar aggregates (`ScanEmit::Aggregate`), including 0-I/O metadata folding and
//! cardinality-bounded streaming `COUNT(DISTINCT)` partials, executed directly inside
//! [`ScandalExec`] with telemetry/metrics routed through `ScanStreams`.

mod distinct;
mod partial;
pub use partial::extract_row_scalars;

use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type};
use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::aggregates::AggregateMode;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::metrics::BaselineMetrics;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use scandal::compile::EvidenceEvaluator;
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
use super::{ScanEmit, ScandalExec, SharedScanState};
use crate::expr::{OpenTimeDynamicPruning, PushedPredicate};
use crate::provider::vortex_to_df_err;
use crate::rules::aggregate::AggregateSource;
use vortex_session::VortexSession;

/// Supported pushdown aggregate descriptor lowered onto `ScanEmit::Aggregate` and `ScanEmit::GroupBy`.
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
    /// Local key whose values feed the host's final COUNT(DISTINCT) union.
    DistinctKey {
        expr: Expression,
        cols: Arc<[FieldOrdinal]>,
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
    /// `SUM(col)` with target Arrow output type (`Int64`, `UInt64`, `Float64`, or `Decimal`).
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
    /// `AVG(expr)` in `AggregateMode::Partial` (`[count: UInt64, sum: Float64 | Decimal64 | Decimal128 | Decimal256]`).
    AvgPartial {
        /// Open Vortex scalar expression in `table_schema` coordinates.
        expr: Expression,
        /// Referenced top-level table columns.
        cols: Arc<[FieldOrdinal]>,
        /// Whether the input expression is provably non-nullable (`COUNT(*)` fast path).
        non_null: bool,
        /// Target Arrow sum state type (`Float64` or the host decimal accumulator type).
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
    /// Whether to request zone statistics for this measure.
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
            Self::DistinctKey { cols, .. }
            | Self::CountExpr { cols, .. }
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
            Self::DistinctKey { .. } => {
                return Err(DataFusionError::Internal(
                    "a DISTINCT key must be bound with the grouping keys".into(),
                ));
            }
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
                let bound = scandal::kernel::decimal::i128_sum_input(expr)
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
                let bound = scandal::kernel::decimal::i128_sum_input(expr)
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                let opts = NumericalAggregateOpts { skip_nans: false };
                let count_bound = peel_f64_numeric_cast(&bound);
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
                    DataType::Decimal64(_, _)
                        | DataType::Decimal128(_, _)
                        | DataType::Decimal256(_, _)
                ) {
                    push_direct_sum(bound, root_dtype, opts, out)?;
                } else {
                    push_f64_sum(bound, root_dtype, opts, out)?;
                }
            }
            Self::AvgSingle { expr, non_null, .. } => {
                let bound = expr
                    .bind(root_dtype)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                let opts = NumericalAggregateOpts { skip_nans: false };
                let count_bound = peel_f64_numeric_cast(&bound);
                out.push(if *non_null {
                    AggRequest::row_count()
                } else if let Some(col) = top_field_ordinal(&count_bound, root_dtype) {
                    AggRequest::top_field(root_dtype, col, VxCount.bind(opts))
                        .map_err(vortex_to_df_err)?
                } else {
                    AggRequest::expr(count_bound, VxCount.bind(opts))
                });
                push_f64_sum(bound, root_dtype, opts, out)?;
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

fn peel_f64_numeric_cast(bound: &BoundExpression) -> BoundExpression {
    if bound.as_opt::<Cast>().is_some()
        && matches!(bound.dtype(), DType::Primitive(PType::F64, _))
        && bound.children().len() == 1
        && (bound.child(0).dtype().is_int() || bound.child(0).dtype().is_float())
    {
        bound.child(0).clone()
    } else {
        bound.clone()
    }
}

fn push_direct_sum(
    bound: BoundExpression,
    root_dtype: &DType,
    opts: NumericalAggregateOpts,
    out: &mut Vec<AggRequest>,
) -> DFResult<()> {
    if let Some(col) = top_field_ordinal(&bound, root_dtype) {
        out.push(
            AggRequest::top_field(root_dtype, col, SumV2.bind(opts)).map_err(vortex_to_df_err)?,
        );
    } else {
        out.push(AggRequest::expr(bound, SumV2.bind(opts)));
    }
    Ok(())
}

fn push_f64_sum(
    bound: BoundExpression,
    root_dtype: &DType,
    opts: NumericalAggregateOpts,
    out: &mut Vec<AggRequest>,
) -> DFResult<()> {
    let target = DType::Primitive(PType::F64, bound.dtype().nullability());
    if bound.dtype() == &target {
        push_direct_sum(bound, root_dtype, opts, out)
    } else {
        let sum_input = BoundExpression::try_new(Cast.bind(target), [bound])
            .and_then(|b| b.optimize_recursive())
            .map_err(vortex_to_df_err)?;
        out.push(AggRequest::expr(sum_input, SumV2.bind(opts)));
        Ok(())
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

/// State carried by [`ScanEmit::Aggregate`] inside [`ScandalExec`].
#[derive(Clone, Debug)]
pub struct AggregateEmit {
    pub(crate) mode: AggregateMode,
    pub(crate) aggs: Arc<[ScandalAggExpr]>,
}

impl AggregateEmit {
    pub(crate) fn properties(&self, output_schema: SchemaRef, partitions: usize) -> PlanProperties {
        let emission = if self.streams_partials() {
            EmissionType::Incremental
        } else {
            EmissionType::Final
        };
        PlanProperties::new(
            EquivalenceProperties::new(output_schema),
            Partitioning::UnknownPartitioning(partitions.max(1)),
            emission,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative)
    }

    pub fn can_merge_decimal(exact_rows: Option<u64>) -> bool {
        exact_rows.is_some_and(|n| n <= 10_000_000_000)
    }

    /// DataFusion permits parallel floating sums. For decimal sums the
    /// input precision and row bound must also prove that no merge can overflow.
    pub fn accepts_parallel(req: &AggRequest, exact_rows: Option<u64>) -> bool {
        req.func().is::<DistinctCount>()
            || req.is_floating_sum()
            || ((req.func().is::<SumV2>() || req.func().is::<scandal::plan::NullableSum>())
                && Self::can_merge_decimal(exact_rows)
                && req.input().is_some_and(
                    |inp| matches!(inp.dtype(), DType::Decimal(dec, _) if dec.precision() <= 66),
                ))
    }

    pub fn bind(dtype: &DType, aggs: &[ScandalAggExpr], keys: &[Expression]) -> DFResult<Emit> {
        let mut requests = Vec::with_capacity(aggs.len() * 2);
        for agg in aggs {
            agg.push_agg_requests(dtype, &mut requests)?;
        }
        if keys.is_empty() {
            Ok(Emit::scalar_aggregate(requests))
        } else {
            let bound_keys = keys
                .iter()
                .map(|key| {
                    key.bind(dtype)
                        .and_then(|b| b.optimize_recursive())
                        .map_err(vortex_to_df_err)
                })
                .collect::<DFResult<Vec<_>>>()?;
            for req in &mut requests {
                if let Some(opts) = req.func().as_opt::<SumV2>()
                    && let Some(input) = req.input()
                {
                    *req = AggRequest::expr(input.clone(), scandal::plan::NullableSum.bind(*opts));
                }
            }
            Emit::grouped_aggregate(bound_keys, requests).map_err(vortex_to_df_err)
        }
    }

    /// Configured DataFusion [`AggregateMode`].
    #[must_use]
    pub const fn mode(&self) -> AggregateMode {
        self.mode
    }

    /// Lowered aggregate expressions.
    #[must_use]
    pub fn aggs(&self) -> &[ScandalAggExpr] {
        &self.aggs
    }

    /// Whether this aggregate produces an incremental stream of native partial states.
    #[must_use]
    pub fn streams_partials(&self) -> bool {
        self.aggs
            .iter()
            .any(ScandalAggExpr::requires_streaming_partial)
    }

    pub(super) fn fmt_as(&self, scan: &ScandalExec, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalExec: emit=aggregate(mode={:?}, aggs=[",
            self.mode
        )?;
        let tbl = scan.table_schema();
        for (i, agg) in self.aggs.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            match agg {
                ScandalAggExpr::CountStar => write!(f, "COUNT(*)")?,
                ScandalAggExpr::DistinctKey { expr, .. } => write!(f, "COUNT(DISTINCT {expr})")?,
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
        write!(f, "]), format={}", scan.format_names())?;
        if !scan.pushed_predicates().is_empty() {
            write!(f, ", filters={}", scan.pushed_predicates().len())?;
        }
        Ok(())
    }

    pub(super) fn statistics(
        &self,
        output_schema: &SchemaRef,
        output_partitions: usize,
        args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        let mut stats = Statistics::new_unknown(output_schema);
        let rows = match args.partition() {
            None => output_partitions,
            Some(p) if p < output_partitions => 1,
            Some(p) => {
                return Err(DataFusionError::Internal(format!(
                    "Partition index {p} out of bounds for {output_partitions} partitions"
                )));
            }
        };
        if !self.streams_partials() {
            stats.num_rows = Precision::Exact(rows);
        }
        Ok(Arc::new(stats))
    }
}

impl AggregateSource for ScandalExec {
    fn emit(&self) -> &ScanEmit {
        self.emit()
    }
    fn table_schema(&self) -> &SchemaRef {
        self.table_schema()
    }
    fn table_slot_projection(&self) -> Option<&[usize]> {
        self.table_slot_projection()
    }
    fn vortex_session(&self) -> &VortexSession {
        self.vortex_session()
    }
    fn can_sum_decimal(&self, grouped: bool) -> bool {
        !grouped || AggregateEmit::can_merge_decimal(self.table().plan().row_domain().exact_rows())
    }
    fn dynamic_filters(&self) -> &[Arc<dyn datafusion::physical_expr::PhysicalExpr>] {
        self.dynamic_filters()
    }
    fn without_dynamic_filters(&self) -> Self {
        self.without_dynamic_filters()
    }
    fn can_reduce(&self) -> bool {
        !self.has_deletes() && !self.has_inexact_pushed_filter() && self.limit().is_none()
    }
    fn reduced(&self, output: ScanEmit, properties: PlanProperties) -> Self {
        let mut next = self.fresh_clone();
        next.limit = None;
        next.traversal = super::Traversal::Unordered;
        next.with_row_address = false;
        next.output_partitions = properties.partitioning.partition_count();
        next.cache = Arc::new(properties);
        next.emit = output;
        next
    }
}

impl ScandalExec {
    /// Builds a `ScanEmit::Aggregate` [`ScandalExec`] over `self`'s table, storage, and predicates.
    #[must_use]
    pub fn with_aggregate(
        &self,
        mode: AggregateMode,
        aggs: Vec<ScandalAggExpr>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> Self {
        AggregateSource::with_aggregate(self, mode, aggs, output_schema, output_partitions)
    }

    /// Compiles a grouped or ungrouped aggregate [`ScanRequest`] sharing one merge contract.
    pub(crate) fn compile_aggregates(
        &self,
        dtype: &DType,
        preds: &[PushedPredicate],
        aggs: &[ScandalAggExpr],
        keys: &[Expression],
    ) -> DFResult<ScanRequest> {
        let filter = PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
        let emit = AggregateEmit::bind(dtype, aggs, keys)?;
        let exact_rows = self.table().plan().row_domain().exact_rows();
        let request = ScanRequest::new_with_session(filter, emit, self.vortex_session())
            .with_reorderable_aggregates(|req| AggregateEmit::accepts_parallel(req, exact_rows));
        Ok(request)
    }

    pub(super) fn init_aggregate_state(
        &self,
        agg: &AggregateEmit,
        task: &TaskContext,
    ) -> DFResult<SharedScanState> {
        let streaming = agg.streams_partials();
        let pushed_preds = self.pushed_predicates();
        let predicates_support_pruning = pushed_preds.is_empty()
            || pushed_preds.iter().all(|p| {
                p.expr()
                    .bind(self.table().plan().dtype())
                    .ok()
                    .and_then(|b| EvidenceEvaluator::compile_falsify(&b))
                    .is_some()
            });

        let mut zone_cols = Vec::new();
        if predicates_support_pruning {
            for measure in agg.aggs.iter().filter(|a| a.prefers_zone_stats()) {
                measure.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let opened = self.open_plan_for_custom_request(
            task,
            &zone_cols,
            &[],
            self.output_partitions,
            &OpenTimeDynamicPruning::default(),
            |dtype, preds| self.compile_aggregates(dtype, preds, &agg.aggs, &[]),
        )?;

        let scan = Arc::new(if streaming {
            opened
                .builder
                .start_partials(partial::MAX_INPUT_ROWS)
                .map_err(vortex_to_df_err)?
        } else {
            opened.builder.start()
        });
        Ok(SharedScanState::new(scan, opened.io))
    }

    pub(super) fn execute_aggregate(
        &self,
        agg: &AggregateEmit,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let out_schema = self.schema();
        let streaming = agg.streams_partials();
        if streaming
            && (!matches!(agg.mode, AggregateMode::Partial)
                || !agg
                    .aggs
                    .iter()
                    .all(ScandalAggExpr::supports_streaming_partial)
                || out_schema.fields().len() != agg.aggs.len())
        {
            return Err(DataFusionError::Plan(
                "Streaming DISTINCT requires a supported partial aggregate schema".into(),
            ));
        }

        let agg_clone = agg.clone();
        let ticket = self.streams.claim(partition, self.output_partitions, || {
            let exec = Arc::clone(self.init_exec.get_or_init(|| Arc::new(self.fresh_clone())));
            async move { exec.init_aggregate_state(&agg_clone, &context) }
        })?;
        let aggs = Arc::clone(&agg.aggs);
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        if streaming {
            return Ok(partial::stream(ticket, aggs, out_schema, baseline));
        }
        let schema = Arc::clone(&out_schema);
        let mut ctx = ExecutionCtx::new(self.vortex_session.clone());
        let stream = futures::stream::once(async move {
            let batch = if let Some(mut ticket) = ticket {
                let shared = ticket.start().await?;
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
pub fn output_agg_batch(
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
            ScandalAggExpr::DistinctKey { .. } => {
                return Err(DataFusionError::Internal(
                    "a DISTINCT key requires a grouped partial".into(),
                ));
            }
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
            | ScandalAggExpr::MaxExpr { .. } => {
                columns.push(output_scalar(ctx, value.as_ref(), target)?.to_array_of_size(1)?);
            }
            ScandalAggExpr::Sum { .. } | ScandalAggExpr::SumExpr { .. } => {
                columns.push(output_sum(ctx, value.as_ref(), target)?);
            }
            ScandalAggExpr::AvgPartial { sum_data_type, .. } => {
                let count = count_value(value.as_ref())?;
                let sum = output_sum(ctx, next()?.as_ref(), sum_data_type)?;
                columns.push(Arc::new(UInt64Array::from(vec![
                    (count != 0).then_some(count),
                ])));
                columns.push(sum);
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

/// DataFusion adds SUM states modulo the accumulator width. A SQL cast
/// checks precision instead, rejecting even states that later cancel.
#[expect(
    clippy::cast_possible_truncation,
    reason = "SUM state arithmetic wraps at the accumulator width."
)]
pub(super) fn sum_array(array: ArrowArrayRef, target: &DataType) -> DFResult<ArrowArrayRef> {
    if array.data_type() == target {
        return Ok(array);
    }
    macro_rules! narrow {
        ($from:ty, $to:ty, $convert:expr, $p:expr, $s:expr) => {
            Ok(Arc::new(
                array
                    .as_primitive::<$from>()
                    .unary::<_, $to>($convert)
                    .with_precision_and_scale(*$p, *$s)?,
            ))
        };
    }
    match (array.data_type(), target) {
        (DataType::Decimal256(_, a), DataType::Decimal128(p, s)) if a == s => {
            narrow!(Decimal256Type, Decimal128Type, |x| x.as_i128(), p, s)
        }
        (DataType::Decimal128(_, a), DataType::Decimal128(p, s)) if a == s => {
            narrow!(Decimal128Type, Decimal128Type, |x| x, p, s)
        }
        (DataType::Decimal128(_, a), DataType::Decimal64(p, s)) if a == s => {
            narrow!(Decimal128Type, Decimal64Type, |x| x as i64, p, s)
        }
        (DataType::Decimal128(_, a), DataType::Decimal32(p, s)) if a == s => {
            narrow!(Decimal128Type, Decimal32Type, |x| x as i32, p, s)
        }
        _ => Ok(arrow_cast::cast_with_options(
            &array,
            target,
            &arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            },
        )?),
    }
}

fn output_sum(
    ctx: &mut ExecutionCtx,
    value: Option<&Scalar>,
    target: &DataType,
) -> DFResult<ArrowArrayRef> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(arrow_array::new_null_array(target, 1));
    };
    let array = ConstantArray::new(value.clone(), 1)
        .into_array()
        .execute_arrow(None, ctx)
        .map_err(vortex_to_df_err)?;
    sum_array(array, target)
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
