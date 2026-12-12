//! DataFusion 56 [`ExecutionPlan`] (`ScandalGroupByExec`) executing compressed streaming partial
//! `GROUP BY` and `DISTINCT` (`Emit::GroupBy`) format-agnostically across Vortex, Parquet,
//! Iceberg, ORC, DuckDB, and Mixed tables backed by [`ScandalExec`].

mod partial;

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::ReplaceChildrenOptions;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use scandal::compile::Blueprint;
use scandal::plan::{Emit, FieldId};
use scandal::scan::OrderMode;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::Expression;

use self::partial::convert_raw_group_by_record_batch;
use crate::agg_exec::ScandalAggExpr;
use crate::exec::{
    ScanStreams, ScandalExec, ScandalExecTelemetry, SharedScanState, build_plan_properties,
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
    aggs: Arc<[ScandalAggExpr]>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    streams: ScanStreams,
    metrics: ExecutionPlanMetricsSet,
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
        Self {
            source,
            key_expr,
            key_col,
            key_referenced_cols,
            aggs: aggs.into(),
            output_schema,
            output_partitions: partitions,
            cache,
            streams: ScanStreams::new(&metrics),
            metrics,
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
        self.streams.telemetry()
    }

    fn fresh_clone(&self) -> Self {
        Self::new(
            Arc::clone(&self.source),
            self.key_expr.clone(),
            self.key_col,
            Arc::clone(&self.key_referenced_cols),
            self.aggs.to_vec(),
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
        for agg in self.aggs.iter() {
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
            for agg in self.aggs.iter() {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let extra_dict_cols: Vec<FieldId> = self.key_col.into_iter().collect();

        let opened = self
            .source
            .open_plan_for_custom_blueprint(
                &zone_cols,
                &extra_dict_cols,
                self.output_partitions,
                &OpenTimeDynamicPruning::default(),
                |dt, preds| self.compile_blueprint_for_dtype(dt, preds),
            )
            .await?;

        let scan = opened
            .scan_builder(&self.source, OrderMode::Unordered)?
            .start();
        Ok(SharedScanState::new(Arc::new(scan), opened.io, None))
    }

    fn clone_for_stream(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
            key_expr: self.key_expr.clone(),
            key_col: self.key_col,
            key_referenced_cols: Arc::clone(&self.key_referenced_cols),
            aggs: Arc::clone(&self.aggs),
            output_schema: Arc::clone(&self.output_schema),
            output_partitions: self.output_partitions,
            cache: Arc::clone(&self.cache),
            streams: self.streams.clone(),
            metrics: self.metrics.clone(),
        }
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
        let _ = self.telemetry();
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let schema = Arc::clone(&self.output_schema);
        let aggs = Arc::clone(&self.aggs);
        self.streams.execute(
            partition,
            self.output_partitions,
            &self.metrics,
            Arc::clone(&schema),
            || {
                let exec = self.clone_for_stream();
                async move { exec.init_shared_state().await }
            },
            move |batch: RecordBatch| convert_raw_group_by_record_batch(&batch, &aggs, &schema),
        )
    }
}
