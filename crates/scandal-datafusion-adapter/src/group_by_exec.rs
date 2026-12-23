//! DataFusion 56 [`ExecutionPlan`] (`ScandalGroupByExec`) executing compressed streaming partial
//! `GROUP BY` and `DISTINCT` (`Emit::grouped_aggregate`) format-agnostically across Vortex, Parquet,
//! Iceberg, DuckDB, and Mixed tables backed by [`ScandalExec`].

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
use scandal::compile::EvidenceEvaluator;
use scandal::plan::FieldOrdinal;
use vortex_array::dtype::DType;
use vortex_expr::Expression;

use self::partial::convert_raw_group_by_record_batch;
use crate::agg_exec::ScandalAggExpr;
use crate::exec::{
    ScanOutput, ScanStreams, ScandalExec, ScandalExecTelemetry, SharedScanState,
    build_plan_properties,
};
use crate::expr::OpenTimeDynamicPruning;

/// DataFusion 56 [`ExecutionPlan`] streaming compressed partial `GROUP BY` / `DISTINCT` batches
/// (`Emit::grouped_aggregate`) across all DataFusion output partitions over [`ScandalExec`].
///
/// Exploits:
/// 1. 0-I/O constant-zone statistics folding (single-key fixed-width scans),
/// 2. 0-codes `Plan::Dict` `DISTINCT` (`all_values_referenced`) across Vortex & Parquet dictionary columns,
/// 3. Zero-hash code-indexed `DictArray` accumulation across Vortex & Parquet dictionary columns,
/// 4. Low-cardinality primitive / packed multi-key integer partial aggregation and exact streaming-partial fallback.
#[derive(Debug)]
pub struct ScandalGroupByExec {
    source: Arc<ScandalExec>,
    key_exprs: Arc<[Expression]>,
    key_cols: Arc<[Option<FieldOrdinal>]>,
    key_referenced_cols: Arc<[FieldOrdinal]>,
    aggs: Arc<[ScandalAggExpr]>,
    output_schema: SchemaRef,
    output_partitions: usize,
    cache: Arc<PlanProperties>,
    streams: ScanStreams,
    metrics: ExecutionPlanMetricsSet,
}

impl ScandalGroupByExec {
    /// Constructs a new [`ScandalGroupByExec`] over `source` with one or more grouping keys.
    #[must_use]
    pub fn new(
        source: Arc<ScandalExec>,
        key_exprs: Vec<Expression>,
        key_cols: Vec<Option<FieldOrdinal>>,
        key_referenced_cols: Arc<[FieldOrdinal]>,
        aggs: Vec<ScandalAggExpr>,
        output_schema: SchemaRef,
        output_partitions: usize,
    ) -> Self {
        assert!(
            !key_exprs.is_empty(),
            "ScandalGroupByExec requires at least one key"
        );
        assert_eq!(
            key_exprs.len(),
            key_cols.len(),
            "ScandalGroupByExec key_exprs and key_cols length mismatch"
        );
        let partitions = output_partitions.max(1);
        let cache = Arc::new(build_plan_properties(&output_schema, partitions));
        let metrics = ExecutionPlanMetricsSet::new();
        Self {
            source,
            key_exprs: key_exprs.into(),
            key_cols: key_cols.into(),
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

    /// Primary group-by key expression in `table_schema` coordinates.
    #[must_use]
    pub fn key_expr(&self) -> &Expression {
        &self.key_exprs[0]
    }

    /// All group-by key expressions in `table_schema` coordinates.
    #[must_use]
    pub fn key_exprs(&self) -> &[Expression] {
        &self.key_exprs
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
            self.source.reset_scan(),
            self.key_exprs.to_vec(),
            self.key_cols.to_vec(),
            Arc::clone(&self.key_referenced_cols),
            self.aggs.to_vec(),
            Arc::clone(&self.output_schema),
            self.output_partitions,
        )
    }

    async fn init_shared_state(&self, task: &TaskContext) -> DFResult<SharedScanState> {
        let prefer_zone_stats = self.aggs.iter().all(ScandalAggExpr::prefers_zone_stats);
        let non_null_key_cols: Vec<FieldOrdinal> =
            self.key_cols.iter().copied().flatten().collect();
        let key_is_fixed_width = non_null_key_cols.len() == 1
            && self
                .source
                .table()
                .plan()
                .dtype()
                .as_struct_fields_opt()
                .and_then(|sf| sf.field_by_index(non_null_key_cols[0].0))
                .is_some_and(|dt| !matches!(dt, DType::Utf8(_) | DType::Binary(_)));
        let pushed_preds = self.source.pushed_predicates();
        let predicates_support_pruning = pushed_preds.is_empty()
            || pushed_preds.iter().all(|p| {
                p.expr()
                    .bind(self.source.table().plan().dtype())
                    .ok()
                    .and_then(|b| EvidenceEvaluator::compile_falsify(&b))
                    .is_some()
            });
        let mut zone_cols = Vec::new();
        if key_is_fixed_width && prefer_zone_stats && predicates_support_pruning {
            zone_cols.extend_from_slice(&self.key_referenced_cols);
            for agg in self.aggs.iter() {
                agg.collect_referenced_cols(&mut zone_cols);
            }
            zone_cols.sort_unstable();
            zone_cols.dedup();
        }

        let mut extra_dict_cols: Vec<FieldOrdinal> =
            self.key_cols.iter().copied().flatten().collect();
        extra_dict_cols.sort_unstable();
        extra_dict_cols.dedup();

        let opened = self.source.open_plan_for_custom_request(
            task,
            &zone_cols,
            &extra_dict_cols,
            self.output_partitions,
            &OpenTimeDynamicPruning::default(),
            |dtype, preds| {
                self.source
                    .compile_aggregates(dtype, preds, &self.aggs, &self.key_exprs)
            },
        )?;

        let scan = opened.builder.start();
        Ok(SharedScanState::new(Arc::new(scan), opened.io))
    }

    fn clone_for_stream(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
            key_exprs: Arc::clone(&self.key_exprs),
            key_cols: Arc::clone(&self.key_cols),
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
            "ScandalGroupByExec: format={}, ",
            self.source.format_names()
        )?;
        if self.key_exprs.len() == 1 {
            write!(f, "key={}", self.key_exprs[0])?;
        } else {
            write!(f, "keys=[")?;
            for (i, expr) in self.key_exprs.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{expr}")?;
            }
            write!(f, "]")?;
        }
        write!(
            f,
            ", aggs={}, partitions={}",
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
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let schema = Arc::clone(&self.output_schema);
        let aggs = Arc::clone(&self.aggs);
        let num_keys = self.key_exprs.len();
        self.streams.execute(
            partition,
            self.output_partitions,
            &self.metrics,
            ScanOutput::aligned(Arc::clone(&schema), Arc::clone(&schema), &context, true),
            || {
                let exec = self.clone_for_stream();
                async move { exec.init_shared_state(&context).await }
            },
            move |batch: RecordBatch| {
                convert_raw_group_by_record_batch(&batch, num_keys, &aggs, &schema)
            },
        )
    }
}
