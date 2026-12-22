//! DataFusion 56 [`ExecutionPlan`] (`ScandalUnnestExec`) executing fused `Emit::Unnest` across
//! Vortex, Parquet, Iceberg, DuckDB, and Mixed tables backed by [`ScandalExec`](crate::ScandalExec).

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use crate::convert::ExpressionConverter;
use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalExprRef,
};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions, SchedulingType, apply_expression_roots,
};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{Emit, FieldOrdinal, FieldPath, UnnestNullHandling, UnnestSpec};
use vortex_array::dtype::DType;
use vortex_expr::{Expression, and_collect};

use crate::exec::{
    ScanOutput, ScanStreams, ScandalExec, ScandalExecTelemetry, SharedScanState,
    reconcile_column_array,
};
use crate::expr::{
    PushedPredicate, dynamic_conjuncts, extract_open_time_dynamic_pruning, is_infallible,
};
use crate::provider::vortex_to_df_err;
use crate::rules::unnest::PostUnnestTransform;

/// DataFusion 56 [`ExecutionPlan`] executing fused `Emit::Unnest` directly over [`ScandalExec`].
pub struct ScandalUnnestExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    out_partitions: usize,
    source: Arc<ScandalExec>,
    list_path: FieldPath,
    null_handling: UnnestNullHandling,
    parent_predicates: Vec<PushedPredicate>,
    dynamic_parent_filters: Vec<PhysicalExprRef>,
    element_filter_exprs: Vec<Expression>,
    post_filter_exprs: Vec<Expression>,
    scan_projection: Expression,
    post_transform: Option<PostUnnestTransform>,
    output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>>,
    streams: ScanStreams,
    metrics: ExecutionPlanMetricsSet,
}

impl ScandalUnnestExec {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        schema: SchemaRef,
        eq_properties: EquivalenceProperties,
        out_partitions: usize,
        raw_source: Arc<ScandalExec>,
        list_path: FieldPath,
        null_handling: UnnestNullHandling,
        parent_predicates: Vec<PushedPredicate>,
        dynamic_parent_filters: Vec<PhysicalExprRef>,
        element_filter_exprs: Vec<Expression>,
        post_filter_exprs: Vec<Expression>,
        scan_projection: Expression,
        post_transform: Option<PostUnnestTransform>,
        output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>>,
    ) -> Self {
        let partitions = out_partitions.max(1);
        let properties = Arc::new(
            PlanProperties::new(
                eq_properties,
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        let source =
            Arc::new(raw_source.clone_with_table_filters(
                parent_predicates.clone(),
                dynamic_parent_filters.clone(),
            ));
        let metrics = ExecutionPlanMetricsSet::new();
        Self {
            schema,
            properties,
            out_partitions: partitions,
            source,
            list_path,
            null_handling,
            parent_predicates,
            dynamic_parent_filters,
            element_filter_exprs,
            post_filter_exprs,
            scan_projection,
            post_transform,
            output_col_to_parent_table_expr,
            streams: ScanStreams::new(&metrics),
            metrics,
        }
    }

    /// Underlying [`ScandalExec`] source descriptor.
    #[must_use]
    pub const fn source(&self) -> &Arc<ScandalExec> {
        &self.source
    }

    /// Target list [`FieldPath`] being unnested.
    #[must_use]
    pub const fn list_path(&self) -> &FieldPath {
        &self.list_path
    }

    /// Effective [`UnnestNullHandling`] policy.
    #[must_use]
    pub const fn null_handling(&self) -> UnnestNullHandling {
        self.null_handling
    }

    /// Number of pushed element-level filter conjuncts.
    #[must_use]
    pub fn element_filter_count(&self) -> usize {
        self.element_filter_exprs.len()
    }

    /// Live telemetry snapshot (`HostScanTelemetry` + `IoPumpMetrics`).
    #[must_use]
    pub fn telemetry(&self) -> ScandalExecTelemetry {
        self.streams.telemetry()
    }

    fn compile_request_for_dtype(
        &self,
        dtype: &DType,
        preds: &[PushedPredicate],
    ) -> DFResult<ScanRequest> {
        // Fusion may absorb an inner FilterExec. Every parent term must hold
        // before expanding the list, including live dynamic predicates.
        let bound_parent_filter =
            PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
        let elem_dtype =
            UnnestSpec::elem_dtype(dtype, &self.list_path).map_err(vortex_to_df_err)?;
        let file_null_handling =
            UnnestSpec::effective_null_handling(dtype, &self.list_path, self.null_handling)
                .map_err(vortex_to_df_err)?;
        let virtual_row_dtype =
            UnnestSpec::virtual_row_dtype(dtype, &self.list_path, file_null_handling)
                .map_err(vortex_to_df_err)?;

        let bound_elem_filter = and_collect(self.element_filter_exprs.iter().cloned())
            .map(|f| f.bind(&elem_dtype)?.optimize_recursive())
            .transpose()
            .map_err(vortex_to_df_err)?;
        let bound_post_filter = and_collect(self.post_filter_exprs.iter().cloned())
            .map(|f| f.bind(&virtual_row_dtype)?.optimize_recursive())
            .transpose()
            .map_err(vortex_to_df_err)?;
        let bound_projection = self
            .scan_projection
            .bind(&virtual_row_dtype)
            .and_then(|b| b.optimize_recursive())
            .map_err(vortex_to_df_err)?;

        let spec = UnnestSpec::new(self.list_path.clone(), bound_projection)
            .with_null_handling(file_null_handling)
            .with_element_filter(bound_elem_filter)
            .with_post_filter(bound_post_filter);

        Ok(ScanRequest::new_with_session(
            bound_parent_filter,
            Emit::unnest(spec),
            self.source.vortex_session(),
        ))
    }

    async fn init_shared_state(&self, task: &TaskContext) -> DFResult<SharedScanState> {
        let open_dyn = extract_open_time_dynamic_pruning(self.source.dynamic_filters());

        let opened = self.source.open_plan_for_custom_request(
            task,
            &[],
            &[],
            self.out_partitions,
            &open_dyn,
            |dt, preds| self.compile_request_for_dtype(dt, preds),
        )?;

        let scan = opened.builder.start();
        Ok(SharedScanState::new(Arc::new(scan), opened.io))
    }

    fn clone_for_stream(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            out_partitions: self.out_partitions,
            source: Arc::clone(&self.source),
            list_path: self.list_path.clone(),
            null_handling: self.null_handling,
            parent_predicates: self.parent_predicates.clone(),
            dynamic_parent_filters: self.dynamic_parent_filters.iter().map(Arc::clone).collect(),
            element_filter_exprs: self.element_filter_exprs.clone(),
            post_filter_exprs: self.post_filter_exprs.clone(),
            scan_projection: self.scan_projection.clone(),
            post_transform: self.post_transform.clone(),
            output_col_to_parent_table_expr: self.output_col_to_parent_table_expr.clone(),
            streams: self.streams.clone(),
            metrics: self.metrics.clone(),
        }
    }
}

impl fmt::Debug for ScandalUnnestExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalUnnestExec")
            .field("format", &self.source.format_names())
            .field("list_path", &self.list_path)
            .field("null_handling", &self.null_handling)
            .field("partitions", &self.out_partitions)
            .finish()
    }
}

const fn null_handling_label(nh: UnnestNullHandling) -> &'static str {
    match nh {
        UnnestNullHandling::Drop => "Drop",
        UnnestNullHandling::PreserveNulls => "PreserveNulls",
        UnnestNullHandling::PreserveNullsAndEmpty => "PreserveNullsAndEmpty",
    }
}

impl DisplayAs for ScandalUnnestExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalUnnestExec: format={}, list_path={}, null_handling={}, elem_filters={}, post_filters={}, partitions={}",
            self.source.format_names(),
            self.list_path,
            null_handling_label(self.null_handling),
            self.element_filter_exprs.len(),
            self.post_filter_exprs.len(),
            self.out_partitions
        )?;
        if !self.parent_predicates.is_empty() {
            write!(f, ", parent_filters={}", self.parent_predicates.len())?;
        }
        if !self.dynamic_parent_filters.is_empty() {
            write!(f, ", dynamic_filters={}", self.dynamic_parent_filters.len())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ScandalUnnestExec {
    fn name(&self) -> &'static str {
        "ScandalUnnestExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        apply_expression_roots(&self.dynamic_parent_filters, f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalUnnestExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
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
                "ScandalUnnestExec is a leaf ExecutionPlan and accepts 0 children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            Arc::clone(&self.schema),
            self.properties.eq_properties.clone(),
            self.out_partitions,
            self.source.reset_scan(),
            self.list_path.clone(),
            self.null_handling,
            self.parent_predicates.clone(),
            self.dynamic_parent_filters.iter().map(Arc::clone).collect(),
            self.element_filter_exprs.clone(),
            self.post_filter_exprs.clone(),
            self.scan_projection.clone(),
            self.post_transform.clone(),
            self.output_col_to_parent_table_expr.clone(),
        )))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DFResult<FilterDescription> {
        Ok(FilterDescription::all_unsupported(&parent_filters, &[]))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if child_pushdown_result.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        let table_schema = self.source.table_schema().as_ref();
        let converter = ExpressionConverter::new(self.source.vortex_session().clone());
        let mut new_parent_preds = self.parent_predicates.clone();
        let mut new_dynamic: Vec<PhysicalExprRef> =
            self.dynamic_parent_filters.iter().map(Arc::clone).collect();
        let mut statuses = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut updated = false;

        for pf in &child_pushdown_result.parent_filters {
            let filter = &pf.filter;
            if is_volatile(filter) {
                statuses.push(PushedDown::No);
                continue;
            }

            let mut all_parent = true;
            let remapped = Arc::clone(filter)
                .transform(|n| {
                    if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                        if let Some(Some(parent_expr)) =
                            self.output_col_to_parent_table_expr.get(col.index())
                        {
                            return Ok(Transformed::yes(Arc::clone(parent_expr)));
                        }
                        all_parent = false;
                    }
                    Ok(Transformed::no(n))
                })?
                .data;

            if !all_parent {
                statuses.push(PushedDown::No);
                continue;
            }

            if DynamicFilterTracking::classify(&remapped).contains_dynamic_filter() {
                for conjunct in datafusion::physical_expr::split_conjunction(&remapped) {
                    if DynamicFilterTracking::classify(conjunct).contains_dynamic_filter() {
                        for leaf in dynamic_conjuncts(conjunct) {
                            new_dynamic.push(Arc::clone(leaf));
                            updated = true;
                        }
                    } else if let Some(vx_expr) = converter.try_convert(conjunct, table_schema)?
                        && is_infallible(&vx_expr)
                    {
                        let mut cols: Vec<FieldOrdinal> = collect_columns(conjunct)
                            .into_iter()
                            .filter_map(|c| {
                                let idx = c.index();
                                (idx < table_schema.fields().len()).then_some(FieldOrdinal(idx))
                            })
                            .collect();
                        cols.sort_unstable();
                        cols.dedup();
                        let pred = PushedPredicate::new(vx_expr, cols);
                        if !new_parent_preds.contains(&pred) {
                            new_parent_preds.push(pred);
                        }
                        updated = true;
                    }
                }
                statuses.push(PushedDown::No);
            } else if let Some(vx_expr) = converter.try_convert(&remapped, table_schema)?
                && is_infallible(&vx_expr)
            {
                let mut cols: Vec<FieldOrdinal> = collect_columns(&remapped)
                    .into_iter()
                    .filter_map(|c| {
                        let idx = c.index();
                        (idx < table_schema.fields().len()).then_some(FieldOrdinal(idx))
                    })
                    .collect();
                cols.sort_unstable();
                cols.dedup();
                let pred = PushedPredicate::new(vx_expr, cols);
                if !new_parent_preds.contains(&pred) {
                    new_parent_preds.push(pred);
                }
                statuses.push(PushedDown::Yes);
                updated = true;
            } else {
                statuses.push(PushedDown::No);
            }
        }

        if !updated {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                statuses,
            ));
        }

        let new_exec = Arc::new(Self::new(
            Arc::clone(&self.schema),
            self.properties.eq_properties.clone(),
            self.out_partitions,
            Arc::clone(&self.source),
            self.list_path.clone(),
            self.null_handling,
            new_parent_preds,
            new_dynamic,
            self.element_filter_exprs.clone(),
            self.post_filter_exprs.clone(),
            self.scan_projection.clone(),
            self.post_transform.clone(),
            self.output_col_to_parent_table_expr.clone(),
        )) as Arc<dyn ExecutionPlan>;

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(statuses)
                .with_updated_node(new_exec),
        )
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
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
        let schema = Arc::clone(&self.schema);
        let post_transform = self.post_transform.clone();
        let export_schema = post_transform
            .as_ref()
            .map_or_else(|| Arc::clone(&schema), |post| Arc::clone(&post.raw_schema));
        self.streams.execute(
            partition,
            self.out_partitions,
            &self.metrics,
            ScanOutput::aligned(Arc::clone(&schema), export_schema, &context, true),
            || {
                let exec = self.clone_for_stream();
                async move { exec.init_shared_state(&context).await }
            },
            move |batch: RecordBatch| {
                finalize_unnest_record_batch(batch, &schema, post_transform.as_ref())
            },
        )
    }
}

fn reconcile_exact_schema(batch: RecordBatch, target_schema: &SchemaRef) -> DFResult<RecordBatch> {
    let num_rows = batch.num_rows();
    if target_schema.fields().is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(target_schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )
        .map_err(DataFusionError::from);
    }
    if batch.num_columns() != target_schema.fields().len() {
        return Err(DataFusionError::Internal(format!(
            "ScandalUnnestExec column count mismatch: batch has {}, target schema has {}",
            batch.num_columns(),
            target_schema.fields().len()
        )));
    }
    if batch.schema().as_ref() == target_schema.as_ref() {
        return Ok(batch);
    }
    let mut cols: Vec<ArrowArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for (idx, field) in target_schema.fields().iter().enumerate() {
        cols.push(reconcile_column_array(batch.column(idx), field.as_ref())?);
    }
    RecordBatch::try_new_with_options(
        Arc::clone(target_schema),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(DataFusionError::from)
}

fn finalize_unnest_record_batch(
    batch: RecordBatch,
    target_schema: &SchemaRef,
    post_transform: Option<&PostUnnestTransform>,
) -> DFResult<RecordBatch> {
    if let Some(post) = post_transform {
        let mut raw_batch = reconcile_exact_schema(batch, &post.raw_schema)?;
        if let Some(pred) = &post.residual_filter {
            raw_batch = batch_filter(&raw_batch, pred)?;
            if raw_batch.num_rows() == 0 {
                return Ok(RecordBatch::new_empty(Arc::clone(target_schema)));
            }
        }
        let projected = post.projector.project_batch(&raw_batch)?;
        return reconcile_exact_schema(projected, target_schema);
    }
    reconcile_exact_schema(batch, target_schema)
}
