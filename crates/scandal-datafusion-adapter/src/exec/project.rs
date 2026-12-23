//! Computed outputs are a separate leaf so rules that interpret scan output
//! slots as table ordinals can never mistake an expression for a column.

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::{
    ChildrenPropertiesMode, ReplaceChildrenOptions, SchedulingType, apply_expression_roots,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::{ProjectionExec, all_columns};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use rustc_hash::FxHashSet;
use scandal::operator::scan::ScanRequest;
use scandal::plan::Emit;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{BoundExpression, pack};

use super::arrow_stream::RowExport;
use super::{ScanOutput, ScandalExec, SharedScanState};
use crate::expr::{
    PushedPredicate, convert_table_expr, expr_contains_opaque, extract_open_time_dynamic_pruning,
};
use crate::provider::vortex_to_df_err;

#[derive(Debug)]
pub(crate) struct ScandalProjectExec {
    // Keep the DataFusion expressions for output properties, statistics and
    // subsequent aggregate fusion. Only the bound scan expression executes.
    projection: Arc<ProjectionExec>,
    source: Arc<ScandalExec>,
    emit: BoundExpression,
    row_export: Arc<RowExport>,
    properties: Arc<PlanProperties>,
}

impl ScandalProjectExec {
    pub(super) fn try_new(projection: &ProjectionExec) -> Result<Option<Self>> {
        let Some(source) = projection.input().downcast_ref::<ScandalExec>() else {
            return Ok(None);
        };
        if !source.config.projection_pushdown
            || source.limit.is_some()
            || source.has_inexact_pushed_filter()
            || source.runtime_bloom.is_some()
            || all_columns(projection.expr())
        {
            return Ok(None);
        }

        let input = source.schema();
        let output = projection.schema();
        // Whole structs and lists must stay visible to the nested mask and
        // UNNEST rules. Scalar field extractions can still run in the scan.
        if output
            .fields()
            .iter()
            .any(|field| field.data_type().is_nested())
        {
            return Ok(None);
        }
        let session = source.vortex_session();
        let mut names = FxHashSet::default();
        let mut fields = Vec::with_capacity(projection.expr().len());
        for item in projection.expr() {
            if !names.insert(&item.alias) || is_volatile(&item.expr) {
                return Ok(None);
            }
            let Some(expr) = convert_table_expr(&item.expr, &input, session)? else {
                return Ok(None);
            };
            // Never fold opaque DataFusionExprFn expressions into Emit::Project, which
            // would cause Vortex -> Arrow -> Vortex -> Arrow double roundtrips.
            if expr_contains_opaque(&expr) {
                return Ok(None);
            }
            fields.push((item.alias.as_str(), expr));
        }

        let dtype = source.table.plan().dtype();
        let Ok(emit) = pack(fields, dtype.nullability()).bind(dtype) else {
            return Ok(None);
        };
        let Ok(expected) = session.arrow().from_arrow_schema(output.as_ref()) else {
            return Ok(None);
        };
        if !emit.dtype().eq_ignore_nullability(&expected) {
            return Ok(None);
        }
        let row_export = Arc::new(RowExport::identity(output, session));
        let properties = Arc::new(
            (**projection.properties())
                .clone()
                .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Some(Self {
            source: source.reset_scan(),
            projection: Arc::new(projection.clone()),
            emit,
            row_export,
            properties,
        }))
    }

    pub(crate) fn projection(&self) -> &Arc<ProjectionExec> {
        &self.projection
    }

    pub(crate) fn source(&self) -> &Arc<ScandalExec> {
        &self.source
    }

    pub(crate) fn with_source(&self, next_source: Arc<ScandalExec>) -> Result<Self> {
        let updated_proj_plan = Arc::clone(&self.projection).replace_children(
            vec![Arc::clone(&next_source) as Arc<dyn ExecutionPlan>],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let updated_proj = updated_proj_plan
            .downcast_ref::<ProjectionExec>()
            .ok_or_else(|| {
                DataFusionError::Internal("Expected ProjectionExec after replace_children".into())
            })?;
        let properties = Arc::new(
            (**updated_proj.properties())
                .clone()
                .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Self {
            projection: Arc::new(updated_proj.clone()),
            source: next_source,
            emit: self.emit.clone(),
            row_export: Arc::clone(&self.row_export),
            properties,
        })
    }

    pub(crate) fn with_shared_budget(&self, rows: usize) -> Option<Self> {
        let limited = self.source.with_shared_budget(rows)?;
        self.with_source(Arc::new(limited)).ok()
    }

    fn open(
        source: &ScandalExec,
        emit: BoundExpression,
        task: &TaskContext,
    ) -> Result<SharedScanState> {
        let open_dyn = extract_open_time_dynamic_pruning(source.dynamic_filters());
        let opened = source.open_plan_for_custom_request(
            task,
            &[],
            &[],
            source.output_partitions(),
            &open_dyn,
            |dtype, predicates| {
                let (required, advisory) = predicates.split_at(source.pushed_predicates().len());
                let filter =
                    PushedPredicate::bind_conjunction(required, dtype).map_err(vortex_to_df_err)?;
                let advisory =
                    PushedPredicate::bind_conjunction(advisory, dtype).map_err(vortex_to_df_err)?;
                Ok(ScanRequest::new_with_advisory_filter(
                    filter,
                    advisory,
                    Emit::Project(emit.clone()),
                    source.vortex_session(),
                ))
            },
        )?;
        let mut builder = opened.builder;
        if let Some(lim) = source.limit() {
            builder = builder.with_row_limit(u64::try_from(lim).unwrap_or(u64::MAX));
        }
        Ok(SharedScanState::new(Arc::new(builder.start()), opened.io))
    }
}

impl DisplayAs for ScandalProjectExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalProjectExec: format={}, filters={}, emit={}",
            self.source.format_names(),
            self.source.pushed_predicates().len(),
            self.emit
        )?;
        if !self.source.dynamic_filters().is_empty() {
            write!(
                f,
                ", dynamic_filters={}",
                self.source.dynamic_filters().len()
            )?;
        }
        if let Some(lim) = self.source.limit() {
            write!(f, ", fetch={lim}")?;
        }
        if let Some((col, opts)) = self.source.zone_sort_order() {
            let dir = if opts.descending { "DESC" } else { "ASC" };
            if let Some(field) = self.source.table_schema().fields().get(col.0) {
                write!(f, ", zone_order={}({dir})", field.name())?;
            } else {
                write!(f, ", zone_order=#{}({dir})", col.0)?;
            }
        }
        if self.source.runtime_bloom().is_some() {
            write!(f, ", runtime_bloom=true")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ScandalProjectExec {
    fn name(&self) -> &'static str {
        "ScandalProjectExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        match self.projection.apply_expressions(f)? {
            TreeNodeRecursion::Stop => Ok(TreeNodeRecursion::Stop),
            _ => apply_expression_roots(self.source.dynamic_filters(), f),
        }
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalProjectExec is a leaf".into(),
            ));
        }
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            source: self.source.reset_scan(),
            projection: Arc::clone(&self.projection),
            emit: self.emit.clone(),
            row_export: Arc::clone(&self.row_export),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(next) = self.source.repartitioned(target_partitions, config)? else {
            return Ok(None);
        };
        let next_scan = next.downcast_ref::<ScandalExec>().ok_or_else(|| {
            DataFusionError::Internal("Expected ScandalExec from repartitioned".into())
        })?;
        Ok(Some(Arc::new(
            self.with_source(Arc::new(next_scan.fresh_clone()))?,
        )))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let next = self.source.with_fetch(limit)?;
        let next_scan = next.downcast_ref::<ScandalExec>()?;
        self.with_source(Arc::new(next_scan.fresh_clone()))
            .ok()
            .map(|exec| Arc::new(exec) as Arc<dyn ExecutionPlan>)
    }

    fn fetch(&self) -> Option<usize> {
        self.source.fetch()
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        incoming: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // A join or Top-K can publish a filter after projection folding.
        // Let DataFusion remap each filter independently through the original
        // expressions so one unsupported sibling never drops pushable filters.
        if incoming.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(incoming));
        }
        let total = incoming.parent_filters.len();
        let predicates = incoming
            .parent_filters
            .iter()
            .map(|p| Arc::clone(&p.filter))
            .collect();
        let description = self
            .projection
            .gather_filters_for_pushdown(phase, predicates, config)?;
        let Some(remapped) = description.parent_filters().pop() else {
            return Ok(FilterPushdownPropagation::all_unsupported(incoming));
        };
        let mut pushable_indices = Vec::with_capacity(total);
        let mut pushable_filters = Vec::with_capacity(total);
        for (idx, (item, mapped)) in incoming
            .parent_filters
            .into_iter()
            .zip(remapped)
            .enumerate()
        {
            if matches!(mapped.discriminant, PushedDown::Yes) {
                pushable_indices.push(idx);
                pushable_filters.push(ChildFilterPushdownResult {
                    filter: mapped.predicate,
                    child_results: item.child_results,
                });
            }
        }
        if pushable_filters.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![PushedDown::No; total],
            ));
        }
        let mut result = self.source.handle_child_pushdown_result(
            phase,
            ChildPushdownResult {
                parent_filters: pushable_filters,
                self_filters: incoming.self_filters,
            },
            config,
        )?;
        let mut statuses = vec![PushedDown::No; total];
        for (orig_idx, status) in pushable_indices.into_iter().zip(result.filters) {
            statuses[orig_idx] = status;
        }
        let mut prop = FilterPushdownPropagation::with_parent_pushdown_result(statuses);
        if let Some(scan) = result.updated_node.take() {
            let updated: Arc<dyn ExecutionPlan> =
                if let Some(next_scan) = scan.downcast_ref::<ScandalExec>() {
                    // Keep computed projections fused inside `ScandalProjectExec` in place instead of
                    // unwrapping back to `ProjectionExec(ScandalExec)`.
                    Arc::new(self.with_source(Arc::new(next_scan.fresh_clone()))?)
                } else {
                    Arc::clone(&self.projection).replace_children(
                        vec![scan],
                        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                    )?
                };
            prop = prop.with_updated_node(updated);
        }
        Ok(prop)
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let input = self.source.statistics_from_inputs(&[], args)?;
        self.projection.statistics_from_inputs(&[input], args)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.source.metrics()
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.source.streams.execute(
            partition,
            self.source.output_partitions(),
            &self.source.metrics,
            ScanOutput::rows(Arc::clone(&self.row_export), &context),
            || {
                // As in ScandalExec, defer opening until the first poll and
                // keep the initializer independent of the active streams.
                let source = Arc::clone(
                    self.source
                        .init_exec
                        .get_or_init(|| self.source.reset_scan()),
                );
                let emit = self.emit.clone();
                async move { Self::open(&source, emit, &context) }
            },
            Ok,
        )
    }
}
