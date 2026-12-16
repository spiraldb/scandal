//! Computed outputs are a separate leaf so rules that interpret scan output
//! slots as table ordinals can never mistake an expression for a column.

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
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
use crate::expr::{OpenTimeDynamicPruning, PushedPredicate, convert_table_expr};
use crate::provider::vortex_to_df_err;

#[derive(Debug)]
pub(crate) struct ScandalProjectExec {
    // Keep the DataFusion expressions for output properties, statistics and
    // subsequent aggregate fusion. Only the bound scan expression executes.
    projection: Arc<ProjectionExec>,
    source: Arc<ScandalExec>,
    emit: BoundExpression,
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
            // Use the aggregate converter too, including its DataFusion
            // overflow-policy handling for integer arithmetic.
            let Some(expr) = convert_table_expr(&item.expr, &input, session)? else {
                return Ok(None);
            };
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
        Ok(Some(Self {
            source: source.reset_scan(),
            projection: Arc::new(projection.clone()),
            emit,
        }))
    }

    pub(crate) fn projection(&self) -> &Arc<ProjectionExec> {
        &self.projection
    }

    fn open(
        source: &ScandalExec,
        emit: BoundExpression,
        task: &TaskContext,
    ) -> Result<SharedScanState> {
        let opened = source.open_plan_for_custom_request(
            task,
            &[],
            &[],
            source.output_partitions(),
            &OpenTimeDynamicPruning::default(),
            |dtype, predicates| {
                let filter = PushedPredicate::bind_conjunction(predicates, dtype)
                    .map_err(vortex_to_df_err)?;
                Ok(ScanRequest::new_with_session(
                    filter,
                    Emit::Project(emit.clone()),
                    source.vortex_session(),
                ))
            },
        )?;
        Ok(SharedScanState::new(
            Arc::new(opened.builder.start()),
            opened.io,
        ))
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
        )
    }
}

impl ExecutionPlan for ScandalProjectExec {
    fn name(&self) -> &'static str {
        "ScandalProjectExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.projection.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.projection.apply_expressions(f)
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
        }))
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        mut incoming: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // A join or Top-K can publish a filter after projection folding.
        // Let DataFusion remap it through the original expressions. Prefer
        // the ordinary filtered scan if it can use the new predicate.
        if incoming.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(incoming));
        }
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
        for (item, mapped) in incoming.parent_filters.iter_mut().zip(remapped) {
            if matches!(mapped.discriminant, PushedDown::No) {
                return Ok(FilterPushdownPropagation::all_unsupported(incoming));
            }
            item.filter = mapped.predicate;
        }
        let mut result = self
            .source
            .handle_child_pushdown_result(phase, incoming, config)?;
        if let Some(scan) = result.updated_node.take() {
            result.updated_node = Some(Arc::clone(&self.projection).replace_children(
                vec![scan],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?);
        }
        Ok(result)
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
        let schema = self.schema();
        self.source.streams.execute(
            partition,
            self.source.output_partitions(),
            &self.source.metrics,
            ScanOutput::rows(
                RowExport::identity(schema, self.source.vortex_session()),
                &context,
            ),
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
