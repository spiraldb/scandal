//! Fused computed projection (`ScanEmit::Project`) executed directly inside [`ScandalExec`].

use std::fmt;
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_plan::execution_plan::{
    ChildrenPropertiesMode, ReplaceChildrenOptions, SchedulingType,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::projection::{ProjectionExec, all_columns};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use rustc_hash::FxHashSet;
use scandal::operator::scan::ScanRequest;
use scandal::plan::Emit;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{BoundExpression, col, pack};
use vortex_session::VortexSession;

use super::arrow_stream::RowExport;
use super::{ScanEmit, ScandalExec, SharedScanState};
use crate::expr::{
    PushedPredicate, convert_table_expr, expr_contains_opaque, extract_open_time_dynamic_pruning,
};
use crate::provider::vortex_to_df_err;

/// State carried by [`ScanEmit::Project`] inside [`ScandalExec`].
#[derive(Clone, Debug)]
pub struct ProjectEmit {
    /// Original DataFusion `ProjectionExec` wrapping the `ScanEmit::Columns` view of this scan,
    /// kept for output properties, statistics, filter remapping, and downstream rule inspection.
    pub(crate) projection: Arc<ProjectionExec>,
    pub(crate) expr: BoundExpression,
    pub(crate) row_export: Arc<RowExport>,
}

impl ProjectEmit {
    pub fn new(projection: ProjectionExec, expr: BoundExpression, session: &VortexSession) -> Self {
        Self {
            row_export: Arc::new(RowExport::identity(projection.schema(), session)),
            projection: Arc::new(projection),
            expr,
        }
    }

    pub fn expression(&self) -> &BoundExpression {
        &self.expr
    }

    fn bits(dtype: &DataType) -> Option<usize> {
        match dtype {
            DataType::Boolean => Some(1),
            DataType::FixedSizeBinary(n) => usize::try_from(*n).ok()?.checked_mul(8),
            _ => dtype.primitive_width().map(|n| n * 8),
        }
    }

    /// Bind independent output slots. Raw inputs of residuals keep their names so
    /// DataFusion can reassign their indices after the scan schema changes.
    pub fn push(
        projection: &ProjectionExec,
        dtype: &DType,
        session: &VortexSession,
        build: impl FnOnce(ProjectionExec, BoundExpression) -> DFResult<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if all_columns(projection.expr()) {
            return Ok(None);
        }
        let input = projection.input().schema();
        let output = projection.schema();
        let mut names = FxHashSet::default();
        let mut raw = Vec::new();
        let mut pushed = Vec::new();
        let mut residual = projection.expr().to_vec();
        for (i, item) in projection.expr().iter().enumerate() {
            let field = output.field(i);
            if !field.data_type().is_nested()
                && let Some(expr) = convert_table_expr(&item.expr, &input, session)?
                && !expr_contains_opaque(&expr)
                && let Ok(expected) = session.arrow().from_arrow_field(field)
                && expr
                    .return_dtype(dtype)
                    .is_ok_and(|dt| dt.eq_ignore_nullability(&expected))
            {
                pushed.push((i, item.clone(), expr));
            } else {
                for col in collect_columns(&item.expr) {
                    if names.insert(col.name().to_owned()) {
                        raw.push(col);
                    }
                }
            }
        }
        // A result replaces one slot. Count only inputs that can
        // disappear, excluding direct outputs and inputs of residuals.
        // Keeping an expression can make another input necessary too.
        let direct: FxHashSet<_> = pushed
            .iter()
            .filter_map(|(_, item, _)| item.expr.downcast_ref::<Column>().map(Column::index))
            .collect();
        loop {
            let before = raw.len();
            pushed.retain(|(i, item, _)| {
                let Some(width) = Self::bits(output.field(*i).data_type()) else {
                    return true;
                };
                if item.expr.is::<Column>() {
                    return true;
                }
                let inputs = collect_columns(&item.expr);
                if inputs.is_empty()
                    || inputs.iter().any(|c| {
                        Self::bits(input.field(c.index()).data_type())
                            .is_none_or(|bits| bits > width)
                    })
                {
                    return true;
                }
                let freed = inputs
                    .iter()
                    .filter(|c| !direct.contains(&c.index()) && !names.contains(c.name()));
                if freed.take(2).count() > 1 {
                    return true;
                }
                for col in inputs {
                    if names.insert(col.name().to_owned()) {
                        raw.push(col);
                    }
                }
                false
            });
            if raw.len() == before {
                break;
            }
        }
        if pushed.iter().all(|(_, item, _)| item.expr.is::<Column>()) {
            return Ok(None);
        }
        // A residual and a direct output can share the same input slot.
        pushed.retain(|(_, item, _)| {
            !item
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|c| names.contains(c.name()))
        });
        raw.sort_by_key(Column::index);
        let mut items = Vec::new();
        let mut fields = Vec::new();
        for column in raw {
            let name = column.name().to_owned();
            fields.push((name.clone(), col(name.as_str())));
            items.push(ProjectionExpr::new(Arc::new(column), name));
        }
        let mut partial = pushed.len() != residual.len();
        for (i, mut item, expr) in pushed {
            while !names.insert(item.alias.clone()) {
                partial = true;
                item.alias.push('_');
            }
            residual[i].expr = Arc::new(Column::new(&item.alias, items.len()));
            fields.push((item.alias.clone(), expr));
            items.push(item);
        }
        let Ok(expr) = pack(fields, dtype.nullability()).bind(dtype) else {
            return Ok(None);
        };
        if !partial {
            return build(projection.clone(), expr).map(Some);
        }
        let inner = ProjectionExec::try_new(items, Arc::clone(projection.input()))?;
        let schema = inner.schema();
        for item in &mut residual {
            item.expr = reassign_expr_columns(Arc::clone(&item.expr), &schema)?;
        }
        let scan = build(inner, expr)?;
        Ok(Some(Arc::new(
            ProjectionExec::try_new_with_schema_metadata(residual, scan, &output)?,
        )))
    }

    /// Underlying DataFusion [`ProjectionExec`].
    #[must_use]
    pub fn df_projection(&self) -> &Arc<ProjectionExec> {
        &self.projection
    }

    /// Underlying `ScanEmit::Columns` [`ScandalExec`] child of [`Self::df_projection`].
    #[must_use]
    pub(crate) fn source_columns(&self) -> Option<&ScandalExec> {
        self.projection.input().downcast_ref::<ScandalExec>()
    }

    /// Syncs `projection` to wrap `columns_scan` and returns recomputed cooperative properties.
    pub(super) fn sync_with_columns(
        &mut self,
        columns_scan: Arc<ScandalExec>,
    ) -> DFResult<Arc<PlanProperties>> {
        let updated_plan = Arc::clone(&self.projection).replace_children(
            vec![columns_scan as Arc<dyn ExecutionPlan>],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let updated_proj = updated_plan
            .downcast_ref::<ProjectionExec>()
            .ok_or_else(|| {
                DataFusionError::Internal("Expected ProjectionExec after replace_children".into())
            })?;
        let properties = Arc::new(
            (**updated_proj.properties())
                .clone()
                .with_scheduling_type(SchedulingType::Cooperative),
        );
        self.projection = Arc::new(updated_proj.clone());
        Ok(properties)
    }

    pub(super) fn fmt_as(&self, scan: &ScandalExec, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalExec: emit=project({}), format={}, filters={}",
            self.expr,
            scan.format_names(),
            scan.pushed_predicates().len(),
        )?;
        if !scan.dynamic_filters().is_empty() {
            write!(f, ", dynamic_filters={}", scan.dynamic_filters().len())?;
        }
        if let Some(lim) = scan.limit() {
            write!(f, ", fetch={lim}")?;
        }
        if let Some((col, opts)) = scan.zone_sort_order() {
            let dir = if opts.descending { "DESC" } else { "ASC" };
            if let Some(field) = scan.table_schema().fields().get(col.0) {
                write!(f, ", zone_order={}({dir})", field.name())?;
            } else {
                write!(f, ", zone_order=#{}({dir})", col.0)?;
            }
        }
        if scan.runtime_bloom().is_some() {
            write!(f, ", runtime_bloom=true")?;
        }
        Ok(())
    }
}

impl ScandalExec {
    /// Tries to fold a DataFusion [`ProjectionExec`] over a `ScanEmit::Columns` [`ScandalExec`]
    /// into a single `ScanEmit::Project` [`ScandalExec`].
    pub(crate) fn try_from_projection(
        projection: &ProjectionExec,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(source) = projection.input().downcast_ref::<ScandalExec>() else {
            return Ok(None);
        };
        if !matches!(source.emit, ScanEmit::Columns)
            || !source.config.projection_pushdown
            || source.limit.is_some()
            || source.has_inexact_pushed_filter()
            || source.runtime_bloom.is_some()
        {
            return Ok(None);
        }

        ProjectEmit::push(
            projection,
            source.table.plan().dtype(),
            source.vortex_session(),
            |projection, expr| {
                let mut exec = source.fresh_clone();
                let mut project = ProjectEmit::new(projection, expr, source.vortex_session());
                exec.cache = project.sync_with_columns(source.reset_scan())?;
                exec.emit = ScanEmit::Project(Box::new(project));
                Ok(Arc::new(exec))
            },
        )
    }

    pub(super) fn init_project_state(
        &self,
        expr: BoundExpression,
        task: &TaskContext,
    ) -> DFResult<SharedScanState> {
        let open_dyn = extract_open_time_dynamic_pruning(self.dynamic_filters());
        let opened = self.open_plan_for_custom_request(
            task,
            &[],
            &[],
            self.output_partitions(),
            &open_dyn,
            |dtype, predicates| {
                let (required, advisory) = predicates.split_at(self.pushed_predicates().len());
                let filter =
                    PushedPredicate::bind_conjunction(required, dtype).map_err(vortex_to_df_err)?;
                let advisory =
                    PushedPredicate::bind_conjunction(advisory, dtype).map_err(vortex_to_df_err)?;
                Ok(ScanRequest::new_with_advisory_filter(
                    filter,
                    advisory,
                    Emit::Project(expr.clone()),
                    self.vortex_session(),
                ))
            },
        )?;
        let mut builder = opened.builder;
        if let Some(lim) = self.limit() {
            builder = builder.with_row_limit(u64::try_from(lim).unwrap_or(u64::MAX));
        }
        Ok(SharedScanState::new(Arc::new(builder.start()), opened.io))
    }

    pub(super) fn handle_project_pushdown(
        &self,
        proj: &ProjectEmit,
        phase: FilterPushdownPhase,
        incoming: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if incoming.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(incoming));
        }
        let total = incoming.parent_filters.len();
        let predicates = incoming
            .parent_filters
            .iter()
            .map(|p| Arc::clone(&p.filter))
            .collect();
        let description = proj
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
        let mut result = self.handle_columns_pushdown(ChildPushdownResult {
            parent_filters: pushable_filters,
            self_filters: incoming.self_filters,
        })?;
        let mut statuses = vec![PushedDown::No; total];
        for (orig_idx, status) in pushable_indices.into_iter().zip(result.filters) {
            statuses[orig_idx] = status;
        }
        let mut prop = FilterPushdownPropagation::with_parent_pushdown_result(statuses);
        if let Some(updated) = result.updated_node.take() {
            prop = prop.with_updated_node(updated);
        }
        Ok(prop)
    }
}
