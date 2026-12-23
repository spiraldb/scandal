//! Fused computed projection (`ScanEmit::Project`) executed directly inside [`ScandalExec`].

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::execution_plan::{
    ChildrenPropertiesMode, ReplaceChildrenOptions, SchedulingType,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::projection::{ProjectionExec, all_columns};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use rustc_hash::FxHashSet;
use scandal::operator::scan::ScanRequest;
use scandal::plan::Emit;
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{BoundExpression, pack};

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
    pub(crate) fn try_from_projection(projection: &ProjectionExec) -> DFResult<Option<Self>> {
        let Some(source) = projection.input().downcast_ref::<ScandalExec>() else {
            return Ok(None);
        };
        if !matches!(source.emit, ScanEmit::Columns)
            || !source.config.projection_pushdown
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
        let Ok(expr) = pack(fields, dtype.nullability()).bind(dtype) else {
            return Ok(None);
        };
        let Ok(expected) = session.arrow().from_arrow_schema(output.as_ref()) else {
            return Ok(None);
        };
        if !expr.dtype().eq_ignore_nullability(&expected) {
            return Ok(None);
        }

        let row_export = Arc::new(RowExport::identity(output, session));
        let mut exec = source.fresh_clone();
        let mut proj_emit = ProjectEmit {
            projection: Arc::new(projection.clone()),
            expr,
            row_export,
        };
        let properties = proj_emit.sync_with_columns(source.reset_scan())?;
        exec.emit = ScanEmit::Project(Box::new(proj_emit));
        exec.cache = properties;
        Ok(Some(exec))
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
