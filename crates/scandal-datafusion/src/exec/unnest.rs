//! Fused `Emit::Unnest` (`ScanEmit::Unnest`) executed directly inside [`ScandalExec`].

use std::fmt;
use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{DynamicFilterTracking, PhysicalExprRef};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{Emit, FieldOrdinal, FieldPath, UnnestNullHandling, UnnestSpec};
use vortex_array::dtype::DType;
use vortex_expr::{Expression, and_collect};

use super::{ScanEmit, ScandalExec, SharedScanState};
use crate::convert::ExpressionConverter;
use crate::expr::{
    PushedPredicate, dynamic_conjuncts, extract_open_time_dynamic_pruning, is_infallible,
};
use crate::provider::vortex_to_df_err;
use crate::rules::unnest::{UnnestInput, UnnestSource};

/// State carried by [`ScanEmit::Unnest`] inside [`ScandalExec`].
#[derive(Clone, Debug)]
pub struct UnnestEmit {
    pub(crate) list_path: FieldPath,
    pub(crate) null_handling: UnnestNullHandling,
    pub(crate) element_filter_exprs: Vec<Expression>,
    pub(crate) post_filter_exprs: Vec<Expression>,
    pub(crate) scan_projection: Expression,
    pub(crate) output_col_to_parent_table_expr: Vec<Option<PhysicalExprRef>>,
}

impl UnnestEmit {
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

    /// Plain parent table column ordinal for `output_slot`, if that output slot projects one.
    #[must_use]
    pub fn parent_table_column(&self, output_slot: usize) -> Option<usize> {
        self.output_col_to_parent_table_expr
            .get(output_slot)?
            .as_ref()?
            .downcast_ref::<Column>()
            .map(Column::index)
    }

    pub(super) fn compile_request(
        &self,
        scan: &ScandalExec,
        dtype: &DType,
        preds: &[PushedPredicate],
    ) -> DFResult<ScanRequest> {
        // Fusion may absorb an inner FilterExec. Every parent term must hold
        // before expanding the list, including live dynamic predicates.
        let bound_parent_filter =
            PushedPredicate::bind_conjunction(preds, dtype).map_err(vortex_to_df_err)?;
        Ok(ScanRequest::new_with_session(
            bound_parent_filter,
            self.bind(dtype)?,
            scan.vortex_session(),
        ))
    }

    /// Bind element and post filters in their respective domains.
    pub fn bind(&self, dtype: &DType) -> DFResult<Emit> {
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

        Ok(Emit::unnest(spec))
    }

    pub(super) fn fmt_as(&self, scan: &ScandalExec, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalExec: emit=unnest(list_path={}, null_handling={}), format={}, elem_filters={}, post_filters={}, partitions={}",
            self.list_path,
            null_handling_label(self.null_handling),
            scan.format_names(),
            self.element_filter_exprs.len(),
            self.post_filter_exprs.len(),
            scan.output_partitions(),
        )?;
        if !scan.pushed_predicates().is_empty() {
            write!(f, ", parent_filters={}", scan.pushed_predicates().len())?;
        }
        if !scan.dynamic_filters().is_empty() {
            write!(f, ", dynamic_filters={}", scan.dynamic_filters().len())?;
        }
        Ok(())
    }
}

const fn null_handling_label(nh: UnnestNullHandling) -> &'static str {
    match nh {
        UnnestNullHandling::Drop => "Drop",
        UnnestNullHandling::PreserveNulls => "PreserveNulls",
        UnnestNullHandling::PreserveNullsAndEmpty => "PreserveNullsAndEmpty",
    }
}

impl UnnestSource for ScandalExec {
    fn unnest_input(&self) -> Option<UnnestInput<'_>> {
        if self.has_inexact_pushed_filter()
            || self.limit().is_some()
            || self.zone_sort_order().is_some()
        {
            return None;
        }
        Some(UnnestInput {
            schema: self.table_schema(),
            session: self.vortex_session(),
            projection: self.table_slot_projection()?,
            predicates: self.pushed_predicates(),
            dynamic: self.dynamic_filters(),
        })
    }

    fn with_unnest(
        &self,
        properties: PlanProperties,
        parents: Vec<PushedPredicate>,
        dynamic: Vec<PhysicalExprRef>,
        output: UnnestEmit,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let mut next = self.clone_with_table_filters(parents, dynamic);
        next.output_partitions = properties.partitioning.partition_count();
        next.cache = Arc::new(properties);
        next.emit = ScanEmit::Unnest(Box::new(output));
        Ok(Some(Arc::new(next)))
    }
}

impl ScandalExec {
    pub(super) fn init_unnest_state(
        &self,
        unnest: &UnnestEmit,
        task: &TaskContext,
    ) -> DFResult<SharedScanState> {
        let open_dyn = extract_open_time_dynamic_pruning(self.dynamic_filters());
        let opened = self.open_plan_for_custom_request(
            task,
            &[],
            &[],
            self.output_partitions,
            &open_dyn,
            |dt, preds| unnest.compile_request(self, dt, preds),
        )?;
        Ok(SharedScanState::new(
            Arc::new(opened.builder.start()),
            opened.io,
        ))
    }

    pub(super) fn handle_unnest_pushdown(
        &self,
        unnest: &UnnestEmit,
        child_pushdown_result: ChildPushdownResult,
    ) -> DFResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if child_pushdown_result.parent_filters.is_empty() {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        let table_schema = self.table_schema().as_ref();
        let converter = ExpressionConverter::new(self.vortex_session().clone());
        let mut new_parent_preds = self.pushed_predicates.clone();
        let mut new_dynamic: Vec<PhysicalExprRef> =
            self.dynamic_filters.iter().map(Arc::clone).collect();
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
                    if let Some(col) = n.downcast_ref::<Column>() {
                        if let Some(Some(parent_expr)) =
                            unnest.output_col_to_parent_table_expr.get(col.index())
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

            let dynamic = DynamicFilterTracking::classify(&remapped).contains_dynamic_filter();
            let terms = if dynamic {
                datafusion::physical_expr::split_conjunction(&remapped)
            } else {
                vec![&remapped]
            };
            let mut status = PushedDown::No;
            for term in terms {
                if DynamicFilterTracking::classify(term).contains_dynamic_filter() {
                    new_dynamic.extend(dynamic_conjuncts(term).cloned());
                } else if let Some(expr) = converter.try_convert(term, table_schema)?
                    && is_infallible(&expr)
                {
                    let cols = collect_columns(term)
                        .into_iter()
                        .map(|c| FieldOrdinal(c.index()))
                        .collect();
                    let pred = PushedPredicate::new(expr, cols);
                    if !new_parent_preds.contains(&pred) {
                        new_parent_preds.push(pred);
                    }
                    if !dynamic {
                        status = PushedDown::Yes;
                    }
                } else {
                    continue;
                }
                updated = true;
            }
            statuses.push(status);
        }

        if !updated {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                statuses,
            ));
        }

        let mut next = self.fresh_clone();
        next.pushed_predicates = new_parent_preds;
        next.dynamic_filters = new_dynamic;
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(statuses)
                .with_updated_node(Arc::new(next) as Arc<dyn ExecutionPlan>),
        )
    }
}
