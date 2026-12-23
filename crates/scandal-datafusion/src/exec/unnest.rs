//! Fused `Emit::Unnest` (`ScanEmit::Unnest`) executed directly inside [`ScandalExec`].

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, EquivalenceProperties, Partitioning, PhysicalExprRef,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{Emit, FieldOrdinal, FieldPath, UnnestNullHandling, UnnestSpec};
use vortex_array::dtype::DType;
use vortex_expr::{Expression, and_collect};

use super::{ScanEmit, ScandalExec, SharedScanState, reconcile_column_array};
use crate::convert::ExpressionConverter;
use crate::expr::{
    PushedPredicate, dynamic_conjuncts, extract_open_time_dynamic_pruning, is_infallible,
};
use crate::provider::vortex_to_df_err;
use crate::rules::unnest::PostUnnestTransform;

/// State carried by [`ScanEmit::Unnest`] inside [`ScandalExec`].
#[derive(Clone, Debug)]
pub struct UnnestEmit {
    pub(crate) list_path: FieldPath,
    pub(crate) null_handling: UnnestNullHandling,
    pub(crate) element_filter_exprs: Vec<Expression>,
    pub(crate) post_filter_exprs: Vec<Expression>,
    pub(crate) scan_projection: Expression,
    pub(crate) post_transform: Option<PostUnnestTransform>,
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
            scan.vortex_session(),
        ))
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

impl ScandalExec {
    /// Builds a `ScanEmit::Unnest` [`ScandalExec`] over `self`'s table and storage.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn with_unnest(
        &self,
        eq_properties: EquivalenceProperties,
        out_partitions: usize,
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
        let mut next = self.clone_with_table_filters(parent_predicates, dynamic_parent_filters);
        next.output_partitions = partitions;
        next.cache = Arc::new(
            PlanProperties::new(
                eq_properties,
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        next.emit = ScanEmit::Unnest(Box::new(UnnestEmit {
            list_path,
            null_handling,
            element_filter_exprs,
            post_filter_exprs,
            scan_projection,
            post_transform,
            output_col_to_parent_table_expr,
        }));
        next
    }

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
                    if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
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

        let mut next = self.fresh_clone();
        next.pushed_predicates = new_parent_preds;
        next.dynamic_filters = new_dynamic;
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(statuses)
                .with_updated_node(Arc::new(next) as Arc<dyn ExecutionPlan>),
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
            "Unnest column count mismatch: batch has {}, target schema has {}",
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

pub(super) fn finalize_unnest_record_batch(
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
