//! [`ZonemapSortEliminationRule`] and [`ReverseScanRule`]: eliminate `SortExec` (and
//! `SortPreservingMergeExec`) above [`ScandalExec`] whenever file and zone `[min, max]` bounds
//! prove global non-overlapping monotonicity in the requested sort direction (`OrderMode::RowOrdered`)
//! or reverse sort direction (`OrderMode::Reverse`).

use std::any::Any;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_ord::cmp::{gt_eq as arrow_gt_eq, lt_eq as arrow_lt_eq};
use arrow_ord::sort::{SortColumn, lexsort_to_indices};
use arrow_schema::{DataType, SortOptions};
use arrow_select::take::take_record_batch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use scandal::format::ZoneGrain;
use scandal::kernel::SortDirection;
use scandal::plan::FieldId;
use scandal::scan::OrderMode;

use super::sorted_input::SortedInput;
use super::zone_order::TableZones;
use crate::exec::ScandalExec;

/// Eliminates `SortExec` (and `SortPreservingMergeExec`) above [`ScandalExec`] when file/zone
/// `[min, max]` bounds are globally monotonic and non-overlapping, rewriting [`ScandalExec`] to
/// [`OrderMode::RowOrdered`] (matching direction) or [`OrderMode::Reverse`] (opposite direction).
#[derive(Debug, Clone)]
pub struct ZonemapSortEliminationRule {
    allow_reverse: bool,
}

impl Default for ZonemapSortEliminationRule {
    fn default() -> Self {
        Self::new()
    }
}

impl ZonemapSortEliminationRule {
    /// Creates a new [`ZonemapSortEliminationRule`] supporting both forward (`OrderMode::RowOrdered`)
    /// and reverse (`OrderMode::Reverse`) sort elimination.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            allow_reverse: true,
        }
    }

    /// Controls whether reverse-direction scans (`DESC` over `ASC` zones or `ASC` over `DESC` zones)
    /// are also rewritten by this rule (`true` by default).
    #[must_use]
    pub const fn with_allow_reverse(mut self, allow_reverse: bool) -> Self {
        self.allow_reverse = allow_reverse;
        self
    }
}

impl PhysicalOptimizerRule for ZonemapSortEliminationRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let allow_rev = self.allow_reverse;
        let transformed = plan.transform_down(|node| {
            if let Some(rewritten) = try_eliminate_sort(&node, true, allow_rev)? {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_zonemap_sort_elimination"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Dedicated reverse-direction physical optimizer rule rewriting `SortExec(DESC)` over
/// ascending-monotonic zones (or `SortExec(ASC)` over descending-monotonic zones) onto
/// [`ScandalExec`] with [`OrderMode::Reverse`].
#[derive(Debug, Default, Clone)]
pub struct ReverseScanRule;

impl ReverseScanRule {
    /// Creates a new [`ReverseScanRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for ReverseScanRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_down(|node| {
            if let Some(rewritten) = try_eliminate_sort(&node, false, true)? {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_reverse_scan"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn try_eliminate_sort(
    node: &Arc<dyn ExecutionPlan>,
    allow_forward: bool,
    allow_reverse: bool,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(input) = SortedInput::recognize(node) else {
        return Ok(None);
    };
    let sort_exec = input.sort;
    let scandal = input.scan;
    let eff_fetch = input.fetch;

    if scandal.order_mode() != OrderMode::Unordered
        || scandal.is_lazy_files()
        || scandal.has_deletes()
    {
        return Ok(None);
    }

    // Remap every `PhysicalSortExpr` in `sort_exec.expr()` through intermediate `ProjectionExec`s
    // down to `ScandalExec`'s projected schema slots.
    let Some(scan_ordering) =
        remap_sort_ordering_to_scandal(sort_exec.expr(), &input.steps, scandal)
    else {
        return Ok(None);
    };

    let primary = scan_ordering.first();
    let Some(lead_scan_col) = (primary.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
        return Ok(None);
    };
    let Some(&lead_tbl_idx) = scandal.projection().get(lead_scan_col.index()) else {
        return Ok(None);
    };
    let Some(lead_field) = scandal.table_schema().fields().get(lead_tbl_idx) else {
        return Ok(None);
    };
    if !supports_ordered_zonemap_type(lead_field.data_type()) {
        return Ok(None);
    }
    let lead_col = FieldId(lead_tbl_idx);
    if !scandal.has_physical_column(lead_col) {
        return Ok(None);
    }
    let is_float = lead_field.data_type().is_floating();
    let is_multi_key = scan_ordering.len() > 1;

    let declared_dir_opt: Option<bool> = scandal
        .config()
        .sort_order
        .first()
        .filter(|(name, _)| name == lead_field.name())
        .map(|(_, ord)| ord.direction == SortDirection::Descending);

    let Some(table) = TableZones::read(
        scandal.table().plan(),
        lead_col,
        ZoneGrain::Finest,
        lead_field.is_nullable(),
        is_float,
    ) else {
        return Ok(None);
    };
    let zone_count = table.zone_count();
    if zone_count == 0 {
        return Ok(None);
    }
    let mut order = table.order(declared_dir_opt);
    // A declaration of numeric order alone need not distinguish signed
    // zeros. Vortex IsSorted uses total order and can still prove this.
    if order.straddles_zero && declared_dir_opt.is_some() {
        order = table.order(None);
    }

    let all_intra_asc = !is_multi_key && order.all_ascending;
    let all_intra_desc = !is_multi_key && order.all_descending;
    let all_constant = !is_multi_key && order.all_constant;

    // Reject single-zone files that carry zero intra-zone sort proof (a 1-zone unsorted table
    // trivially has 0 inter-zone overlaps, so eliminating `SortExec` would be unsound).
    if zone_count <= 1 && !all_intra_asc && !all_intra_desc && !all_constant {
        return Ok(None);
    }

    // Bounds and sortedness use numeric comparisons. Arrow also orders
    // signed zero, even for a single key and a numerically constant zone.
    if order.zero_endpoint {
        return Ok(None);
    }

    let want_opts = primary.options;
    let forward_intra_proven = all_constant
        || (!want_opts.descending && all_intra_asc)
        || (want_opts.descending && all_intra_desc);
    let reverse_intra_proven = all_constant
        || (want_opts.descending && all_intra_asc)
        || (!want_opts.descending && all_intra_desc);

    let chosen_mode: Option<(OrderMode, bool)> = if allow_forward
        && order.check_sequence(
            false,
            want_opts,
            forward_intra_proven,
            all_intra_asc,
            all_intra_desc,
        ) {
        Some((OrderMode::RowOrdered, !forward_intra_proven))
    } else if allow_reverse
        && order.check_sequence(
            true,
            want_opts,
            reverse_intra_proven,
            all_intra_asc,
            all_intra_desc,
        )
    {
        Some((OrderMode::Reverse, !reverse_intra_proven))
    } else {
        None
    };

    let Some((order_mode, verify_intra_zone)) = chosen_mode else {
        return Ok(None);
    };

    if verify_intra_zone && !can_buffer_zone(scandal, order.max_rows) {
        return Ok(None);
    }

    let scan_limit = eff_fetch.filter(|_| !input.steps.iter().any(|step| step.is::<FilterExec>()));
    let ordered_scandal = scandal.clone_with_ordered_scan(
        order_mode,
        lead_col,
        table.fine(),
        verify_intra_zone.then(|| table.segment_rows()),
        scan_ordering,
        scan_limit,
    );
    // Drop the engine's limit only if the scan actually accepted it.
    let remaining_limit = eff_fetch.filter(|&k| ordered_scandal.limit() != Some(k));
    let mut cur: Arc<dyn ExecutionPlan> = Arc::new(ordered_scandal);
    for step in &input.steps {
        cur = Arc::clone(step).replace_children(
            vec![cur],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
    }
    cur = input.project(cur)?;
    if let Some(k) = remaining_limit {
        cur = Arc::new(GlobalLimitExec::new(cur, 0, Some(k)));
    }
    Ok(Some(cur))
}

/// Leave large sorts to DataFusion's spillable operator. The estimate
/// allows for input, output and selection indices. Variable-width fields
/// lack a resident size bound, so a finite grant cannot justify that choice.
fn can_buffer_zone(scan: &ScandalExec, rows: u64) -> bool {
    if rows > 262_144 {
        return false;
    }
    let budget = scan
        .config()
        .runtime
        .as_ref()
        .map(|rt| rt.budget().capacity_bytes())
        .or(scan.config().segment_budget_bytes);
    let mut width = size_of::<usize>() + size_of::<u32>();
    for field in scan.schema().fields() {
        let bytes = match field.data_type().primitive_width() {
            Some(n) => n,
            None if budget.is_some() => return false,
            // Without a configured cap use a page per value as a planning
            // estimate. This is not an upper bound on a variable-width value.
            None => 4096,
        };
        width = width.saturating_add(bytes.saturating_add(1).saturating_mul(2));
    }
    usize::try_from(rows).is_ok_and(|rows| width.saturating_mul(rows) <= budget.unwrap_or(64 << 20))
}

fn remap_sort_ordering_to_scandal(
    ordering: &LexOrdering,
    steps_bottom_up: &[&Arc<dyn ExecutionPlan>],
    scandal: &ScandalExec,
) -> Option<LexOrdering> {
    let mut exprs = Vec::with_capacity(ordering.len());
    for sort_expr in ordering.iter() {
        let top_col = (sort_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
        let mut col_idx = top_col.index();
        for step in steps_bottom_up.iter().rev() {
            if let Some(proj) = step.downcast_ref::<ProjectionExec>() {
                let pe = proj.expr().get(col_idx)?;
                let inner_col = (pe.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
                col_idx = inner_col.index();
            } else if let Some(filter) = step.downcast_ref::<FilterExec>()
                && let Some(projection) = filter.projection()
            {
                col_idx = *projection.get(col_idx)?;
            }
        }
        let scan_schema = scandal.schema();
        let field = scan_schema.fields().get(col_idx)?;
        if field.data_type().is_nested() && scandal.nested_field_masks().is_some() {
            // A previous projection may have discarded siblings used in
            // the whole-value comparison.
            return None;
        }
        exprs.push(PhysicalSortExpr {
            expr: Arc::new(Column::new(field.name(), col_idx)) as Arc<dyn PhysicalExpr>,
            options: sort_expr.options,
        });
    }
    LexOrdering::new(exprs)
}

fn supports_ordered_zonemap_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

/// Returns `true` when best-first Top-K zone reordering (`zone_sort_order`) can prune enough
/// non-overlapping tail zones to justify collapsing (or ordering) a [`ScandalExec`].
///
/// When the table's nodes cannot describe its zones, returns `true`. When cached
/// zone statistics exist, checks whether sorting zones best-first yields non-trivial Top-K
/// dynamic-filter pruning:
/// - Under `NULLS FIRST`, if at least one zone may contain NULLs while >= 25% of zones are
///   strictly non-null, or
/// - Among zones with known `[min, max]`, once ordered by best candidate bound (`min` ASC or
///   `max` DESC), if the worst bound (`max` for ASC, `min` for DESC) of the best zone (or 2nd-best
///   zone) strictly dominates the best candidate bound of at least 25% (and >= 1) of zones!
#[must_use]
pub(crate) fn has_beneficial_topk_zone_separation(
    scandal: &ScandalExec,
    col: FieldId,
    options: SortOptions,
) -> bool {
    if !scandal.has_physical_column(col) {
        return false;
    }
    let Some(field) = scandal.table_schema().fields().get(col.0) else {
        return false;
    };
    TableZones::read(
        scandal.table().plan(),
        col,
        ZoneGrain::Reorderable,
        field.is_nullable(),
        field.data_type().is_floating(),
    )
    .is_none_or(|table| table.topk_separation(options))
}

/// Verifies (in an allocation-free SIMD pass on single-column keys) that `batch` is already
/// ordered according to `ordering`, falling back to a zone-local `lexsort_to_indices` only if an
/// intra-zone out-of-order pair exists when file metadata lacked an explicit intra-zone `IsSorted` flag.
pub(crate) fn ensure_batch_sorted(
    batch: RecordBatch,
    ordering: &LexOrdering,
) -> DFResult<RecordBatch> {
    let n = batch.num_rows();
    if n <= 1 {
        return Ok(batch);
    }

    if ordering.len() == 1 {
        let se = ordering.first();
        let val = se.expr.evaluate(&batch)?.into_array(n)?;
        if is_single_array_sorted(val.as_ref(), se.options) {
            return Ok(batch);
        }
    }

    let mut sort_cols = Vec::with_capacity(ordering.len());
    for se in ordering.iter() {
        let values = se.expr.evaluate(&batch)?.into_array(n)?;
        sort_cols.push(SortColumn {
            values,
            options: Some(se.options),
        });
    }
    let indices = lexsort_to_indices(&sort_cols, None)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    let already_identity = indices.null_count() == 0
        && indices
            .values()
            .iter()
            .enumerate()
            .all(|(i, &idx)| usize::try_from(idx).ok() == Some(i));
    if already_identity {
        return Ok(batch);
    }
    take_record_batch(&batch, &indices).map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

fn is_single_array_sorted(arr: &dyn Array, opts: SortOptions) -> bool {
    let n = arr.len();
    if n <= 1 {
        return true;
    }
    if arr.null_count() == 0 {
        let lhs = arr.slice(0, n - 1);
        let rhs = arr.slice(1, n - 1);
        let ok_res = if opts.descending {
            arrow_gt_eq(&lhs, &rhs)
        } else {
            arrow_lt_eq(&lhs, &rhs)
        };
        if let Ok(mask) = ok_res {
            return mask.null_count() == 0 && mask.true_count() == n - 1;
        }
    }
    false
}
