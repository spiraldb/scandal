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
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use scandal::format::ZoneGrain;
use scandal::kernel::SortDirection;
use scandal::plan::FieldId;
use scandal::scan::OrderMode;

use super::zone_order::TableZones;
use crate::exec::ScandalExec;
use crate::provider::ScandalFormat;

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

#[derive(Clone)]
enum ChainStep {
    Projection(Arc<ProjectionExec>),
    Filter(Arc<FilterExec>),
    PassthroughUnary(Arc<dyn ExecutionPlan>),
}

fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

fn downcast_arc<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<T>> {
    if (plan.as_ref() as &dyn Any).is::<T>() {
        let any_arc: Arc<dyn Any + Send + Sync> = Arc::clone(plan) as Arc<dyn Any + Send + Sync>;
        Arc::downcast::<T>(any_arc).ok()
    } else {
        None
    }
}

fn peel_transparent(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    while matches!(cur.name(), "CooperativeExec" | "BufferExec") && cur.children().len() == 1 {
        let next = Arc::clone(cur.children()[0]);
        cur = next;
    }
    cur
}

fn combine_fetch(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn try_eliminate_sort(
    node: &Arc<dyn ExecutionPlan>,
    allow_forward: bool,
    allow_reverse: bool,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let (outer_proj_opt, sort_arc, eff_fetch) =
        if let Some(spm) = downcast_plan::<SortPreservingMergeExec>(node) {
            let mid = peel_transparent(spm.input());
            if let Some(sort) = downcast_arc::<SortExec>(&mid) {
                let f = combine_fetch(spm.fetch(), sort.fetch());
                (None, sort, f)
            } else if let Some(proj) = downcast_arc::<ProjectionExec>(&mid) {
                let inner = peel_transparent(proj.input());
                let Some(sort) = downcast_arc::<SortExec>(&inner) else {
                    return Ok(None);
                };
                let f = combine_fetch(spm.fetch(), sort.fetch());
                (Some(proj), sort, f)
            } else {
                return Ok(None);
            }
        } else if let Some(sort) = downcast_arc::<SortExec>(node) {
            // Multiple partitions without an enclosing `SortPreservingMergeExec` cannot collapse to 1
            // partition when `preserve_partitioning` is required.
            if sort.preserve_partitioning()
                && sort.input().properties().partitioning.partition_count() > 1
            {
                return Ok(None);
            }
            let f = sort.fetch();
            (None, sort, f)
        } else {
            return Ok(None);
        };
    let sort_exec = sort_arc.as_ref();

    let Some((scandal, steps, has_residual_filter)) = extract_chain_to_scandal(sort_exec.input())
    else {
        return Ok(None);
    };

    if scandal.order_mode() != OrderMode::Unordered
        || scandal.is_lazy_files()
        || scandal.has_deletes()
        || scandal.limit().is_some()
        || !matches!(
            scandal.format(),
            ScandalFormat::Vortex | ScandalFormat::Parquet
        )
    {
        return Ok(None);
    }

    let Some(cached_files) = scandal.cached_metadata() else {
        return Ok(None);
    };
    if cached_files.is_empty() || cached_files.len() != scandal.storage().num_files() {
        return Ok(None);
    }

    // Remap every `PhysicalSortExpr` in `sort_exec.expr()` through intermediate `ProjectionExec`s
    // down to `ScandalExec`'s projected schema slots.
    let Some(scan_ordering) = remap_sort_ordering_to_scandal(sort_exec.expr(), &steps, &scandal)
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
    let is_float = lead_field.data_type().is_floating();
    let is_multi_key = scan_ordering.len() > 1;

    let declared_dir_opt: Option<bool> = scandal
        .config()
        .sort_order
        .first()
        .filter(|(name, _)| name == lead_field.name())
        .map(|(_, ord)| ord.direction == SortDirection::Descending);

    let Some(table) = TableZones::read(
        cached_files,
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
    let order = table.order(declared_dir_opt);

    let all_intra_asc = !is_multi_key && order.all_ascending;
    let all_intra_desc = !is_multi_key && order.all_descending;
    let all_constant = !is_multi_key && order.all_constant;

    // Reject single-zone files that carry zero intra-zone sort proof (a 1-zone unsorted table
    // trivially has 0 inter-zone overlaps, so eliminating `SortExec` would be unsound).
    if zone_count <= 1 && !all_intra_asc && !all_intra_desc && !all_constant {
        return Ok(None);
    }

    // Reject multi-key sort with float primary key if any zone straddles `±0.0`.
    if is_float && is_multi_key && order.straddles_zero {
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

    // Guard single-batch intra-zone sort memory: if any unsorted zone exceeds 256K rows,
    // keep DataFusion's spillable `SortExec` instead of sorting an unbounded batch in RAM.
    if verify_intra_zone && order.max_rows > 262_144 {
        return Ok(None);
    }
    let page_granular_parquet = table.fine();

    let can_push_limit_to_scan = eff_fetch.is_some()
        && !verify_intra_zone
        && !has_residual_filter
        && !scandal.has_inexact_pushed_filter()
        && scandal.dynamic_filters().is_empty();
    let scan_limit = if can_push_limit_to_scan {
        eff_fetch
    } else {
        None
    };

    let ordered_scandal: Arc<dyn ExecutionPlan> = Arc::new(scandal.clone_with_ordered_scan(
        order_mode,
        lead_col,
        page_granular_parquet,
        verify_intra_zone,
        scan_ordering,
        scan_limit,
    ));

    let mut cur = rebuild_chain_above_scandal(ordered_scandal, &steps)?;
    if let Some(outer_proj) = outer_proj_opt {
        cur = Arc::new(ProjectionExec::try_new(outer_proj.expr().to_vec(), cur)?);
    }
    if let Some(k) = eff_fetch
        && !can_push_limit_to_scan
    {
        cur = Arc::new(GlobalLimitExec::new(cur, 0, Some(k)));
    }
    Ok(Some(cur))
}

fn extract_chain_to_scandal(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, Vec<ChainStep>, bool)> {
    let mut cur = Arc::clone(plan);
    let mut steps_top_down = Vec::new();
    let mut has_residual_filter = false;

    loop {
        cur = peel_transparent(&cur);
        if let Some(scandal) = downcast_arc::<ScandalExec>(&cur) {
            steps_top_down.reverse();
            return Some((scandal, steps_top_down, has_residual_filter));
        }
        if let Some(proj) = downcast_arc::<ProjectionExec>(&cur) {
            let input = Arc::clone(proj.input());
            steps_top_down.push(ChainStep::Projection(proj));
            cur = input;
            continue;
        }
        if let Some(filter) = downcast_arc::<FilterExec>(&cur) {
            has_residual_filter = true;
            let input = Arc::clone(filter.input());
            steps_top_down.push(ChainStep::Filter(filter));
            cur = input;
            continue;
        }
        if cur.name() == "CoalesceBatchesExec" && cur.children().len() == 1 {
            let next = Arc::clone(cur.children()[0]);
            steps_top_down.push(ChainStep::PassthroughUnary(cur));
            cur = next;
            continue;
        }
        if downcast_plan::<CoalescePartitionsExec>(&cur).is_some() && cur.children().len() == 1 {
            let next = Arc::clone(cur.children()[0]);
            cur = next;
            continue;
        }
        if let Some(rep) = downcast_plan::<RepartitionExec>(&cur) {
            if matches!(rep.partitioning(), Partitioning::Hash(_, _)) {
                return None;
            }
            cur = Arc::clone(rep.input());
            continue;
        }
        return None;
    }
}

fn remap_sort_ordering_to_scandal(
    ordering: &LexOrdering,
    steps_bottom_up: &[ChainStep],
    scandal: &ScandalExec,
) -> Option<LexOrdering> {
    let mut exprs = Vec::with_capacity(ordering.len());
    for sort_expr in ordering.iter() {
        let top_col = (sort_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
        let mut col_idx = top_col.index();
        for step in steps_bottom_up.iter().rev() {
            match step {
                ChainStep::Projection(proj) => {
                    let pe = proj.expr().get(col_idx)?;
                    let inner_col = (pe.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
                    col_idx = inner_col.index();
                }
                ChainStep::Filter(filt) => {
                    if let Some(p) = filt.projection() {
                        col_idx = *p.get(col_idx)?;
                    }
                }
                ChainStep::PassthroughUnary(_) => {}
            }
        }
        let scan_schema = scandal.schema();
        let field = scan_schema.fields().get(col_idx)?;
        exprs.push(PhysicalSortExpr {
            expr: Arc::new(Column::new(field.name(), col_idx)) as Arc<dyn PhysicalExpr>,
            options: sort_expr.options,
        });
    }
    LexOrdering::new(exprs)
}

fn rebuild_chain_above_scandal(
    mut cur: Arc<dyn ExecutionPlan>,
    steps_bottom_up: &[ChainStep],
) -> DFResult<Arc<dyn ExecutionPlan>> {
    for step in steps_bottom_up {
        cur = match step {
            ChainStep::Projection(proj) => {
                Arc::new(ProjectionExec::try_new(proj.expr().to_vec(), cur)?)
            }
            ChainStep::Filter(filter) => Arc::clone(filter).replace_children(
                vec![cur],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?,
            ChainStep::PassthroughUnary(unary) => Arc::clone(unary).replace_children(
                vec![cur],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?,
        };
    }
    Ok(cur)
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
/// When file metadata is not cached (e.g. `ScandalFormat::Mixed`), returns `true`. When cached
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
    let Some(cached_files) = scandal.cached_metadata() else {
        return true;
    };
    if cached_files.is_empty() || cached_files.len() != scandal.storage().num_files() {
        return true;
    }
    let Some(field) = scandal.table_schema().fields().get(col.0) else {
        return false;
    };
    TableZones::read(
        cached_files,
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
