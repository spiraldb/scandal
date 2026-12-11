//! [`ZonemapSortEliminationRule`] and [`ReverseScanRule`]: eliminate `SortExec` (and
//! `SortPreservingMergeExec`) above [`ScandalExec`] whenever file and zone `[min, max]` bounds
//! prove global non-overlapping monotonicity in the requested sort direction (`OrderMode::RowOrdered`)
//! or reverse sort direction (`OrderMode::Reverse`).

use std::any::Any;
use std::cmp::Ordering;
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
use scandal::compile::{EvidenceEvaluator, ZoneStats};
use scandal::format::{FileMetadata, ZoneGrain};
use scandal::kernel::SortDirection;
use scandal::plan::{AggRequest, FieldId, IsSortedDescending};
use scandal::scan::OrderMode;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, EmptyOptions, NumericalAggregateOpts};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;

use crate::exec::ScandalExec;
use crate::expr::DynamicValue;
use crate::provider::{CachedFileMetadata, ScandalFormat};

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

#[derive(Clone, Debug)]
pub(crate) struct ZoneBoundSummary {
    pub(crate) row_count: u64,
    pub(crate) min: Option<DynamicValue>,
    pub(crate) max: Option<DynamicValue>,
    pub(crate) null_count: u64,
    pub(crate) is_exact: bool,
    pub(crate) has_nan: bool,
    /// Whether physical rows inside this zone are proven sorted ascending (`Some(false)`) or
    /// descending (`Some(true)`).
    pub(crate) intra_sorted_desc: Option<bool>,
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

    let Some((zones, page_granular_parquet)) = extract_all_table_zones(
        cached_files,
        lead_col,
        lead_field.is_nullable(),
        is_float,
        declared_dir_opt,
    ) else {
        return Ok(None);
    };

    if zones.is_empty() {
        return Ok(None);
    }

    let all_intra_asc = !is_multi_key && zones.iter().all(|z| z.intra_sorted_desc == Some(false));
    let all_intra_desc = !is_multi_key && zones.iter().all(|z| z.intra_sorted_desc == Some(true));
    let all_constant = !is_multi_key
        && zones.iter().all(|z| {
            z.row_count <= 1
                || z.null_count == z.row_count
                || (z.null_count == 0 && z.min.is_some() && z.min == z.max)
        });

    // Reject single-zone files that carry zero intra-zone sort proof (a 1-zone unsorted table
    // trivially has 0 inter-zone overlaps, so eliminating `SortExec` would be unsound).
    if zones.len() <= 1 && !all_intra_asc && !all_intra_desc && !all_constant {
        return Ok(None);
    }

    // Reject multi-key sort with float primary key if any zone straddles `±0.0`.
    if is_float && is_multi_key {
        for z in &zones {
            if let (Some(DynamicValue::F64(lo)), Some(DynamicValue::F64(hi))) = (&z.min, &z.max)
                && *lo <= 0.0
                && *hi >= 0.0
            {
                return Ok(None);
            }
        }
    }

    let want_opts = primary.options;
    let forward_intra_proven = all_constant
        || (!want_opts.descending && all_intra_asc)
        || (want_opts.descending && all_intra_desc);
    let reverse_intra_proven = all_constant
        || (want_opts.descending && all_intra_asc)
        || (!want_opts.descending && all_intra_desc);

    let chosen_mode: Option<(OrderMode, bool)> = if allow_forward
        && check_zone_sequence(
            &zones,
            false,
            want_opts,
            forward_intra_proven,
            all_intra_asc,
            all_intra_desc,
        ) {
        Some((OrderMode::RowOrdered, !forward_intra_proven))
    } else if allow_reverse
        && check_zone_sequence(
            &zones,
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
    if verify_intra_zone && zones.iter().any(|z| z.row_count > 262_144) {
        return Ok(None);
    }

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

fn check_zone_sequence(
    zones: &[ZoneBoundSummary],
    reverse: bool,
    want_opts: SortOptions,
    allow_boundary_tie: bool,
    all_intra_asc: bool,
    all_intra_desc: bool,
) -> bool {
    // Reject if metadata proves intra-zone order contradicts the emitted row order on non-constant zones.
    let has_non_constant = zones.iter().any(|z| {
        z.row_count > 1 && z.null_count < z.row_count && (z.min.is_none() || z.min != z.max)
    });
    if has_non_constant {
        if !reverse {
            if (want_opts.descending && all_intra_asc) || (!want_opts.descending && all_intra_desc)
            {
                return false;
            }
        } else if (want_opts.descending && all_intra_desc)
            || (!want_opts.descending && all_intra_asc)
        {
            return false;
        }
    }

    let ordered: Vec<&ZoneBoundSummary> = if reverse {
        zones.iter().rev().collect()
    } else {
        zones.iter().collect()
    };

    // Sound null-placement verification:
    // Either `null_count == 0` across every zone, or nulls exist strictly inside all-null zones
    // (`null_count == row_count`) placed contiguously at the front (`nulls_first`) or back (`!nulls_first`).
    let mut seen_value_zone = false;
    let mut seen_trailing_null_zone = false;
    let mut value_zones: Vec<&ZoneBoundSummary> = Vec::with_capacity(ordered.len());

    for z in ordered {
        if z.has_nan {
            return false;
        }
        if z.null_count == z.row_count {
            if want_opts.nulls_first {
                if seen_value_zone {
                    return false;
                }
            } else {
                seen_trailing_null_zone = true;
            }
            continue;
        }
        // Mixed null + non-null inside a single zone cannot guarantee null placement without full sort.
        if z.null_count > 0 || seen_trailing_null_zone {
            return false;
        }
        if !z.is_exact || z.min.is_none() || z.max.is_none() {
            return false;
        }
        seen_value_zone = true;
        value_zones.push(z);
    }

    for z in &value_zones {
        let (Some(lo), Some(hi)) = (&z.min, &z.max) else {
            return false;
        };
        if matches!(lo.partial_cmp_value(hi), None | Some(Ordering::Greater)) {
            return false;
        }
    }

    for pair in value_zones.windows(2) {
        let prev = pair[0];
        let next = pair[1];
        let (Some(prev_min), Some(prev_max), Some(next_min), Some(next_max)) =
            (&prev.min, &prev.max, &next.min, &next.max)
        else {
            return false;
        };
        if !want_opts.descending {
            // Emitting `ASC`: every value in `prev` must be `<` (or `<=` when intra-zone `ASC` is proven)
            // every value in `next`, i.e. `prev.max < next.min` (`<=`).
            match prev_max.partial_cmp_value(next_min) {
                Some(Ordering::Less) => {}
                Some(Ordering::Equal) if allow_boundary_tie => {}
                _ => return false,
            }
        } else {
            // Emitting `DESC`: every value in `prev` must be `>` (or `>=` when intra-zone order is proven)
            // every value in `next`, i.e. `prev.min > next.max` (`>=`).
            match prev_min.partial_cmp_value(next_max) {
                Some(Ordering::Greater) => {}
                Some(Ordering::Equal) if allow_boundary_tie => {}
                _ => return false,
            }
        }
    }

    true
}

/// Every cached file's zones of column `col`, at the finest grain each format keeps, and whether
/// all of them are finer than the format's default scan unit.
pub(crate) fn extract_all_table_zones(
    cached_files: &[CachedFileMetadata],
    col: FieldId,
    is_nullable: bool,
    is_float: bool,
    declared_dir_opt: Option<bool>,
) -> Option<(Vec<ZoneBoundSummary>, bool)> {
    let mut all_zones = Vec::new();
    let mut all_fine = true;
    for item in cached_files {
        let (zones, fine) = ZoneQuestions::ask(
            item.file_metadata()?,
            col,
            ZoneGrain::Finest,
            is_nullable,
            is_float,
            declared_dir_opt,
        )?;
        all_fine &= fine;
        all_zones.extend(zones);
    }
    Some((all_zones, all_fine))
}

/// The per-zone aggregates the zone-order rules ask a file about one column.
struct ZoneQuestions;

impl ZoneQuestions {
    const MIN: usize = 0;
    const MAX: usize = 1;
    const NULLS: usize = 2;
    const NANS: usize = 3;
    const ASCENDING: usize = 4;
    const DESCENDING: usize = 5;

    fn requests(dtype: &DType, col: FieldId) -> Option<Vec<AggRequest>> {
        let sorted = IsSortedOptions { strict: false };
        [
            Min.bind(NumericalAggregateOpts::default()),
            Max.bind(NumericalAggregateOpts::default()),
            NullCount.bind(EmptyOptions),
            NanCount.bind(EmptyOptions),
            IsSorted.bind(sorted.clone()),
            IsSortedDescending.bind(sorted),
        ]
        .into_iter()
        .map(|func| AggRequest::top_field(dtype, col, func).ok())
        .collect()
    }

    /// `file`'s zones of `col` at `grain` as bound summaries, and whether they are fine-grained;
    /// `None` unless every zone is fully described.
    fn ask(
        file: &dyn FileMetadata,
        col: FieldId,
        grain: ZoneGrain,
        is_nullable: bool,
        is_float: bool,
        declared_dir_opt: Option<bool>,
    ) -> Option<(Vec<ZoneBoundSummary>, bool)> {
        let requests = Self::requests(file.dtype(), col)?;
        let answers = file.zone_aggregates(&requests, grain)?;
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        // `ZoneBoundSummary` compares bounds as scalars, so read the bound columns zone by zone;
        // the counts and order flags are read column-wise.
        let mut bounds = |request: usize| -> Option<Vec<Option<Scalar>>> {
            let column = answers.column(request).ok()?;
            (0..column.len())
                .map(|zone| {
                    let value = column.execute_scalar(zone, &mut ctx).ok()?;
                    Some((!value.is_null()).then_some(value))
                })
                .collect()
        };
        let (mins, maxs) = (bounds(Self::MIN)?, bounds(Self::MAX)?);
        let nulls = answers.counts(Self::NULLS, &mut ctx).ok()?;
        let nans = answers.counts(Self::NANS, &mut ctx).ok()?;
        let ascending = answers.flags(Self::ASCENDING, &mut ctx).ok()?;
        let descending = answers.flags(Self::DESCENDING, &mut ctx).ok()?;
        let zones = (0..answers.zone_count())
            .map(|zone| {
                let sorted_desc = if ascending[zone] == Some(true) {
                    Some(false)
                } else if descending[zone] == Some(true) {
                    Some(true)
                } else {
                    None
                };
                let (min, max) = (mins[zone].clone(), maxs[zone].clone());
                let stats = ZoneStats {
                    is_exact: min.is_some() && max.is_some(),
                    min,
                    max,
                    null_count: nulls[zone],
                    nan_count: nans[zone],
                };
                zone_stats_to_summary(
                    &stats,
                    answers.rows[zone],
                    is_nullable,
                    is_float,
                    declared_dir_opt.or(sorted_desc),
                )
            })
            .collect::<Option<Vec<_>>>()?;
        Some((zones, answers.fine))
    }
}

fn zone_stats_to_summary(
    st: &ZoneStats,
    row_count: u64,
    is_nullable: bool,
    is_float: bool,
    intra_sorted_desc: Option<bool>,
) -> Option<ZoneBoundSummary> {
    let null_count = match st.null_count {
        Some(nc) if nc <= row_count => nc,
        None if !is_nullable => 0,
        _ => return None,
    };
    let has_nan = if is_float {
        st.nan_count != Some(0)
    } else {
        false
    };
    if has_nan {
        return None;
    }
    if null_count == row_count {
        return Some(ZoneBoundSummary {
            row_count,
            min: None,
            max: None,
            null_count,
            is_exact: true,
            has_nan: false,
            intra_sorted_desc,
        });
    }
    if !st.is_exact {
        return None;
    }
    let min_dv = DynamicValue::from_scalar(st.min.as_ref()?)?;
    let max_dv = DynamicValue::from_scalar(st.max.as_ref()?)?;
    Some(ZoneBoundSummary {
        row_count,
        min: Some(min_dv),
        max: Some(max_dv),
        null_count,
        is_exact: true,
        has_nan: false,
        intra_sorted_desc,
    })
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
    let Some(zones) = extract_topk_reorderable_zones(
        cached_files,
        col,
        field.is_nullable(),
        field.data_type().is_floating(),
    ) else {
        return true;
    };
    if zones.len() <= 1 {
        // Single-zone table has 0 tail zones to prune; keep multi-partition scan parallelism!
        return false;
    }

    if options.nulls_first {
        let null_bearing = zones.iter().filter(|z| z.null_count > 0).count();
        let non_null = zones.len().saturating_sub(null_bearing);
        if null_bearing > 0 && non_null * 4 >= zones.len() {
            return true;
        }
    } else {
        let all_null = zones
            .iter()
            .filter(|z| z.row_count > 0 && z.null_count == z.row_count)
            .count();
        if all_null < zones.len() && all_null * 4 >= zones.len() {
            return true;
        }
    }

    let mut value_zones: Vec<(&DynamicValue, &DynamicValue)> = zones
        .iter()
        .filter_map(|z| match (&z.min, &z.max) {
            (Some(lo), Some(hi)) => Some((lo, hi)),
            _ => None,
        })
        .collect();
    if value_zones.len() <= 1 {
        return false;
    }

    if options.descending {
        value_zones.sort_by(|a, b| b.1.partial_cmp_value(a.1).unwrap_or(Ordering::Equal));
        let pivot_min = match value_zones.get(1) {
            Some(second)
                if second.0.partial_cmp_value(value_zones[0].0) == Some(Ordering::Greater) =>
            {
                second.0
            }
            _ => value_zones[0].0,
        };
        let prunable = value_zones
            .iter()
            .filter(|(_, hi)| hi.partial_cmp_value(pivot_min) == Some(Ordering::Less))
            .count();
        prunable > 0 && prunable * 4 >= value_zones.len()
    } else {
        value_zones.sort_by(|a, b| a.0.partial_cmp_value(b.0).unwrap_or(Ordering::Equal));
        let pivot_max = match value_zones.get(1) {
            Some(second)
                if second.1.partial_cmp_value(value_zones[0].1) == Some(Ordering::Less) =>
            {
                second.1
            }
            _ => value_zones[0].1,
        };
        let prunable = value_zones
            .iter()
            .filter(|(lo, _)| lo.partial_cmp_value(pivot_max) == Some(Ordering::Greater))
            .count();
        prunable > 0 && prunable * 4 >= value_zones.len()
    }
}

/// Every cached file's zones of column `col` at the grain `ScandalExec` reorders for top-k.
fn extract_topk_reorderable_zones(
    cached_files: &[CachedFileMetadata],
    col: FieldId,
    is_nullable: bool,
    is_float: bool,
) -> Option<Vec<ZoneBoundSummary>> {
    let mut all_zones = Vec::new();
    for item in cached_files {
        let (zones, _) = ZoneQuestions::ask(
            item.file_metadata()?,
            col,
            ZoneGrain::Reorderable,
            is_nullable,
            is_float,
            None,
        )?;
        all_zones.extend(zones);
    }
    Some(all_zones)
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
