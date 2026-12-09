// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Top-K best-first file/zone scheduling and late materialization for Scan v3
//! (`VortexTopKOptimizeRule` + `VortexLateMaterializeExec`).

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use crate::provider::object_identity_from_meta;
use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_array::RecordBatch;
use arrow_array::UInt32Array;
use arrow_array::UInt64Array;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use arrow_schema::SchemaRef;
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::arrow::compute::concat_batches;
use datafusion_common::arrow::compute::take;
use datafusion_common::config::ConfigOptions;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::Transformed;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file::FileSource as _;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::SendableRecordBatchStream;
use datafusion_execution::TaskContext;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::projection::ProjectionExpr;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::DisplayAs;
use datafusion_physical_plan::DisplayFormatType;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::Partitioning;
use datafusion_physical_plan::PlanProperties;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::execution_plan::Boundedness;
use datafusion_physical_plan::execution_plan::EmissionType;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::TryStreamExt;
use futures::stream;
use object_store::path::Path as ObjectPath;
use scandal_vortex::VortexQueryPlan;
use vortex::buffer::Buffer;
use vortex::scan::selection::Selection;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::utils::aliases::hash_map::HashMap;
use vortex_arrow::ArrowSessionExt;

use super::extract_v3_vortex_source;
use super::open_vortex_file_for_opt;
use super::resolve_store_and_caches;
use vortex_datafusion::_scan_engine::calculate_physical_schema;
use vortex_datafusion::_scan_engine::shared_segment_source;
use vortex_datafusion::_scan_engine::to_record_batch;
use vortex_datafusion::VortexAccessPlan;
use vortex_datafusion::row_index;

use super::file_id::file_id_expr;
use super::scan_v3::ScanV3Request;
use super::scan_v3::open_v3_stream;
use super::source::ScandalVortexSource;
use super::source::shared_scan_v3_file_io;
use super::source::shared_scan_v3_state;

/// Default maximum `LIMIT K` row count for late-materialized Top-K rewriting.
///
/// Unlike Parquet's row-group-bound ~50-row heuristic, Vortex's sparse `Selection::IncludeByIndex`
/// chunk-skipping probe remains faster than decoding wide payload columns well past 1,024 rows.
pub const DEFAULT_LATE_MATERIALIZE_MAX_ROWS: usize = 1024;

/// Physical optimizer rule combining two Scan v3 Top-K optimizations:
///
/// 1. **Best-First File & Zone Scheduling**: reorders `FileScanConfig.file_groups` by file
///    statistics (`min` for `ASC`, `max` for `DESC`) and attaches [`PriorityOrder`] onto
///    [`ScandalVortexSource`] so intra-file zones also execute best-first and converge the Top-K dynamic
///    filter in the first 1–2 files/zones.
/// 2. **Late-Materialized Top-K**: when `SortExec(fetch=K)` carries deferred payload columns
///    (e.g. `SELECT * ... ORDER BY EventTime LIMIT 10`), narrows the scan to
///    `[sort_keys, __vortex_file_id, __vortex_row_index]` and wraps the Top-K with
///    [`VortexLateMaterializeExec`], fetching payload columns strictly for the `K` winning rows.
///
/// [`PriorityOrder`]: scandal::scan::PriorityOrder
#[derive(Debug, Clone)]
pub struct VortexTopKOptimizeRule {
    late_materialize_max_rows: usize,
}

impl Default for VortexTopKOptimizeRule {
    fn default() -> Self {
        Self {
            late_materialize_max_rows: DEFAULT_LATE_MATERIALIZE_MAX_ROWS,
        }
    }
}

impl VortexTopKOptimizeRule {
    /// Overrides the maximum `LIMIT K` row count eligible for late materialization.
    #[must_use]
    pub const fn with_late_materialize_max_rows(mut self, max_rows: usize) -> Self {
        self.late_materialize_max_rows = max_rows;
        self
    }
}

impl PhysicalOptimizerRule for VortexTopKOptimizeRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if let Some(rewritten) = try_optimize_topk(&node, self.late_materialize_max_rows)? {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(node))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "VortexTopKOptimize"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

enum TopKShape<'a> {
    /// `SortPreservingMergeExec(fetch=K) -> SortExec(fetch=K) -> DataSourceExec`
    MergeSort {
        merge: &'a SortPreservingMergeExec,
        sort: &'a SortExec,
        ds_node: &'a Arc<dyn ExecutionPlan>,
    },
    /// `SortPreservingMergeExec(fetch=K) -> ProjectionExec -> SortExec(fetch=K) -> DataSourceExec`
    MergeProjSort {
        merge: &'a SortPreservingMergeExec,
        proj: &'a ProjectionExec,
        sort: &'a SortExec,
        ds_node: &'a Arc<dyn ExecutionPlan>,
    },
    /// `SortExec(fetch=K) -> CoalescePartitionsExec -> DataSourceExec`
    SortCoalesce {
        sort: &'a SortExec,
        ds_node: &'a Arc<dyn ExecutionPlan>,
    },
    /// `SortExec(fetch=K) -> DataSourceExec` (single partition)
    SortDirect {
        sort: &'a SortExec,
        ds_node: &'a Arc<dyn ExecutionPlan>,
    },
}

fn match_topk_shape(node: &Arc<dyn ExecutionPlan>) -> Option<TopKShape<'_>> {
    if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>()
        && merge.fetch().is_some()
    {
        if let Some(sort) = merge.input().downcast_ref::<SortExec>()
            && sort.fetch().is_some()
            && extract_v3_vortex_source(sort.input()).is_some()
        {
            return Some(TopKShape::MergeSort {
                merge,
                sort,
                ds_node: sort.input(),
            });
        }
        if let Some(proj) = merge.input().downcast_ref::<ProjectionExec>()
            && let Some(sort) = proj.input().downcast_ref::<SortExec>()
            && sort.fetch().is_some()
            && extract_v3_vortex_source(sort.input()).is_some()
        {
            return Some(TopKShape::MergeProjSort {
                merge,
                proj,
                sort,
                ds_node: sort.input(),
            });
        }
    }
    if let Some(sort) = node.downcast_ref::<SortExec>()
        && sort.fetch().is_some()
        && !sort.preserve_partitioning()
    {
        if let Some(coalesce) = sort.input().downcast_ref::<CoalescePartitionsExec>()
            && extract_v3_vortex_source(coalesce.input()).is_some()
        {
            return Some(TopKShape::SortCoalesce {
                sort,
                ds_node: coalesce.input(),
            });
        }
        if extract_v3_vortex_source(sort.input()).is_some() {
            return Some(TopKShape::SortDirect {
                sort,
                ds_node: sort.input(),
            });
        }
    }
    None
}

fn try_optimize_topk(
    node: &Arc<dyn ExecutionPlan>,
    late_materialize_max_rows: usize,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(shape) = match_topk_shape(node) else {
        return Ok(None);
    };
    let (top_fetch, sort, ds_node) = match &shape {
        TopKShape::MergeSort {
            merge,
            sort,
            ds_node,
        }
        | TopKShape::MergeProjSort {
            merge,
            sort,
            ds_node,
            ..
        } => (merge.fetch().unwrap_or(0), *sort, *ds_node),
        TopKShape::SortCoalesce { sort, ds_node } | TopKShape::SortDirect { sort, ds_node } => {
            (sort.fetch().unwrap_or(0), *sort, *ds_node)
        }
    };
    if top_fetch == 0 {
        return Ok(None);
    }

    let Some((fsc, vx)) = extract_v3_vortex_source(ds_node) else {
        return Ok(None);
    };
    // Avoid re-optimizing a scan that was already rewritten by this rule.
    if vx.file_id_map.is_some() || vx.scan_v3_priority_order.is_some() {
        return Ok(None);
    }
    if !vx.inner().table_schema().table_partition_cols().is_empty() {
        return Ok(None);
    }

    let orig_schema = ds_node.schema();
    let file_schema = vx.inner().table_schema().file_schema();
    let sort_exprs = sort.expr();

    // 1. Determine leading sort column in `file_schema` for best-first file & zone scheduling.
    let leading = sort_exprs.first();
    let leading_col_info: Option<(usize, String, bool)> = leading
        .expr
        .downcast_ref::<Column>()
        .and_then(|out_col| vx.inner().projection_exprs().as_ref().get(out_col.index()))
        .and_then(|proj_expr| proj_expr.expr.downcast_ref::<Column>())
        .and_then(|file_col| {
            let idx = file_col.index();
            let name = file_schema.fields().get(idx)?.name().clone();
            Some((idx, name, leading.options.descending))
        });

    let mut updated_vx = vx.as_ref().clone();
    let mut updated_groups = fsc.file_groups.clone();
    let mut changed = false;

    if let Some((file_col_idx, col_name, descending)) = leading_col_info {
        updated_vx.scan_v3_priority_order = Some((col_name, descending));
        updated_groups = reorder_file_groups_best_first(&updated_groups, file_col_idx, descending);
        changed = true;
    }

    // 2. Check eligibility for late-materialized Top-K (`VortexLateMaterializeExec`).
    let can_late_materialize = top_fetch <= late_materialize_max_rows
        && !fsc.file_groups.is_empty()
        && fsc
            .file_groups
            .iter()
            .flat_map(|g| g.iter())
            .all(|f| f.extensions.get::<VortexAccessPlan>().is_none())
        && vx
            .inner()
            .projection_exprs()
            .as_ref()
            .iter()
            .all(|p| p.expr.downcast_ref::<Column>().is_some());

    if can_late_materialize {
        let mut sort_out_cols: Vec<usize> = sort_exprs
            .iter()
            .flat_map(|se| collect_columns(&se.expr))
            .map(|c| c.index())
            .collect();
        sort_out_cols.sort_unstable();
        sort_out_cols.dedup();

        let payload_out_cols: Vec<usize> = (0..orig_schema.fields().len())
            .filter(|i| !sort_out_cols.contains(i))
            .collect();

        // Only add the second sparse probe pass when there is genuinely deferred payload work:
        // either >= 2 deferred columns or at least one variable-width/nested column.
        let worth_deferring = payload_out_cols.len() >= 2
            || payload_out_cols.iter().any(|&i| {
                matches!(
                    orig_schema.field(i).data_type(),
                    DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                        | DataType::List(_)
                        | DataType::LargeList(_)
                        | DataType::Struct(_)
                )
            });

        if worth_deferring {
            return build_late_materialized_topk(
                &shape,
                fsc,
                updated_vx,
                updated_groups,
                &orig_schema,
                sort_out_cols,
                payload_out_cols,
            )
            .map(Some);
        }
    }

    if !changed {
        return Ok(None);
    }

    // Best-first scheduling only (no late materialization needed).
    let new_fsc = FileScanConfigBuilder::from(fsc.clone())
        .with_file_groups(updated_groups)
        .with_source(Arc::new(updated_vx))
        .build();
    let new_ds = DataSourceExec::from_data_source(new_fsc);
    let rebuilt = rebuild_topk_above_ds(&shape, new_ds, sort.expr().clone())?;
    if let TopKShape::MergeProjSort { proj, .. } = &shape {
        return Ok(Some(Arc::new(ProjectionExec::try_new(
            proj.expr().to_vec(),
            rebuilt,
        )?)));
    }
    Ok(Some(rebuilt))
}

fn build_late_materialized_topk(
    shape: &TopKShape<'_>,
    fsc: &FileScanConfig,
    mut narrow_vx: ScandalVortexSource,
    file_groups: Vec<FileGroup>,
    orig_schema: &SchemaRef,
    sort_out_cols: Vec<usize>,
    payload_out_cols: Vec<usize>,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    // Assign each unique file path a stable `u32` ordinal for the sparse second-pass probe.
    let mut files_by_id: Vec<PartitionedFile> = Vec::new();
    let mut file_id_map: HashMap<ObjectPath, u32> = HashMap::new();
    for group in &file_groups {
        for file in group.iter() {
            if !file_id_map.contains_key(&file.object_meta.location) {
                let id = u32::try_from(files_by_id.len())
                    .map_err(|_| exec_datafusion_err!("Too many files for u32 file_id"))?;
                file_id_map.insert(file.object_meta.location.clone(), id);
                let mut whole = file.clone();
                whole.range = None;
                files_by_id.push(whole);
            }
        }
    }

    // Capture the original `file_schema` column indices for every deferred payload output column.
    let orig_proj = narrow_vx.inner().projection_exprs().as_ref().to_vec();
    let mut payload_file_cols: Vec<(usize, usize, Field)> =
        Vec::with_capacity(payload_out_cols.len());
    for &out_idx in &payload_out_cols {
        let proj_expr = &orig_proj[out_idx];
        let file_col = proj_expr
            .expr
            .downcast_ref::<Column>()
            .ok_or_else(|| exec_datafusion_err!("Expected simple Column in payload projection"))?;
        payload_file_cols.push((
            out_idx,
            file_col.index(),
            orig_schema.field(out_idx).clone(),
        ));
    }

    // Build narrow projection: `[...sort_out_cols, __vortex_file_id, __vortex_row_index]`.
    let mut narrow_exprs: Vec<ProjectionExpr> = Vec::with_capacity(sort_out_cols.len() + 2);
    let mut out_to_narrow: HashMap<usize, usize> = HashMap::new();
    for (narrow_idx, &out_idx) in sort_out_cols.iter().enumerate() {
        out_to_narrow.insert(out_idx, narrow_idx);
        narrow_exprs.push(orig_proj[out_idx].clone());
    }
    let file_id_col_idx = narrow_exprs.len();
    narrow_exprs.push(ProjectionExpr::new(file_id_expr(), "__vortex_file_id"));
    let row_idx_col_idx = narrow_exprs.len();
    narrow_exprs.push(ProjectionExpr::new(row_index(), "__vortex_row_index"));

    // Keep an un-narrowed clone of `ScandalVortexSource` (without filters or file_id_map) for the payload probe.
    let mut probe_source = narrow_vx.clone();
    probe_source.inner_mut().set_vortex_predicate(None);
    probe_source.inner_mut().set_full_predicate(None);
    probe_source.scan_v3_priority_order = None;
    probe_source.file_id_map = None;

    narrow_vx
        .inner_mut()
        .set_projection(ProjectionExprs::new(narrow_exprs));
    narrow_vx.file_id_map = Some(Arc::new(file_id_map));

    let new_fsc = FileScanConfigBuilder::from(fsc.clone())
        .with_file_groups(file_groups)
        .with_source(Arc::new(narrow_vx))
        .build();
    let new_ds = DataSourceExec::from_data_source(new_fsc);
    let narrow_schema = new_ds.schema();

    // Remap `SortExec` expressions from `orig_schema` indices -> `narrow_schema` indices.
    let orig_sort = match shape {
        TopKShape::MergeSort { sort, .. }
        | TopKShape::MergeProjSort { sort, .. }
        | TopKShape::SortCoalesce { sort, .. }
        | TopKShape::SortDirect { sort, .. } => *sort,
    };
    let remapped_sort_exprs: Vec<PhysicalSortExpr> = orig_sort
        .expr()
        .iter()
        .map(|se| -> DFResult<PhysicalSortExpr> {
            let new_expr = Arc::clone(&se.expr)
                .transform(|n| {
                    if let Some(col) = n.downcast_ref::<Column>() {
                        let new_idx = out_to_narrow[&col.index()];
                        let name = narrow_schema.field(new_idx).name();
                        return Ok(Transformed::yes(
                            Arc::new(Column::new(name, new_idx)) as Arc<dyn PhysicalExpr>
                        ));
                    }
                    Ok(Transformed::no(n))
                })?
                .data;
            Ok(PhysicalSortExpr::new(new_expr, se.options))
        })
        .collect::<DFResult<Vec<_>>>()?;
    let narrow_ordering = LexOrdering::new(remapped_sort_exprs)
        .ok_or_else(|| exec_datafusion_err!("TopK ordering cannot be empty"))?;

    let narrow_topk = rebuild_topk_above_ds(shape, new_ds, narrow_ordering)?;

    // Preserve exact output ordering on `orig_schema`.
    let mut eq_props = EquivalenceProperties::new(Arc::clone(orig_schema));
    eq_props.add_ordering(orig_sort.expr().clone());
    let properties = Arc::new(PlanProperties::new(
        eq_props,
        Partitioning::UnknownPartitioning(1),
        EmissionType::Final,
        Boundedness::Bounded,
    ));

    let late_mat: Arc<dyn ExecutionPlan> = Arc::new(VortexLateMaterializeExec {
        input: narrow_topk,
        schema: Arc::clone(orig_schema),
        properties,
        probe_source,
        object_store_url: fsc.object_store_url.clone(),
        files_by_id: Arc::new(files_by_id),
        sort_out_cols,
        payload_file_cols,
        file_id_col_idx,
        row_idx_col_idx,
    });
    if let TopKShape::MergeProjSort { proj, .. } = shape {
        return Ok(Arc::new(ProjectionExec::try_new(
            proj.expr().to_vec(),
            late_mat,
        )?));
    }
    Ok(late_mat)
}

fn rebuild_topk_above_ds(
    shape: &TopKShape<'_>,
    new_ds: Arc<dyn ExecutionPlan>,
    ordering: LexOrdering,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    match shape {
        TopKShape::MergeSort { merge, sort, .. } | TopKShape::MergeProjSort { merge, sort, .. } => {
            let new_sort: Arc<dyn ExecutionPlan> = Arc::new(
                SortExec::new(ordering.clone(), new_ds)
                    .with_fetch(sort.fetch())
                    .with_preserve_partitioning(sort.preserve_partitioning()),
            );
            let new_merge =
                SortPreservingMergeExec::new(ordering, new_sort).with_fetch(merge.fetch());
            Ok(Arc::new(new_merge))
        }
        TopKShape::SortCoalesce { sort, .. } => {
            let new_coalesce: Arc<dyn ExecutionPlan> =
                Arc::new(CoalescePartitionsExec::new(new_ds));
            let new_sort = SortExec::new(ordering, new_coalesce)
                .with_fetch(sort.fetch())
                .with_preserve_partitioning(false);
            Ok(Arc::new(new_sort))
        }
        TopKShape::SortDirect { sort, .. } => {
            let new_sort = SortExec::new(ordering, new_ds)
                .with_fetch(sort.fetch())
                .with_preserve_partitioning(sort.preserve_partitioning());
            Ok(Arc::new(new_sort))
        }
    }
}

/// Reorders files best-first using `PartitionedFile.statistics` for `col_idx`.
///
/// When all files are whole (no byte-range splits), sorts globally and deals round-robin across
/// `FileGroup`s so every partition starts on top-ranked files immediately.
fn reorder_file_groups_best_first(
    groups: &[FileGroup],
    col_idx: usize,
    descending: bool,
) -> Vec<FileGroup> {
    let total_files: usize = groups.iter().map(|g| g.len()).sum();
    if total_files <= 1 {
        return groups.to_vec();
    }
    let all_whole = groups
        .iter()
        .flat_map(|g| g.iter())
        .all(|f| f.range.is_none());

    fn extract_file_stat(
        file: &PartitionedFile,
        col_idx: usize,
        descending: bool,
    ) -> Option<&ScalarValue> {
        let stats = file.statistics.as_ref()?;
        let col = stats.column_statistics.get(col_idx)?;
        let prec = if descending {
            &col.max_value
        } else {
            &col.min_value
        };
        prec.get_value().filter(|sv| !sv.is_null())
    }

    let cmp_files = |a: &PartitionedFile, b: &PartitionedFile| -> Ordering {
        match (
            extract_file_stat(a, col_idx, descending),
            extract_file_stat(b, col_idx, descending),
        ) {
            (Some(sa), Some(sb)) => {
                let ord = sa.partial_cmp(sb).unwrap_or(Ordering::Equal);
                if descending { ord.reverse() } else { ord }
            }
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
    };

    if all_whole {
        let mut all: Vec<PartitionedFile> = groups
            .iter()
            .flat_map(|g| g.files().iter().cloned())
            .collect();
        let any_stat = all
            .iter()
            .any(|f| extract_file_stat(f, col_idx, descending).is_some());
        if !any_stat {
            return groups.to_vec();
        }
        all.sort_by(cmp_files);
        let n_groups = groups.len().max(1);
        let mut buckets: Vec<Vec<PartitionedFile>> = (0..n_groups).map(|_| Vec::new()).collect();
        for (idx, file) in all.into_iter().enumerate() {
            buckets[idx % n_groups].push(file);
        }
        return buckets
            .into_iter()
            .filter(|b| !b.is_empty())
            .map(FileGroup::new)
            .collect();
    }

    groups
        .iter()
        .map(|g| {
            let mut files = g.files().to_vec();
            if files
                .iter()
                .any(|f| extract_file_stat(f, col_idx, descending).is_some())
            {
                files.sort_by(cmp_files);
            }
            FileGroup::new(files)
        })
        .collect()
}

struct VortexLateMaterializeExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    probe_source: ScandalVortexSource,
    object_store_url: datafusion_execution::object_store::ObjectStoreUrl,
    files_by_id: Arc<Vec<PartitionedFile>>,
    /// Original output column indices already present at `0..sort_out_cols.len()` in `input`.
    sort_out_cols: Vec<usize>,
    /// Deferred payload columns: `(orig_out_idx, file_schema_col_idx, arrow_field)`.
    payload_file_cols: Vec<(usize, usize, Field)>,
    file_id_col_idx: usize,
    row_idx_col_idx: usize,
}

impl fmt::Debug for VortexLateMaterializeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexLateMaterializeExec")
            .field("sort_cols", &self.sort_out_cols.len())
            .field("deferred_payload_cols", &self.payload_file_cols.len())
            .field("files", &self.files_by_id.len())
            .finish()
    }
}

impl DisplayAs for VortexLateMaterializeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "VortexLateMaterializeExec: deferred_cols={}",
            self.payload_file_cols.len()
        )
    }
}

impl ExecutionPlan for VortexLateMaterializeExec {
    fn name(&self) -> &str {
        "VortexLateMaterializeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(exec_datafusion_err!(
                "VortexLateMaterializeExec expects exactly 1 child"
            ));
        }
        Ok(Arc::new(Self {
            input: children
                .pop()
                .ok_or_else(|| exec_datafusion_err!("VortexLateMaterializeExec missing child"))?,
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            probe_source: self.probe_source.clone(),
            object_store_url: self.object_store_url.clone(),
            files_by_id: Arc::clone(&self.files_by_id),
            sort_out_cols: self.sort_out_cols.clone(),
            payload_file_cols: self.payload_file_cols.clone(),
            file_id_col_idx: self.file_id_col_idx,
            row_idx_col_idx: self.row_idx_col_idx,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(exec_datafusion_err!(
                "VortexLateMaterializeExec only supports partition 0, got {partition}"
            ));
        }
        let input_stream = self.input.execute(0, Arc::clone(&context))?;
        let schema = Arc::clone(&self.schema);
        let probe_source = self.probe_source.clone();
        let object_store_url = self.object_store_url.clone();
        let files_by_id = Arc::clone(&self.files_by_id);
        let sort_out_cols = self.sort_out_cols.clone();
        let payload_file_cols = self.payload_file_cols.clone();
        let file_id_col_idx = self.file_id_col_idx;
        let row_idx_col_idx = self.row_idx_col_idx;

        let fut = async move {
            let narrow_schema = input_stream.schema();
            let batches: Vec<RecordBatch> = input_stream.try_collect().await?;
            let narrow = if batches.is_empty() {
                return Ok(None);
            } else if batches.len() == 1 {
                batches
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(&narrow_schema)))
            } else {
                concat_batches(&narrow_schema, &batches)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
            };

            let num_rows = narrow.num_rows();
            if num_rows == 0 {
                return Ok(None);
            }

            let file_ids = narrow
                .column(file_id_col_idx)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| exec_datafusion_err!("Expected UInt32 __vortex_file_id column"))?;
            let row_idxs = narrow
                .column(row_idx_col_idx)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| exec_datafusion_err!("Expected UInt64 __vortex_row_index column"))?;

            // Group winning `(row_idx, output_rank)` by `file_id`.
            let mut per_file: HashMap<u32, Vec<(u64, usize)>> = HashMap::new();
            for rank in 0..num_rows {
                per_file
                    .entry(file_ids.value(rank))
                    .or_default()
                    .push((row_idxs.value(rank), rank));
            }

            let (reader_factory, cache_scope, caches, v3_caches) =
                resolve_store_and_caches(&probe_source, &object_store_url, &context)?;
            let unified_file_schema = Arc::clone(probe_source.inner().table_schema().file_schema());

            // Build the payload-only projection (`[...payload_file_cols, __vortex_row_index]`).
            let mut payload_proj_exprs = Vec::with_capacity(payload_file_cols.len() + 1);
            let mut payload_ref_fields = Vec::with_capacity(payload_file_cols.len() + 1);
            for (_, file_col_idx, arrow_field) in &payload_file_cols {
                let name = unified_file_schema.field(*file_col_idx).name();
                payload_proj_exprs.push(ProjectionExpr::new(
                    Arc::new(Column::new(name, *file_col_idx)) as Arc<dyn PhysicalExpr>,
                    arrow_field.name().clone(),
                ));
                payload_ref_fields.push(Arc::new(arrow_field.clone()));
            }
            let probe_row_idx_pos = payload_proj_exprs.len();
            payload_proj_exprs.push(ProjectionExpr::new(row_index(), "__vortex_row_index"));
            payload_ref_fields.push(Arc::new(Field::new(
                "__vortex_row_index",
                DataType::UInt64,
                false,
            )));
            let probe_proj = ProjectionExprs::new(payload_proj_exprs);
            let probe_ref_schema = Arc::new(Schema::new(payload_ref_fields));

            // Collect probed batches across all touched files, tracking `(file_id, row_idx) -> concat_row`.
            let mut probed_batches: Vec<RecordBatch> = Vec::with_capacity(per_file.len());
            let mut key_to_concat_row: HashMap<(u32, u64), u32> = HashMap::with_capacity(num_rows);
            let mut total_probed = 0usize;

            for (file_id, mut pairs) in per_file {
                pairs.sort_unstable_by_key(|&(row_idx, _)| row_idx);
                let mut unique_rows: Vec<u64> = Vec::with_capacity(pairs.len());
                for &(r, _) in &pairs {
                    if unique_rows.last().copied() != Some(r) {
                        unique_rows.push(r);
                    }
                }
                let selection = Selection::IncludeByIndex(
                    StrictSortedBuffer::try_new(Buffer::from_iter(unique_rows)).map_err(|e| {
                        exec_datafusion_err!("Failed to build IncludeByIndex selection: {e}")
                    })?,
                );

                let file = files_by_id
                    .get(usize::try_from(file_id).unwrap_or(usize::MAX))
                    .ok_or_else(|| exec_datafusion_err!("Invalid file_id {file_id}"))?;
                let (vxf, reader) =
                    open_vortex_file_for_opt(&probe_source, &reader_factory, &cache_scope, file, 0)
                        .await?;

                let file_physical_schema = Arc::new(
                    calculate_physical_schema(
                        vxf.dtype(),
                        &unified_file_schema,
                        &probe_source.inner().session().arrow(),
                    )
                    .map_err(|e| exec_datafusion_err!("Failed to compute physical schema: {e}"))?,
                );
                let processed = probe_source
                    .inner()
                    .expression_converter()
                    .split_projection(
                        probe_proj.clone(),
                        &file_physical_schema,
                        probe_ref_schema.as_ref(),
                    )?;
                let scan_projection = processed
                    .scan_projection
                    .bind(vxf.dtype())
                    .and_then(|b| b.optimize_recursive())
                    .map_err(|e| exec_datafusion_err!("Failed to bind payload projection: {e}"))?;
                let output_dtype = scan_projection.dtype().clone();
                let stream_schema = calculate_physical_schema(
                    &output_dtype,
                    &processed.scan_reference_schema,
                    &probe_source.inner().session().arrow(),
                )
                .map_err(|e| {
                    exec_datafusion_err!("Failed to compute payload stream schema: {e}")
                })?;
                let stream_target_field =
                    Field::new_struct("", stream_schema.fields().clone(), false);
                let session = probe_source.inner().session().clone();

                let query_plan = Arc::new(VortexQueryPlan::compile_project_with_session(
                    None,
                    scan_projection,
                    vxf.dtype(),
                    &session,
                ));
                let shared_state =
                    shared_scan_v3_state(&v3_caches.scan_v3_states, &file.object_meta);
                let file_io = shared_scan_v3_file_io(
                    &v3_caches.scan_v3_ios,
                    vxf.session(),
                    &file.object_meta,
                    reader,
                    v3_caches.latency_profile,
                );
                let segment_source = shared_segment_source(
                    caches.segment_sources(),
                    &file.object_meta,
                    vxf.scan_file().segments,
                );

                let stream = open_v3_stream(ScanV3Request {
                    vxf,
                    file_io,
                    object_identity: Some(object_identity_from_meta(&file.object_meta)),
                    segment_source,
                    shared_state,
                    query_plan,
                    output_dtype,
                    row_range: None,
                    selection: Some(selection),
                    limit: None,
                    has_output_ordering: false,
                    priority_order: None,
                    scan_concurrency: Some(1),
                    num_partitions: 1,
                    map_batch: move |chunk| to_record_batch(chunk, &stream_target_field, &session),
                })
                .map_err(|e| exec_datafusion_err!("Failed to open late-materialize probe: {e}"))?;

                let file_batches: Vec<RecordBatch> = stream
                    .map_err(|e| exec_datafusion_err!("Late-materialize probe stream error: {e}"))
                    .try_collect()
                    .await?;
                for batch in file_batches {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let r_col = batch
                        .column(probe_row_idx_pos)
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(|| {
                            exec_datafusion_err!("Expected UInt64 row_idx in probe batch")
                        })?;
                    for local_i in 0..batch.num_rows() {
                        let concat_idx = u32::try_from(total_probed + local_i)
                            .map_err(|_| exec_datafusion_err!("Probed rows overflowed u32"))?;
                        key_to_concat_row.insert((file_id, r_col.value(local_i)), concat_idx);
                    }
                    total_probed += batch.num_rows();
                    probed_batches.push(batch);
                }
            }

            let probed_schema = probed_batches
                .first()
                .map(|b| b.schema())
                .unwrap_or_else(|| Arc::clone(&probe_ref_schema));
            let all_probed = concat_batches(&probed_schema, &probed_batches)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

            // Build the `take` index vector aligning probed rows to exact Top-K rank order `0..num_rows`.
            let mut gather_indices = Vec::with_capacity(num_rows);
            for rank in 0..num_rows {
                let key = (file_ids.value(rank), row_idxs.value(rank));
                let idx = *key_to_concat_row.get(&key).ok_or_else(|| {
                    exec_datafusion_err!(
                        "Late-materialize probe missing row ({}, {})",
                        key.0,
                        key.1
                    )
                })?;
                gather_indices.push(idx);
            }
            let take_indices = UInt32Array::from(gather_indices);

            // Reassemble final `RecordBatch` in exact `schema` column order!
            let mut final_cols: Vec<Option<ArrowArrayRef>> = vec![None; schema.fields().len()];
            for (narrow_i, &orig_out_idx) in sort_out_cols.iter().enumerate() {
                final_cols[orig_out_idx] = Some(Arc::clone(narrow.column(narrow_i)));
            }
            for (payload_i, &(orig_out_idx, _, _)) in payload_file_cols.iter().enumerate() {
                let gathered = take(all_probed.column(payload_i).as_ref(), &take_indices, None)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                final_cols[orig_out_idx] = Some(gathered);
            }
            let cols: Vec<ArrowArrayRef> = final_cols
                .into_iter()
                .map(|c| {
                    c.ok_or_else(|| {
                        exec_datafusion_err!("Missing column in late-materialized Top-K output")
                    })
                })
                .collect::<DFResult<Vec<_>>>()?;

            RecordBatch::try_new(schema, cols)
                .map(Some)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
        };

        let out_stream = stream::once(fut).try_filter_map(|opt| async move { Ok(opt) });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            out_stream,
        )))
    }
}
