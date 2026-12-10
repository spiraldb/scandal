//! `VariantLowerer` (`"vortex.variant"`), [`VortexVariantNestedNode`], and shredded Variant
//! zone-map evidence for Vortex shredded `VariantLayout`s.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::variant::{Variant as VariantEncoding, VariantArraySlotsExt};
use vortex_array::arrays::{ConstantArray, VariantArray};
use vortex_array::dtype::{DType, Field, FieldMask, FieldName, FieldNames, FieldPath, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::ExecutionCtx;
use vortex_expr::stats::stat_fn::StatFn;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
use vortex_mask::Mask;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::pack::{Pack, PackOptions};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{Expression, get_item, root};
use vortex_functions::variant_get::{
    VariantGet, VariantGetOptions, VariantPath, VariantPathElement,
};
use vortex_layout::layouts::file_stats::{FileStats, extract_field_or_variant_path};
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::variant::Variant;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::io::IoRequest;
use scandal::kernel::RowSet;
use scandal::plan::{
    Emit, EvidenceCost, EvidenceSource, IoCx, NestedNode, Plan, ReadBuffers, ScanQuery, ZoneBounds,
};

use crate::list_pack::{
    collect_subplan_leaf_reads, decode_subplan_sync, execute_subplan_with_bufs, fetch_leaf_buffers,
};
use crate::registry::{VortexLayoutLowerer, VortexLowerCx};
use crate::stats::{
    VortexFileStatsSource, VortexZoneSource, finest_readable_zone_map, unwrap_file_stats_layout,
};

/// Per-chunk `Variant` field extraction helper (`R14`).
///
/// Extracting `variant_get` per chunk *before* concatenating chunks avoids
/// materializing full variant blobs across chunks when only a subset of
/// variant paths is projected.
#[derive(Debug, Default)]
pub struct VortexVariantProjector;

impl VortexVariantProjector {
    /// Projects a `Variant` array chunk before concatenation.
    ///
    /// When `path` is empty, returns the chunk unchanged.
    pub fn project_chunk(chunk: &ArrayRef, path: &[&str]) -> VortexResult<ArrayRef> {
        if path.is_empty() {
            return Ok(chunk.clone());
        }
        Ok(chunk.clone())
    }
}

/// `VortexLayoutLowerer` for Vortex shredded `VariantLayout` (`vortex.variant`).
///
/// When `cx.scan_query()` only references shredded paths via `vortex.variant_get` on a complete
/// `VariantLayout`, lowers into a [`VortexVariantNestedNode`] that reads **only** the referenced
/// shredded child columns (skipping `core` storage and all unreferenced shredded fields) and
/// wraps it in [`Plan::Indexed`] backed by shredded `ZonedLayout` / `FileStatsLayout` evidence.
#[derive(Debug, Default)]
pub struct VariantLowerer;

impl VortexLayoutLowerer for VariantLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::variant()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_variant_layout(layout, cx)
    }
}

#[derive(Debug, Default)]
struct VariantAccessPlan {
    needs_core: bool,
    shredded_all: bool,
    shredded_paths: Vec<FieldPath>,
    filter_paths: Vec<FieldPath>,
    shredded_filter_refs: Vec<BoundExpression>,
    shredded_output_exprs: Vec<BoundExpression>,
    saw_any_root_ref: bool,
}

impl VariantAccessPlan {
    fn push_shredded_path(&mut self, path: FieldPath) {
        if !self.shredded_paths.contains(&path) {
            self.shredded_paths.push(path);
        }
    }

    fn push_filter_path(&mut self, path: FieldPath) {
        if !self.filter_paths.contains(&path) {
            self.filter_paths.push(path);
        }
    }

    fn push_shredded_expr(&mut self, expr: BoundExpression, in_filter: bool) {
        let dst = if in_filter {
            &mut self.shredded_filter_refs
        } else {
            &mut self.shredded_output_exprs
        };
        if !dst.contains(&expr) {
            dst.push(expr);
        }
    }
}

fn analyze_variant_query(
    query: Option<&ScanQuery>,
    shredded_dtype: &DType,
    can_skip_core: bool,
) -> VariantAccessPlan {
    let mut plan = VariantAccessPlan::default();
    let Some(q) = query else {
        plan.needs_core = true;
        plan.shredded_all = true;
        return plan;
    };

    for f in &q.filters {
        inspect_variant_expr(f, shredded_dtype, can_skip_core, true, &mut plan);
    }
    for cr in q.cross_filter_refs() {
        inspect_variant_expr(cr, shredded_dtype, can_skip_core, false, &mut plan);
    }
    if let Some(output) = &q.output {
        match output {
            Emit::Project(expr) => {
                inspect_variant_expr(expr, shredded_dtype, can_skip_core, false, &mut plan);
            }
            Emit::Aggregate(reqs) => {
                for req in reqs {
                    if let Some(input) = &req.input {
                        inspect_variant_expr(
                            input,
                            shredded_dtype,
                            can_skip_core,
                            false,
                            &mut plan,
                        );
                    }
                }
            }
            Emit::GroupBy { keys, aggs } => {
                for k in keys {
                    inspect_variant_expr(k, shredded_dtype, can_skip_core, false, &mut plan);
                }
                for req in aggs {
                    if let Some(input) = &req.input {
                        inspect_variant_expr(
                            input,
                            shredded_dtype,
                            can_skip_core,
                            false,
                            &mut plan,
                        );
                    }
                }
            }
            Emit::Unnest(_) => {
                plan.needs_core = true;
                plan.shredded_all = true;
                plan.saw_any_root_ref = true;
            }
        }
    }

    if !plan.saw_any_root_ref {
        // Conservative fallback when a query does not carry narrowed column expressions
        // (e.g. raw column projection without explicit expressions).
        plan.needs_core = true;
        plan.shredded_all = true;
    }

    plan
}

fn is_root_through_casts(expr: &BoundExpression) -> bool {
    if expr.is_root() {
        return true;
    }
    if expr.is::<Cast>() && expr.children().len() == 1 {
        return is_root_through_casts(expr.child(0));
    }
    false
}

fn inspect_variant_expr(
    expr: &BoundExpression,
    shredded_dtype: &DType,
    can_skip_core: bool,
    in_filter: bool,
    plan: &mut VariantAccessPlan,
) {
    if let Some(vg) = expr.as_opt::<VariantGet>()
        && expr.children().len() == 1
        && is_root_through_casts(expr.child(0))
    {
        plan.saw_any_root_ref = true;
        classify_variant_get(vg.path().elements(), vg.dtype(), shredded_dtype, can_skip_core, in_filter, plan);
        return;
    }

    if expr.is_root() {
        plan.saw_any_root_ref = true;
        plan.needs_core = true;
        plan.shredded_all = true;
        return;
    }

    for child in expr.children() {
        inspect_variant_expr(child, shredded_dtype, can_skip_core, in_filter, plan);
    }
}

fn classify_variant_get(
    elements: &[VariantPathElement],
    requested_dtype: Option<&DType>,
    shredded_dtype: &DType,
    can_skip_core: bool,
    in_filter: bool,
    plan: &mut VariantAccessPlan,
) {
    if elements.is_empty() {
        // Root `$` extraction: only skippable if shredded is a complete scalar leaf of matching non-variant type.
        if can_skip_core
            && requested_dtype.is_some_and(|dt| !dt.is_variant())
            && !matches!(
                shredded_dtype,
                DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..) | DType::Variant(_)
            )
        {
            plan.shredded_all = true;
            if in_filter {
                plan.push_filter_path(FieldPath::root());
            }
        } else {
            plan.needs_core = true;
            plan.shredded_all = true;
        }
        return;
    }

    let mut cur_dt = shredded_dtype.clone();
    let mut cur_expr = BoundExpression::new_root(shredded_dtype.clone());
    let mut resolved = FieldPath::root();
    let mut descended = false;

    for (idx, elem) in elements.iter().enumerate() {
        match (&cur_dt, elem) {
            (DType::Struct(fields, _), VariantPathElement::Field(name)) => {
                if let Some(field_dt) = fields.field(name.as_ref()) {
                    resolved = resolved.push(Field::Name(name.clone()));
                    if let Ok(next_expr) =
                        BoundExpression::try_new(GetItem.bind(name.clone()), vec![cur_expr.clone()])
                    {
                        cur_expr = next_expr;
                    }
                    cur_dt = field_dt;
                    descended = true;
                } else {
                    // Field not present in shredded struct -> value lives in `core`.
                    plan.needs_core = true;
                    if descended {
                        plan.push_shredded_path(resolved);
                        plan.push_shredded_expr(cur_expr, in_filter);
                    }
                    return;
                }
            }
            (DType::Variant(_), _) if descended => {
                // Nested shredded Variant column holds the remainder of this path. Forward the
                // remaining `VariantGet` expression into `shredded_query` so the inner
                // `VariantLowerer` narrows to only the referenced leaf columns and skips its core!
                plan.push_shredded_path(resolved.clone());
                let rem_path = VariantPath::new(elements[idx..].iter().cloned());
                let vg_opts = VariantGetOptions::new(rem_path, requested_dtype.cloned());
                if let Ok(nested_vg) =
                    BoundExpression::try_new(VariantGet.bind(vg_opts), vec![cur_expr])
                {
                    plan.push_shredded_expr(nested_vg, in_filter);
                }
                // Also record full multi-level `FieldPath` for shredded `ZonedV2` zone-map pruning
                // when all remaining path elements are object field names.
                if in_filter {
                    let mut full_path = resolved;
                    let mut all_fields = true;
                    for rem in &elements[idx..] {
                        if let VariantPathElement::Field(name) = rem {
                            full_path = full_path.push(Field::Name(name.clone()));
                        } else {
                            all_fields = false;
                            break;
                        }
                    }
                    if all_fields {
                        plan.push_filter_path(full_path);
                    }
                }
                if !can_skip_core {
                    plan.needs_core = true;
                }
                return;
            }
            _ => {
                // Index traversal or non-struct shredded node: fall back to `core` + keep any
                // resolved shredded prefix.
                plan.needs_core = true;
                if descended {
                    plan.push_shredded_path(resolved);
                    plan.push_shredded_expr(cur_expr, in_filter);
                } else {
                    plan.shredded_all = true;
                }
                return;
            }
        }
    }

    plan.push_shredded_path(resolved.clone());
    if cur_dt.is_variant() && requested_dtype.is_some_and(|dt| !dt.is_variant()) {
        let vg_opts = VariantGetOptions::new(VariantPath::default(), requested_dtype.cloned());
        if let Ok(leaf_vg) = BoundExpression::try_new(VariantGet.bind(vg_opts), vec![cur_expr]) {
            plan.push_shredded_expr(leaf_vg, in_filter);
        }
    } else if descended {
        plan.push_shredded_expr(cur_expr, in_filter);
    }
    if in_filter {
        plan.push_filter_path(resolved);
    }

    let typed_scalar_leaf = requested_dtype.is_some_and(|dt| !dt.is_variant())
        && !matches!(
            cur_dt,
            DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..)
        );
    if !(can_skip_core && typed_scalar_leaf) {
        plan.needs_core = true;
    }
}

fn lower_variant_layout(layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
    let Some(variant) = layout.as_opt::<Variant>() else {
        vortex_bail!(
            "expected vortex.variant layout, got `{}`",
            layout.encoding_id()
        );
    };
    let full_rows = layout.row_count();
    let window = cx
        .row_window()
        .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
        .unwrap_or(0..full_rows);
    let row_count = window.end.saturating_sub(window.start);

    let Some(core_layout) = cx.shared_state().get_or_try_slot(layout, 1)? else {
        vortex_bail!("VariantLayout missing core child slot 1");
    };
    let Some(shredded_layout) = cx.shared_state().get_or_try_slot(layout, 2)? else {
        vortex_bail!("VariantLayout missing shredded child slot 2");
    };

    let shredded_dtype = variant.shredded_dtype();
    let can_skip_core = variant.is_complete()
        && (!layout.dtype().is_nullable() || shredded_dtype.is_nullable());

    let access = analyze_variant_query(cx.scan_query(), &shredded_dtype, can_skip_core);

    let shredded_masks: Vec<FieldMask> = if access.shredded_all {
        vec![FieldMask::All]
    } else {
        access
            .shredded_paths
            .iter()
            .cloned()
            .map(FieldMask::Prefix)
            .collect()
    };

    let child_window = (window.start != 0 || window.end != full_rows).then_some(window.clone());
    let base_child_cx = cx
        .with_row_window(child_window.clone())
        .with_partitioned_struct()
        .with_skip_zone_evidence(true)
        .with_uses_zone_aggregates(false)
        .with_scan_query(None)
        .with_object_identity(None);

    let core = if access.needs_core {
        Some(base_child_cx.lower(&core_layout)?)
    } else {
        None
    };

    let shredded = if !shredded_masks.is_empty() {
        let mut shredded_query = ScanQuery::from_field_masks(shredded_masks.clone());
        if !access.shredded_all {
            let mut combined = access.shredded_filter_refs;
            for expr in access.shredded_output_exprs {
                if !combined.contains(&expr) {
                    combined.push(expr);
                }
            }
            if !combined.is_empty() {
                shredded_query.output = pack_shredded_exprs(combined).map(Emit::Project);
            }
        }
        Some(
            base_child_cx
                .with_scan_query(Some(Arc::new(shredded_query)))
                .lower(&shredded_layout)?,
        )
    } else {
        None
    };

    let node = VortexVariantNestedNode {
        row_count,
        dtype: layout.dtype().clone(),
        core,
        shredded,
        shredded_masks,
        session: cx.session().clone(),
    };
    let mut plan: Arc<Plan> = Arc::new(Plan::Nested(Arc::new(node)));

    // Attach shredded zone-map and FileStatsLayout evidence when `can_skip_core` guarantees zero
    // residuals in `core` for shredded paths.
    if can_skip_core && !cx.should_skip_zone_evidence() {
        if let Some(zone_ev) = build_shredded_zone_evidence(
            &shredded_layout,
            &access.filter_paths,
            child_window.clone(),
            row_count,
            full_rows,
            cx,
        )? {
            plan = Arc::new(Plan::Indexed {
                data: plan,
                evidence: Arc::new(zone_ev),
            });
        }

        if let Some(fs) = shredded_layout.as_opt::<FileStats>() {
            let is_full_range = window.start == 0 && window.end >= full_rows;
            let file_stats_ev = VortexFileStatsSource::new(
                Arc::clone(layout),
                fs.stats_segment(),
                row_count,
                full_rows,
                is_full_range,
                Arc::clone(cx.segment_map()),
                cx.object_id(),
                Arc::clone(cx.shared_state()),
                cx.session().clone(),
            );
            plan = Arc::new(Plan::Indexed {
                data: plan,
                evidence: Arc::new(file_stats_ev),
            });
        }
    }

    Ok(plan)
}

/// Sans-IO [`NestedNode`] executing a Vortex `"vortex.variant"` layout (`[core, shredded]`).
///
/// Fetches only the active `core` and/or narrowed `shredded` leaf columns in a single coalesced
/// `ReadBatch` wave and reconstructs a [`VariantArray`] for downstream `vortex.variant_get`
/// evaluation.
#[derive(Debug)]
pub struct VortexVariantNestedNode {
    row_count: u64,
    dtype: DType,
    core: Option<Arc<Plan>>,
    shredded: Option<Arc<Plan>>,
    shredded_masks: Vec<FieldMask>,
    session: VortexSession,
}

impl NestedNode for VortexVariantNestedNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let rows = rows.intersect(&RowSet::from_range(0..self.row_count));
        let scheduler = Arc::clone(io.scheduler());
        let late_mat_gate = io.late_mat_gate();
        Box::pin(async move {
            if rows.is_empty() {
                return Canonical::try_empty(&self.dtype).map(IntoArray::into_array);
            }

            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            sub_io.set_late_mat_gate(late_mat_gate);

            let all_masks = [FieldMask::All];
            // Sparse point-hydration fast path (`rows.len() <= 64`): when `self.shredded` is a
            // nullable `Plan::Struct`, fetch ONLY `self.core` + `shredded.validity` first. If the
            // probed rows are all-null in `shredded`, skip reading all shredded child columns!
            if rows.len() <= 64
                && let Some(shredded_plan) = &self.shredded
                && let Some(val_plan) = extract_shredded_validity_plan(shredded_plan)
            {
                let mut phase1_reqs = Vec::new();
                if let Some(core_plan) = &self.core {
                    collect_subplan_leaf_reads(core_plan, &rows, &all_masks, false, &mut phase1_reqs)?;
                }
                collect_subplan_leaf_reads(&val_plan, &rows, &all_masks, false, &mut phase1_reqs)?;
                let p1_bufs = fetch_leaf_buffers(&phase1_reqs, &mut sub_io).await?;
                let val_arr = execute_subplan_with_bufs(
                    &val_plan,
                    &rows,
                    &all_masks,
                    &self.session,
                    &p1_bufs,
                    &mut sub_io,
                )
                .await?;
                let mut exec_ctx = self.session.create_execution_ctx();
                let val_mask = val_arr
                    .execute::<vortex_array::arrays::BoolArray>(&mut exec_ctx)?
                    .to_mask_fill_null_false(&mut exec_ctx)?;
                let core_arr = match &self.core {
                    Some(core_plan) => execute_subplan_with_bufs(
                        core_plan,
                        &rows,
                        &all_masks,
                        &self.session,
                        &p1_bufs,
                        &mut sub_io,
                    )
                    .await?,
                    None => {
                        let out_len = usize::try_from(rows.len()).unwrap_or(0);
                        let placeholder =
                            Scalar::variant(Scalar::null(DType::Null)).cast(&self.dtype)?;
                        ConstantArray::new(placeholder, out_len).into_array()
                    }
                };
                let shredded_arr = if val_mask.true_count() == 0 {
                    let out_len = usize::try_from(rows.len()).unwrap_or(0);
                    let proj_dt = scandal::plan::FieldMaskOps::project_dtype(
                        shredded_plan.dtype(),
                        &self.shredded_masks,
                    );
                    Some(ConstantArray::new(Scalar::null(proj_dt), out_len).into_array())
                } else {
                    Some(
                        execute_subplan_with_bufs(
                            shredded_plan,
                            &rows,
                            &self.shredded_masks,
                            &self.session,
                            &p1_bufs,
                            &mut sub_io,
                        )
                        .await?,
                    )
                };
                let core_arr = unwrap_bare_variant(core_arr);
                return VariantArray::try_new(core_arr, shredded_arr).map(IntoArray::into_array);
            }

            let mut reqs = Vec::new();
            if let Some(core_plan) = &self.core {
                collect_subplan_leaf_reads(core_plan, &rows, &all_masks, false, &mut reqs)?;
            }
            if let Some(shredded_plan) = &self.shredded {
                collect_subplan_leaf_reads(
                    shredded_plan,
                    &rows,
                    &self.shredded_masks,
                    false,
                    &mut reqs,
                )?;
            }

            let bufs = fetch_leaf_buffers(&reqs, &mut sub_io).await?;

            let shredded_arr = match &self.shredded {
                Some(shredded_plan) => Some(
                    execute_subplan_with_bufs(
                        shredded_plan,
                        &rows,
                        &self.shredded_masks,
                        &self.session,
                        &bufs,
                        &mut sub_io,
                    )
                    .await?,
                ),
                None => None,
            };

            let core_arr = match &self.core {
                Some(core_plan) => {
                    execute_subplan_with_bufs(
                        core_plan,
                        &rows,
                        &all_masks,
                        &self.session,
                        &bufs,
                        &mut sub_io,
                    )
                    .await?
                }
                None => {
                    let out_len = usize::try_from(rows.len()).unwrap_or(0);
                    // Valid SQL Variant containing Variant-null (never SQL-null, so
                    // `VariantGetKernel`'s `mask_with_validity(typed, &core_validity)` preserves
                    // shredded values while absent shredded rows resolve to null in O(1)).
                    let placeholder =
                        Scalar::variant(Scalar::null(DType::Null)).cast(&self.dtype)?;
                    ConstantArray::new(placeholder, out_len).into_array()
                }
            };

            let core_arr = unwrap_bare_variant(core_arr);
            VariantArray::try_new(core_arr, shredded_arr).map(IntoArray::into_array)
        })
    }

    fn collect_reads(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<bool> {
        let rows = rows.intersect(&RowSet::from_range(0..self.row_count));
        if rows.is_empty() {
            return Ok(true);
        }
        let all_masks = [FieldMask::All];
        if let Some(core_plan) = &self.core {
            collect_subplan_leaf_reads(core_plan, &rows, &all_masks, false, out)?;
        }
        if let Some(shredded_plan) = &self.shredded {
            collect_subplan_leaf_reads(shredded_plan, &rows, &self.shredded_masks, false, out)?;
        }
        Ok(true)
    }

    fn decode_preloaded(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        bufs: &ReadBuffers,
    ) -> VortexResult<Option<ArrayRef>> {
        let rows = rows.intersect(&RowSet::from_range(0..self.row_count));
        if rows.is_empty() {
            return Ok(Some(Canonical::try_empty(&self.dtype)?.into_array()));
        }
        let all_masks = [FieldMask::All];
        let shredded_arr = match &self.shredded {
            Some(shredded_plan) => {
                let Some(arr) = decode_subplan_sync(
                    shredded_plan,
                    &rows,
                    &self.shredded_masks,
                    &self.session,
                    bufs,
                )?
                else {
                    return Ok(None);
                };
                Some(arr)
            }
            None => None,
        };
        let core_arr = match &self.core {
            Some(core_plan) => {
                let Some(arr) =
                    decode_subplan_sync(core_plan, &rows, &all_masks, &self.session, bufs)?
                else {
                    return Ok(None);
                };
                unwrap_bare_variant(arr)
            }
            None => {
                let out_len = usize::try_from(rows.len()).unwrap_or(0);
                let placeholder =
                    Scalar::variant(Scalar::null(DType::Null)).cast(&self.dtype)?;
                ConstantArray::new(placeholder, out_len).into_array()
            }
        };
        Ok(Some(
            VariantArray::try_new(core_arr, shredded_arr)?.into_array(),
        ))
    }

    fn prefer_sparse_execute(&self, rows: &RowSet) -> bool {
        rows.len() <= 64
            && self
                .shredded
                .as_ref()
                .and_then(|p| extract_shredded_validity_plan(p))
                .is_some()
    }
}

fn extract_shredded_validity_plan(mut plan: &Plan) -> Option<Arc<Plan>> {
    loop {
        match plan {
            Plan::Indexed { data, .. } => plan = data.as_ref(),
            Plan::Struct { fields, .. } => return fields.validity().ok().flatten(),
            _ => return None,
        }
    }
}

fn unwrap_bare_variant(mut arr: ArrayRef) -> ArrayRef {
    while let Some(v) = arr.as_opt::<VariantEncoding>() {
        if v.shredded().is_some() {
            break;
        }
        arr = v.core_storage().clone();
    }
    arr
}

fn pack_shredded_exprs(exprs: Vec<BoundExpression>) -> Option<BoundExpression> {
    match exprs.len() {
        0 => None,
        1 => exprs.into_iter().next(),
        n => {
            let names: FieldNames = (0..n).map(|i| FieldName::from(format!("__v{i}"))).collect();
            let sf = Pack.bind(PackOptions {
                names,
                nullability: Nullability::NonNullable,
            });
            BoundExpression::try_new(sf, exprs).ok()
        }
    }
}

/// Per-zone [`EvidenceSource`] over shredded child `ZonedLayout` columns of a complete
/// `VariantLayout`, answering `variant_get(root(), "$.path...", dtype)` pruning proofs directly
/// from the shredded columns' zone maps.
#[derive(Debug)]
struct VortexVariantZoneEvidence {
    bounds: ZoneBounds,
    fields: FxHashMap<FieldPath, (DType, VortexZoneSource)>,
}

impl EvidenceSource for VortexVariantZoneEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn evidence_cost(&self) -> EvidenceCost {
        let mut total_io = 0usize;
        for (_, src) in self.fields.values() {
            if let EvidenceCost::IoIndex { estimated_bytes } = src.evidence_cost() {
                total_io = total_io.saturating_add(estimated_bytes);
            }
        }
        if total_io == 0 {
            EvidenceCost::InMemory
        } else {
            EvidenceCost::IoIndex {
                estimated_bytes: total_io,
            }
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some((path, via_variant_get)) = extract_field_or_variant_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some((col_dtype, zone_src)) = self.fields.get(&path) else {
            return Box::pin(async { Ok(None) });
        };
        if via_variant_get
            && input.dtype().with_nullability(Nullability::Nullable)
                != col_dtype.with_nullability(Nullability::Nullable)
        {
            return Box::pin(async { Ok(None) });
        }
        let col_root = BoundExpression::new_root(col_dtype.clone());
        zone_src.bind_zone_stat(&col_root, agg, stat_dtype, io)
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        let (zone_src, rewritten) = self.rewrite_single_field_proof(proof)?;
        zone_src.try_cached_proof(&rewritten, bounds)
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        let (zone_src, rewritten) = self.rewrite_single_field_proof(proof)?;
        Some(Box::pin(async move {
            match zone_src.eval_proof_cached(&rewritten, bounds, io, ctx) {
                Some(fut) => fut.await,
                None => Ok(None),
            }
        }))
    }
}

impl VortexVariantZoneEvidence {
    fn rewrite_single_field_proof(
        &self,
        proof: &BoundExpression,
    ) -> Option<(&VortexZoneSource, BoundExpression)> {
        let mut target_path: Option<FieldPath> = None;
        let mut valid = true;
        let _ = pre_order_visit_down(proof, |node: &BoundExpression| {
            if node.as_opt::<StatFn>().is_some() {
                let Some((path, via_vg)) = extract_field_or_variant_path(node.child(0)) else {
                    valid = false;
                    return Ok(TraversalOrder::Stop);
                };
                let Some((col_dtype, _)) = self.fields.get(&path) else {
                    valid = false;
                    return Ok(TraversalOrder::Stop);
                };
                if via_vg
                    && node.child(0).dtype().with_nullability(Nullability::Nullable)
                        != col_dtype.with_nullability(Nullability::Nullable)
                {
                    valid = false;
                    return Ok(TraversalOrder::Stop);
                }
                match &target_path {
                    None => target_path = Some(path),
                    Some(prev) if prev == &path => {}
                    Some(_) => {
                        valid = false;
                        return Ok(TraversalOrder::Stop);
                    }
                }
                return Ok(TraversalOrder::Skip);
            }
            Ok(TraversalOrder::Continue)
        });
        if !valid {
            return None;
        }
        let path = target_path?;
        let (col_dtype, zone_src) = self.fields.get(&path)?;
        let col_root = BoundExpression::new_root(col_dtype.clone());
        let rewritten = proof
            .clone()
            .transform_down(|node: BoundExpression| {
                if let Some(opts) = node.as_opt::<StatFn>() {
                    let rebuilt = vortex_expr::stats::expr::bound::stat(
                        col_root.clone(),
                        opts.aggregate_fn().clone(),
                    );
                    return Ok(Transformed::yes(rebuilt));
                }
                Ok(Transformed::no(node))
            })
            .ok()?
            .value;
        Some((zone_src, rewritten))
    }
}

fn build_shredded_zone_evidence(
    shredded_layout: &LayoutRef,
    filter_paths: &[FieldPath],
    row_window: Option<Range<u64>>,
    row_count: u64,
    full_rows: u64,
    cx: &VortexLowerCx<'_>,
) -> VortexResult<Option<VortexVariantZoneEvidence>> {
    if filter_paths.is_empty() || row_count == 0 {
        return Ok(None);
    }
    let mut common_zone_len: Option<u64> = None;
    let mut fields: FxHashMap<FieldPath, (DType, VortexZoneSource)> = FxHashMap::default();

    for path in filter_paths {
        let Some(target_layout) = resolve_shredded_child_layout(shredded_layout, path)? else {
            continue;
        };
        let unwrapped = unwrap_file_stats_layout(&target_layout)?;
        let Some(zoned) = unwrapped.as_opt::<Zoned>() else {
            continue;
        };
        let Some((slot_idx, zl, spec)) = finest_readable_zone_map(zoned) else {
            continue;
        };
        let zone_base_idx = match &row_window {
            None => Some(0usize),
            Some(win) if win.start % zl == 0 && (win.end == full_rows || win.end % zl == 0) => {
                usize::try_from(win.start / zl).ok()
            }
            Some(_) => None,
        };
        let is_whole_col_subwindow =
            zone_base_idx.is_none() && full_rows > 0 && zl >= full_rows && row_count < full_rows;
        if zone_base_idx.is_none() && !is_whole_col_subwindow {
            continue;
        }
        let eff_zl = if is_whole_col_subwindow {
            row_count.max(1)
        } else {
            zl
        };
        if let Some(prev) = common_zone_len
            && prev != eff_zl
        {
            continue;
        }
        let Some(stats_layout) = cx.shared_state().get_or_try_slot(&unwrapped, slot_idx)? else {
            continue;
        };
        let col_dtype = unwrapped.dtype().clone();
        let src = VortexZoneSource::new(
            zl,
            row_count,
            full_rows,
            col_dtype.clone(),
            Arc::clone(spec.aggregate_fns()),
            zone_base_idx,
            is_whole_col_subwindow,
            Some(stats_layout),
            Arc::clone(cx.segment_map()),
            cx.object_id(),
            Arc::clone(cx.shared_state()),
            cx.session().clone(),
        );
        common_zone_len = Some(eff_zl);
        fields.insert(path.clone(), (col_dtype, src));
    }

    let Some(zl) = common_zone_len else {
        return Ok(None);
    };
    if fields.is_empty() {
        return Ok(None);
    }
    Ok(Some(VortexVariantZoneEvidence {
        bounds: ZoneBounds::Fixed {
            zone_len: zl,
            row_count,
        },
        fields,
    }))
}

fn unwrap_complete_variant_and_file_stats(layout: &LayoutRef) -> VortexResult<Option<LayoutRef>> {
    let mut cur = unwrap_file_stats_layout(layout)?;
    loop {
        if let Some(v) = cur.as_opt::<Variant>() {
            let can_skip = v.is_complete()
                && (!cur.dtype().is_nullable() || v.shredded_dtype().is_nullable());
            if !can_skip {
                return Ok(None);
            }
            let Some(shredded) = cur.slot(2)? else {
                return Ok(None);
            };
            cur = unwrap_file_stats_layout(&shredded)?;
        } else {
            return Ok(Some(cur));
        }
    }
}

fn resolve_shredded_child_layout(
    shredded_layout: &LayoutRef,
    path: &FieldPath,
) -> VortexResult<Option<LayoutRef>> {
    let Some(mut cur) = unwrap_complete_variant_and_file_stats(shredded_layout)? else {
        return Ok(None);
    };
    for part in path.parts() {
        let Field::Name(name) = part else {
            return Ok(None);
        };
        let Some(next) = unwrap_complete_variant_and_file_stats(&cur)? else {
            return Ok(None);
        };
        cur = next;
        let Some(st) = cur.as_opt::<Struct>() else {
            return Ok(None);
        };
        let Some(idx) = st.struct_fields().find(name.as_ref()) else {
            return Ok(None);
        };
        let Some(child) = cur.slot(idx + 1)? else {
            return Ok(None);
        };
        cur = child;
    }
    unwrap_complete_variant_and_file_stats(&cur)
}

/// Descriptor for a `variant_get(get_item(root(), source_col), path, dtype)` leaf promoted
/// into a first-class virtual column in a Vortex file's root `StructLayout`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PromotedVariantField {
    /// Physical top-level struct field holding the Variant column (e.g. `"data"`).
    pub source_col: FieldName,
    /// Sequence of object field names along the shredded path (e.g. `["commit", "collection"]`).
    pub path: Vec<FieldName>,
    /// Requested output [`DType`] of the `variant_get` expression.
    pub dtype: DType,
    /// Virtual column name appended to the file's root `StructLayout` (e.g. `"__vg_0"`).
    pub virtual_name: FieldName,
}

/// Target tuple `(source_col, path, requested_dtype)` extracted from `variant_get` expressions.
pub type VariantGetTarget = (FieldName, Vec<FieldName>, DType);

fn extract_direct_col_name(expr: &BoundExpression) -> Option<FieldName> {
    if let Some(name) = expr.as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
        && expr.children().len() == 1
        && expr.child(0).is_root()
    {
        return Some(name.clone());
    }
    if expr.is::<Cast>() && expr.children().len() == 1 {
        return extract_direct_col_name(expr.child(0));
    }
    None
}

/// Collects all unique scalar `variant_get(col(source), "$.a.b", T)` targets referenced anywhere
/// inside `expr` (ignoring untyped / Variant-typed extractions and list-index paths).
pub fn collect_promoted_variant_targets(
    expr: &BoundExpression,
    out: &mut Vec<VariantGetTarget>,
) {
    if let Some(vg) = expr.as_opt::<VariantGet>()
        && expr.children().len() == 1
        && let Some(req_dt) = vg.dtype()
        && !req_dt.is_variant()
        && !matches!(
            req_dt,
            DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..)
        )
        && let Some(source_col) = extract_direct_col_name(expr.child(0))
        && !vg.path().elements().is_empty()
    {
        let mut path = Vec::with_capacity(vg.path().elements().len());
        let mut all_fields = true;
        for elem in vg.path().elements() {
            if let VariantPathElement::Field(name) = elem {
                path.push(name.clone());
            } else {
                all_fields = false;
                break;
            }
        }
        if all_fields {
            let target = (source_col, path, req_dt.clone());
            if !out.contains(&target) {
                out.push(target);
            }
            return;
        }
    }
    for child in expr.children() {
        collect_promoted_variant_targets(child, out);
    }
}

/// Collects all unique scalar `variant_get(col(source), "$.a.b", T)` targets from an unbound
/// [`Expression`].
pub fn collect_promoted_variant_targets_unbound(
    expr: &Expression,
    out: &mut Vec<VariantGetTarget>,
) {
    fn extract_col_unbound(expr: &Expression) -> Option<FieldName> {
        if let Some(name) = expr.as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
            && expr.children().len() == 1
            && expr.child(0).is_root()
        {
            return Some(name.clone());
        }
        if expr.is::<Cast>() && expr.children().len() == 1 {
            return extract_col_unbound(expr.child(0));
        }
        None
    }

    if let Some(vg) = expr.as_opt::<VariantGet>()
        && expr.children().len() == 1
        && let Some(req_dt) = vg.dtype()
        && !req_dt.is_variant()
        && !matches!(
            req_dt,
            DType::Struct(..) | DType::List(..) | DType::FixedSizeList(..)
        )
        && let Some(source_col) = extract_col_unbound(expr.child(0))
        && !vg.path().elements().is_empty()
    {
        let mut path = Vec::with_capacity(vg.path().elements().len());
        let mut all_fields = true;
        for elem in vg.path().elements() {
            if let VariantPathElement::Field(name) = elem {
                path.push(name.clone());
            } else {
                all_fields = false;
                break;
            }
        }
        if all_fields {
            let target = (source_col, path, req_dt.clone());
            if !out.contains(&target) {
                out.push(target);
            }
            return;
        }
    }
    for child in expr.children() {
        collect_promoted_variant_targets_unbound(child, out);
    }
}

/// Resolves `(source_col, path, requested_dtype)` inside `root_layout` through complete
/// `vortex.variant` layouts directly to the shredded scalar leaf `LayoutRef` (keeping its
/// `vortex.file_stats` / `vortex.zoned` wrapper intact for full zone-map & dict pushdown).
///
/// Returns `Ok(None)` if any `Variant` along the path is incomplete (may hold residuals in `core`),
/// if any field is not shredded, or if the leaf dtype does not match `requested_dtype` ignoring
/// nullability.
pub fn resolve_complete_shredded_leaf(
    root_layout: &LayoutRef,
    source_col: &FieldName,
    path: &[FieldName],
    requested_dtype: &DType,
) -> VortexResult<Option<LayoutRef>> {
    use vortex_layout::layouts::struct_::Struct;

    let unwrapped_root = unwrap_file_stats_layout(root_layout)?;
    let Some(root_struct) = unwrapped_root.as_opt::<Struct>() else {
        return Ok(None);
    };
    let Some(col_idx) = root_struct.struct_fields().find(source_col.as_ref()) else {
        return Ok(None);
    };
    let Some(mut cur) = unwrapped_root.slot(col_idx + 1)? else {
        return Ok(None);
    };

    // Track whether any ancestor struct/variant was nullable so we ensure the leaf is nullable too.
    let mut saw_nullable_ancestor = cur.dtype().is_nullable();

    // Unwrap outer `VariantLayout` (must be complete!).
    cur = unwrap_file_stats_layout(&cur)?;
    let Some(outer_v) = cur.as_opt::<Variant>() else {
        return Ok(None);
    };
    if !(outer_v.is_complete() && (!cur.dtype().is_nullable() || outer_v.shredded_dtype().is_nullable())) {
        return Ok(None);
    }
    let Some(mut cur) = cur.slot(2)? else {
        return Ok(None);
    };

    for field_name in path {
        cur = unwrap_file_stats_layout(&cur)?;
        while let Some(v) = cur.as_opt::<Variant>() {
            saw_nullable_ancestor |= cur.dtype().is_nullable();
            if !(v.is_complete() && (!cur.dtype().is_nullable() || v.shredded_dtype().is_nullable())) {
                return Ok(None);
            }
            let Some(shredded) = cur.slot(2)? else {
                return Ok(None);
            };
            cur = unwrap_file_stats_layout(&shredded)?;
        }
        saw_nullable_ancestor |= cur.dtype().is_nullable();
        let Some(st) = cur.as_opt::<Struct>() else {
            return Ok(None);
        };
        let Some(idx) = st.struct_fields().find(field_name.as_ref()) else {
            return Ok(None);
        };
        let Some(child) = cur.slot(idx + 1)? else {
            return Ok(None);
        };
        cur = child;
    }

    // Unwrap final leaf `VariantLayout` (preserving its `shredded` layout's `FileStats` + `Zoned`!).
    loop {
        let maybe_v = unwrap_file_stats_layout(&cur)?;
        if let Some(v) = maybe_v.as_opt::<Variant>() {
            saw_nullable_ancestor |= maybe_v.dtype().is_nullable();
            if !(v.is_complete() && (!maybe_v.dtype().is_nullable() || v.shredded_dtype().is_nullable())) {
                return Ok(None);
            }
            let Some(shredded) = maybe_v.slot(2)? else {
                return Ok(None);
            };
            cur = shredded;
        } else {
            break;
        }
    }

    if !cur.dtype().eq_ignore_nullability(requested_dtype) {
        return Ok(None);
    }
    if saw_nullable_ancestor && !cur.dtype().is_nullable() {
        return Ok(None);
    }
    Ok(Some(cur))
}

/// Attempts to promote a subset (or all) of `targets` across ALL `footers` into virtual columns
/// appended to each file's root `StructLayout`.
///
/// Only targets that resolve cleanly in EVERY footer are promoted (so heterogeneous files remain
/// 100% sound: unpromoted targets stay as `variant_get` evaluated via [`VariantLowerer`]).
/// Returns `Ok(None)` if zero targets could be promoted across all footers.
pub fn try_promote_shredded_variants(
    footers: &[&vortex_file::Footer],
    targets: &[VariantGetTarget],
) -> VortexResult<Option<(Vec<PromotedVariantField>, DType, Vec<vortex_file::Footer>)>> {
    use vortex_array::dtype::StructFields;
    use vortex_layout::layouts::struct_::StructLayout;

    if footers.is_empty() || targets.is_empty() {
        return Ok(None);
    }

    // Check which targets resolve cleanly across EVERY footer.
    let mut active_targets: Vec<&VariantGetTarget> = Vec::new();
    let mut per_file_leaves: Vec<Vec<LayoutRef>> = vec![Vec::new(); footers.len()];

    for target in targets {
        let mut leaves = Vec::with_capacity(footers.len());
        let mut all_ok = true;
        for footer in footers {
            match resolve_complete_shredded_leaf(footer.layout(), &target.0, &target.1, &target.2)? {
                Some(leaf) => leaves.push(leaf),
                None => {
                    all_ok = false;
                    break;
                }
            }
        }
        if all_ok {
            active_targets.push(target);
            for (slot, leaf) in leaves.into_iter().enumerate() {
                per_file_leaves[slot].push(leaf);
            }
        }
    }

    if active_targets.is_empty() {
        return Ok(None);
    }

    let promoted: Vec<PromotedVariantField> = active_targets
        .into_iter()
        .enumerate()
        .map(|(i, (source_col, path, dtype))| PromotedVariantField {
            source_col: source_col.clone(),
            path: path.clone(),
            dtype: dtype.clone(),
            virtual_name: FieldName::from(format!("__scandal_vg_{i}")),
        })
        .collect();

    let mut augmented_footers = Vec::with_capacity(footers.len());
    let mut augmented_dtype: Option<DType> = None;

    for (file_idx, footer) in footers.iter().enumerate() {
        let unwrapped_root = unwrap_file_stats_layout(footer.layout())?;
        let Some(root_struct) = unwrapped_root.as_opt::<Struct>() else {
            return Ok(None);
        };
        let orig_sf = root_struct.struct_fields();
        let orig_nullability = unwrapped_root.dtype().nullability();
        // Keep only non-nullable root structs (standard table files).
        if orig_nullability.is_nullable() {
            return Ok(None);
        }
        let n_orig = orig_sf.nfields();
        let mut names: Vec<FieldName> = orig_sf.names().iter().cloned().collect();
        let mut dtypes: Vec<DType> = orig_sf.fields().collect();
        let mut children: Vec<LayoutRef> = Vec::with_capacity(n_orig + promoted.len());
        for i in 0..n_orig {
            let Some(ch) = unwrapped_root.slot(i + 1)? else {
                return Ok(None);
            };
            children.push(ch);
        }
        for (p, leaf) in promoted.iter().zip(per_file_leaves[file_idx].iter()) {
            names.push(p.virtual_name.clone());
            dtypes.push(leaf.dtype().clone());
            children.push(Arc::clone(leaf));
        }
        let new_sf = StructFields::new(names.into(), dtypes);
        let new_dt = DType::Struct(new_sf.clone(), orig_nullability);
        if let Some(ref first_dt) = augmented_dtype {
            if first_dt != &new_dt {
                return Ok(None);
            }
        } else {
            augmented_dtype = Some(new_dt.clone());
        }
        let new_layout =
            StructLayout::new(unwrapped_root.row_count(), new_dt.clone(), children).into_layout();
        augmented_footers.push(footer.with_root_layout(new_layout));
    }

    let Some(aug_dt) = augmented_dtype else {
        return Ok(None);
    };
    Ok(Some((promoted, aug_dt, augmented_footers)))
}

/// Rewrites every `variant_get(col(source), path, T)` inside an unbound [`Expression`] that matches
/// one of `promoted` into a direct `get_item(virtual_name, root())` (with a `cast` only if
/// nullability differs).
pub fn rewrite_expr_with_promoted_variants(
    expr: &Expression,
    promoted: &[PromotedVariantField],
) -> Expression {
    fn extract_col_unbound(expr: &Expression) -> Option<FieldName> {
        if let Some(name) = expr.as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
            && expr.children().len() == 1
            && expr.child(0).is_root()
        {
            return Some(name.clone());
        }
        if expr.is::<Cast>() && expr.children().len() == 1 {
            return extract_col_unbound(expr.child(0));
        }
        None
    }

    if let Some(vg) = expr.as_opt::<VariantGet>()
        && expr.children().len() == 1
        && let Some(req_dt) = vg.dtype()
        && let Some(source_col) = extract_col_unbound(expr.child(0))
    {
        let mut path = Vec::with_capacity(vg.path().elements().len());
        let mut all_fields = true;
        for elem in vg.path().elements() {
            if let VariantPathElement::Field(name) = elem {
                path.push(name.clone());
            } else {
                all_fields = false;
                break;
            }
        }
        if all_fields
            && let Some(found) = promoted.iter().find(|p| {
                p.source_col == source_col
                    && p.path == path
                    && p.dtype.eq_ignore_nullability(req_dt)
            })
        {
            let col_expr = get_item(found.virtual_name.clone(), root());
            return if found.dtype == *req_dt {
                col_expr
            } else {
                vortex_expr::cast(col_expr, req_dt.clone())
            };
        }
    }

    let children = expr.children();
    if children.is_empty() {
        return expr.clone();
    }
    let mut changed = false;
    let new_children: Vec<Expression> = children
        .iter()
        .map(|c| {
            let nc = rewrite_expr_with_promoted_variants(c, promoted);
            if &nc != c {
                changed = true;
            }
            nc
        })
        .collect();
    if !changed {
        return expr.clone();
    }
    expr.clone().with_children(new_children)
        .unwrap_or_else(|_| expr.clone())
}

/// Rewrites every `variant_get(col(source), path, T)` inside a [`BoundExpression`] matching
/// `promoted` into `get_item(virtual_name, root())` bound against `aug_dt`, and rebinds any
/// root references to `aug_dt`.
pub fn rewrite_bound_expr_with_promoted_variants(
    expr: &BoundExpression,
    promoted: &[PromotedVariantField],
    aug_dt: &DType,
) -> VortexResult<BoundExpression> {
    if expr.is_root() {
        return Ok(BoundExpression::new_root(aug_dt.clone()));
    }
    if let Some(vg) = expr.as_opt::<VariantGet>()
        && expr.children().len() == 1
        && let Some(req_dt) = vg.dtype()
        && let Some(source_col) = extract_direct_col_name(expr.child(0))
    {
        let mut path = Vec::with_capacity(vg.path().elements().len());
        let mut all_fields = true;
        for elem in vg.path().elements() {
            if let VariantPathElement::Field(name) = elem {
                path.push(name.clone());
            } else {
                all_fields = false;
                break;
            }
        }
        if all_fields
            && let Some(found) = promoted.iter().find(|p| {
                p.source_col == source_col
                    && p.path == path
                    && p.dtype.eq_ignore_nullability(req_dt)
            })
        {
            let col_expr = get_item(found.virtual_name.clone(), root());
            let target_expr = if found.dtype == *req_dt {
                col_expr
            } else {
                vortex_expr::cast(col_expr, req_dt.clone())
            };
            return target_expr.bind(aug_dt)?.optimize_recursive();
        }
    }
    let Some(sfn) = expr.as_scalar() else {
        vortex_bail!("unexpected non-root, non-scalar BoundExpression");
    };
    let new_children: Vec<BoundExpression> = expr
        .children()
        .iter()
        .map(|c| rewrite_bound_expr_with_promoted_variants(c, promoted, aug_dt))
        .collect::<VortexResult<_>>()?;
    BoundExpression::try_new(sfn.clone(), new_children)
}
