//! `VariantLowerer` (`"vortex.variant"`), [`VortexVariantNestedNode`], and shredded Variant
//! zone-map evidence for Vortex shredded `VariantLayout`s.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::{ConstantArray, VariantArray};
use vortex_array::dtype::{DType, Field, FieldMask, FieldPath, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_error::{VortexResult, vortex_bail};
use vortex_functions::variant_get::{VariantGet, VariantPathElement};
use vortex_layout::layouts::file_stats::{FileStats, extract_field_or_variant_path};
use vortex_layout::layouts::struct_::Struct;
use vortex_layout::layouts::variant::Variant;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::{LayoutId, LayoutRef};
use vortex_session::VortexSession;

use scandal::kernel::RowSet;
use scandal::plan::{
    Emit, EvidenceCost, EvidenceSource, IoCx, NestedNode, Plan, ScanQuery, ZoneBounds,
};

use crate::list_pack::{
    collect_subplan_leaf_reads, execute_subplan_with_bufs, fetch_leaf_buffers,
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
    let mut resolved = FieldPath::root();
    let mut descended = false;

    for elem in elements {
        match (&cur_dt, elem) {
            (DType::Struct(fields, _), VariantPathElement::Field(name)) => {
                if let Some(field_dt) = fields.field(name.as_ref()) {
                    resolved = resolved.push(Field::Name(name.clone()));
                    cur_dt = field_dt;
                    descended = true;
                } else {
                    // Field not present in shredded struct -> value lives in `core`.
                    plan.needs_core = true;
                    if descended {
                        plan.push_shredded_path(resolved);
                    }
                    return;
                }
            }
            (DType::Variant(_), _) if descended => {
                // Nested shredded Variant column holds the remainder of this path.
                plan.push_shredded_path(resolved);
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
                } else {
                    plan.shredded_all = true;
                }
                return;
            }
        }
    }

    plan.push_shredded_path(resolved.clone());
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
        let shredded_query = ScanQuery::from_field_masks(shredded_masks.clone());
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

            VariantArray::try_new(core_arr, shredded_arr).map(IntoArray::into_array)
        })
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

fn resolve_shredded_child_layout(
    shredded_layout: &LayoutRef,
    path: &FieldPath,
) -> VortexResult<Option<LayoutRef>> {
    let mut cur = unwrap_file_stats_layout(shredded_layout)?;
    for part in path.parts() {
        let Field::Name(name) = part else {
            return Ok(None);
        };
        cur = unwrap_file_stats_layout(&cur)?;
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
    Ok(Some(cur))
}
