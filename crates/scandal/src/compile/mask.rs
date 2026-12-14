//! Minimal $O(K)$ `FieldMask` & `ColMask` extraction for open `BoundExpression` filters,
//! projections, and aggregates (`GetItem`, `Select`, `ListTransform`, and `DynamicExpression`),
//! plus depth-arbitrary [`rebind_bound_expr`] for pruned nested `List<Struct>` / `Struct` schemas.

use std::borrow::Cow;

use rustc_hash::FxHashSet;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Field, FieldMask, FieldName, FieldPath, FieldPathSet};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::traversal::{FoldDownContext, FoldUp, NodeExt, NodeFolderContext};
use vortex_expr::{ArrayExprExt, BoundLambda, Expression, Lambda};
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};
use vortex_functions::select::Select;

use crate::plan::{AggRequest, ColMask, Emit, FieldId, FieldMaskOps, UnnestSpec};

/// Partitioned parent and element [`FieldMask`]s extracted for [`Emit::Unnest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnnestMaskSplit {
    /// Virtual input in bound schema order, narrowed to post-filter and projection demand.
    /// Constant expressions may have no root at all.
    pub virtual_input: Option<DType>,
    /// Element-scoped masks needed by `UnnestSpec::element_filter` (`root()` = element).
    pub elem_filter_masks: Vec<FieldMask>,
    /// Element-scoped masks needed by `UnnestSpec::post_filter` + `projection` (`root()` = element).
    pub elem_project_masks: Vec<FieldMask>,
    /// Element-scoped masks in `elem_project_masks` not already decoded in `elem_filter_masks`.
    pub elem_remaining_project_masks: Vec<FieldMask>,
    /// Union of `elem_filter_masks` and `elem_project_masks` (`root()` = element).
    pub elem_total_masks: Vec<FieldMask>,
    /// Root-scoped masks for sibling parent columns referenced by `post_filter` + `projection`.
    pub parent_masks: Vec<FieldMask>,
    /// Physical root-scoped masks covering `parent_masks` plus `list_path` (always marking
    /// `list_path` needed even when `projection` is `pack([])` for `COUNT(*)`).
    pub physical_root_masks: Vec<FieldMask>,
}

/// Minimal column/nested-path masks extracted during Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanMasks {
    pub filter_cols: Vec<ColMask>,
    pub project_cols: ColMask,
    pub agg_cols: ColMask,
    pub total_cols: ColMask,
}

impl ScanMasks {
    /// Computes `filter_cols[i]`, `project_cols`, `agg_cols`, and `total_cols` from open
    /// `BoundExpression` conjuncts and `Emit`.
    #[must_use]
    pub fn compute_for_emit(conjuncts: &[BoundExpression], emit: &Emit) -> Self {
        Self::compute_for_emit_with_explicit_masks(conjuncts, emit, None)
    }

    pub(crate) fn compute_for_emit_with_explicit_masks(
        conjuncts: &[BoundExpression],
        emit: &Emit,
        explicit_project_masks: Option<&[FieldMask]>,
    ) -> Self {
        let root_dt = Self::discover_root_dtype(conjuncts, emit);
        let mut filter_cols = Vec::with_capacity(conjuncts.len());
        let mut union_masks: Vec<FieldMask> = Vec::new();
        let mut union_all = false;

        for c in conjuncts {
            let c_masks = Self::referenced_field_masks(c);
            Self::merge_masks(&mut union_masks, &mut union_all, &c_masks);
            filter_cols.push(Self::masks_to_col_mask(&c_masks, root_dt));
        }

        let (project_cols, agg_cols) = match emit {
            Emit::Project(proj_expr) => {
                // An empty mask names no fields. The projection expression
                // still determines whether the root or its validity is owed.
                // Only the final projection can synthesize an empty required
                // struct. A nested Select still expects its typed input.
                let masks = match explicit_project_masks {
                    Some(masks) if !masks.is_empty() => Cow::Borrowed(masks),
                    _ if proj_expr.as_opt::<Select>().is_some()
                        && proj_expr.child(0).is_root()
                        && !proj_expr.child(0).dtype().is_nullable()
                        && proj_expr
                            .dtype()
                            .as_struct_fields_opt()
                            .is_some_and(|sf| sf.nfields() == 0) =>
                    {
                        Cow::Borrowed(&[][..])
                    }
                    _ => Cow::Owned(Self::referenced_field_masks(proj_expr)),
                };
                Self::merge_masks(&mut union_masks, &mut union_all, &masks);
                (
                    Self::masks_to_col_mask(&masks, root_dt),
                    ColMask::from_indices(Vec::new()),
                )
            }
            Emit::Aggregate(requests) => {
                let a_masks = Self::aggregate_masks(requests);
                Self::merge_masks(&mut union_masks, &mut union_all, &a_masks);
                let agg_cm = Self::masks_to_col_mask(&a_masks, root_dt);
                (ColMask::from_indices(Vec::new()), agg_cm)
            }
            Emit::GroupBy { keys, aggs } => {
                let mut g_masks: Vec<FieldMask> = Vec::new();
                let mut g_all = false;
                for key in keys {
                    let k_masks = Self::referenced_field_masks(key);
                    Self::merge_masks(&mut g_masks, &mut g_all, &k_masks);
                }
                for req in aggs {
                    let r_masks = req.referenced_field_masks();
                    Self::merge_masks(&mut g_masks, &mut g_all, &r_masks);
                }
                Self::merge_masks(&mut union_masks, &mut union_all, &g_masks);
                let gb_cm = if g_all {
                    ColMask::all()
                } else {
                    Self::masks_to_col_mask(&g_masks, root_dt)
                };
                (gb_cm, ColMask::from_indices(Vec::new()))
            }
            Emit::Unnest(spec) => {
                let split = Self::split_unnest_masks(spec);
                Self::merge_masks(&mut union_masks, &mut union_all, &split.physical_root_masks);
                let unnest_cm = Self::masks_to_col_mask(&split.physical_root_masks, root_dt);
                (unnest_cm, ColMask::from_indices(Vec::new()))
            }
        };

        let total_cols = if union_all {
            ColMask::all()
        } else {
            Self::masks_to_col_mask(&union_masks, root_dt)
        };

        Self {
            filter_cols,
            project_cols,
            agg_cols,
            total_cols,
        }
    }

    /// Returns the column selector required on surviving rows (`project_cols` for `Emit::Project`,
    /// `agg_cols` for `Emit::Aggregate`).
    #[inline]
    #[must_use]
    pub const fn decode_cols(&self, is_aggregate: bool) -> &ColMask {
        if is_aggregate {
            &self.agg_cols
        } else {
            &self.project_cols
        }
    }

    /// Returns the active post-filter decode columns.
    #[must_use]
    pub fn project_and_agg_cols(&self, aggregates: &[AggRequest]) -> ColMask {
        if aggregates.is_empty() {
            self.project_cols.clone()
        } else {
            self.agg_cols.clone()
        }
    }

    /// Extracts prefix-minimal [`FieldMask`]s referenced by `expr` in deterministic AST order
    /// using top-down `GetItem`, `Select`, and `ListTransform` provenance narrowing.
    #[must_use]
    pub fn referenced_field_masks(expr: &BoundExpression) -> Vec<FieldMask> {
        let Ok(paths) = Self::referenced_field_paths_ordered(expr) else {
            return vec![FieldMask::All];
        };
        let mut out = Vec::new();
        for fp in paths {
            if fp.is_root() {
                return vec![FieldMask::All];
            }
            out.push(FieldMask::Exact(fp));
        }
        out
    }

    /// Extracts the prefix-minimal [`FieldPathSet`] referenced by `expr`.
    pub fn referenced_field_paths(expr: &BoundExpression) -> VortexResult<FieldPathSet> {
        let ordered = Self::referenced_field_paths_ordered(expr)?;
        let mut set = FieldPathSet::default();
        set.extend(ordered);
        Ok(set)
    }

    fn referenced_field_paths_ordered(expr: &BoundExpression) -> VortexResult<Vec<FieldPath>> {
        let mut collector = ReferencedFieldPaths::default();
        expr.clone()
            .fold_context(&vec![FieldPath::root()], &mut collector)?;
        Ok(collector.finish())
    }

    fn discover_root_dtype<'a>(
        conjuncts: &'a [BoundExpression],
        emit: &'a Emit,
    ) -> Option<&'a DType> {
        if let Emit::Project(proj) = emit
            && let Some(dt) = Self::find_root_in_expr(proj)
        {
            return Some(dt);
        }
        for c in conjuncts {
            if let Some(dt) = Self::find_root_in_expr(c) {
                return Some(dt);
            }
        }
        if let Emit::Unnest(spec) = emit {
            if let Some(pf) = &spec.post_filter
                && let Some(dt) = Self::find_root_in_expr(pf)
            {
                return Some(dt);
            }
            if let Some(dt) = Self::find_root_in_expr(&spec.projection) {
                return Some(dt);
            }
        }
        if let Emit::Aggregate(reqs) = emit {
            for req in reqs {
                if let Some(inp) = &req.input
                    && let Some(dt) = Self::find_root_in_expr(inp)
                {
                    return Some(dt);
                }
            }
        }
        None
    }

    fn find_root_in_expr(expr: &BoundExpression) -> Option<&DType> {
        if expr.is_root() {
            return Some(expr.dtype());
        }
        for child in expr.children() {
            if let Some(dt) = Self::find_root_in_expr(child) {
                return Some(dt);
            }
        }
        None
    }

    fn aggregate_masks<'a>(requests: impl IntoIterator<Item = &'a AggRequest>) -> Vec<FieldMask> {
        let mut masks = Vec::new();
        let mut all = false;
        for request in requests {
            Self::merge_masks(&mut masks, &mut all, &request.referenced_field_masks());
            if all {
                break;
            }
        }
        masks
    }

    pub(crate) fn aggregate_columns<'a>(
        requests: impl IntoIterator<Item = &'a AggRequest>,
        root: &DType,
    ) -> ColMask {
        Self::masks_to_col_mask(&Self::aggregate_masks(requests), Some(root))
    }

    /// Add residual predicates to a narrowed payload, retaining nested paths.
    pub(crate) fn with_filters(
        &self,
        columns: &ColMask,
        root: &DType,
        residuals: impl Iterator<Item = usize>,
    ) -> ColMask {
        let mut masks = columns.to_field_masks(root);
        let mut all = columns.is_all();
        for idx in residuals {
            Self::merge_masks(
                &mut masks,
                &mut all,
                &self.filter_cols[idx].to_field_masks(root),
            );
        }
        Self::masks_to_col_mask(&masks, Some(root))
    }

    fn merge_masks(acc: &mut Vec<FieldMask>, acc_all: &mut bool, incoming: &[FieldMask]) {
        if *acc_all {
            return;
        }
        for m in incoming {
            if m.matches_all() {
                acc.clear();
                acc.push(FieldMask::All);
                *acc_all = true;
                return;
            }
            if !acc.contains(m) {
                acc.push(m.clone());
            }
        }
    }

    /// Computes [`UnnestMaskSplit`] for `spec`, separating `elem_filter_masks`,
    /// `elem_project_masks`, `elem_remaining_project_masks`, `parent_masks`, and physical root
    /// masks (always marking `spec.list_path` needed even on `COUNT(*)` / `pack([])`).
    #[must_use]
    pub fn split_unnest_masks(spec: &UnnestSpec) -> UnnestMaskSplit {
        let lp = spec.list_path.parts();
        let elem_filter_masks = match &spec.element_filter {
            Some(ef) => Self::referenced_field_masks(ef),
            None => Vec::new(),
        };

        let virt_root_dt = spec
            .post_filter
            .as_ref()
            .and_then(Self::find_root_in_expr)
            .or_else(|| Self::find_root_in_expr(&spec.projection));

        let mut virt_masks: Vec<FieldMask> = Vec::new();
        let mut virt_all = false;
        if let Some(pf) = &spec.post_filter {
            let pf_m = Self::referenced_field_masks(pf);
            Self::merge_masks(&mut virt_masks, &mut virt_all, &pf_m);
        }
        let proj_m = Self::referenced_field_masks(&spec.projection);
        Self::merge_masks(&mut virt_masks, &mut virt_all, &proj_m);

        let mut elem_project_masks: Vec<FieldMask> = Vec::new();
        let mut elem_proj_all = false;
        let mut parent_masks: Vec<FieldMask> = Vec::new();
        let mut parent_all = false;

        if virt_all {
            Self::merge_masks(
                &mut elem_project_masks,
                &mut elem_proj_all,
                &[FieldMask::All],
            );
            if let Some(vdt) = virt_root_dt {
                Self::collect_sibling_masks_excluding_list_path(
                    vdt,
                    lp,
                    FieldPath::root(),
                    &mut parent_masks,
                    &mut parent_all,
                );
            }
        } else {
            for vm in &virt_masks {
                let (FieldMask::Exact(fp) | FieldMask::Prefix(fp)) = vm else {
                    continue;
                };
                let parts = fp.parts();
                // At the root every virtual field belongs to the element.
                if parts.starts_with(lp) {
                    let suffix = &parts[lp.len()..];
                    if suffix.is_empty() {
                        Self::merge_masks(
                            &mut elem_project_masks,
                            &mut elem_proj_all,
                            &[FieldMask::All],
                        );
                    } else {
                        Self::merge_masks(
                            &mut elem_project_masks,
                            &mut elem_proj_all,
                            &[FieldMask::Exact(FieldPath::from(suffix.to_vec()))],
                        );
                    }
                } else if lp.starts_with(parts) {
                    Self::merge_masks(
                        &mut elem_project_masks,
                        &mut elem_proj_all,
                        &[FieldMask::All],
                    );
                    if let Some(vdt) = virt_root_dt
                        && let Some(sub_dt) = Self::resolve_dtype_at_parts(vdt, parts)
                    {
                        Self::collect_sibling_masks_excluding_list_path(
                            &sub_dt,
                            &lp[parts.len()..],
                            fp.clone(),
                            &mut parent_masks,
                            &mut parent_all,
                        );
                    }
                } else {
                    Self::merge_masks(&mut parent_masks, &mut parent_all, std::slice::from_ref(vm));
                }
            }
        }

        let mut elem_total_masks: Vec<FieldMask> = Vec::new();
        let mut elem_total_all = false;
        Self::merge_masks(
            &mut elem_total_masks,
            &mut elem_total_all,
            &elem_filter_masks,
        );
        Self::merge_masks(
            &mut elem_total_masks,
            &mut elem_total_all,
            &elem_project_masks,
        );

        let elem_remaining_project_masks = if elem_filter_masks.iter().any(FieldMask::matches_all) {
            Vec::new()
        } else if elem_project_masks.iter().any(FieldMask::matches_all) {
            vec![FieldMask::All]
        } else if elem_filter_masks.is_empty() {
            elem_project_masks.clone()
        } else {
            // We can merge cached struct fields by name, but independently decoded
            // lists may use different offsets and element coordinates. If a list
            // needs any new descendant, decode its entire projected subset together.
            let mut fresh_lists = FxHashSet::default();
            let mut residual = Vec::with_capacity(elem_project_masks.len());
            for mask in &elem_project_masks {
                let needed = !Self::elem_mask_covered_by(&elem_filter_masks, mask);
                if needed && let Some(prefix) = Self::list_boundary(mask) {
                    fresh_lists.insert(prefix);
                }
                residual.push(needed);
            }
            elem_project_masks
                .iter()
                .zip(residual)
                .filter_map(|(mask, needed)| {
                    let decode = needed
                        || Self::list_boundary(mask)
                            .is_some_and(|prefix| fresh_lists.contains(prefix));
                    decode.then(|| mask.clone())
                })
                .collect()
        };

        let mut physical_root_masks: Vec<FieldMask> = Vec::new();
        let mut phys_all = false;
        Self::merge_masks(&mut physical_root_masks, &mut phys_all, &parent_masks);
        if elem_total_masks.is_empty() {
            let list_req = if spec.list_path.is_root() {
                FieldMask::All
            } else {
                FieldMask::Exact(spec.list_path.clone())
            };
            Self::merge_masks(&mut physical_root_masks, &mut phys_all, &[list_req]);
        } else if elem_total_masks.iter().any(FieldMask::matches_all) {
            let mut full_elem_parts = lp.to_vec();
            full_elem_parts.push(Field::ElementType);
            Self::merge_masks(
                &mut physical_root_masks,
                &mut phys_all,
                &[FieldMask::Exact(FieldPath::from(full_elem_parts))],
            );
        } else {
            for em in &elem_total_masks {
                if let FieldMask::Exact(efp) | FieldMask::Prefix(efp) = em {
                    let mut full_parts = Vec::with_capacity(lp.len() + 1 + efp.parts().len());
                    full_parts.extend_from_slice(lp);
                    full_parts.push(Field::ElementType);
                    full_parts.extend_from_slice(efp.parts());
                    Self::merge_masks(
                        &mut physical_root_masks,
                        &mut phys_all,
                        &[FieldMask::Exact(FieldPath::from(full_parts))],
                    );
                }
            }
        }

        UnnestMaskSplit {
            virtual_input: virt_root_dt.map(|dt| FieldMaskOps::project_dtype(dt, &virt_masks)),
            elem_filter_masks,
            elem_project_masks,
            elem_remaining_project_masks,
            elem_total_masks,
            parent_masks,
            physical_root_masks,
        }
    }

    fn list_boundary(mask: &FieldMask) -> Option<&[Field]> {
        let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = mask else {
            return None;
        };
        let parts = path.parts();
        let idx = parts
            .iter()
            .position(|field| matches!(field, Field::ElementType))?;
        Some(&parts[..idx])
    }

    fn elem_mask_covered_by(filter_masks: &[FieldMask], pm: &FieldMask) -> bool {
        let (FieldMask::Exact(pfp) | FieldMask::Prefix(pfp)) = pm else {
            return false;
        };
        filter_masks.iter().any(|fm| match fm {
            FieldMask::All => true,
            FieldMask::Exact(ffp) | FieldMask::Prefix(ffp) => {
                ffp.parts().len() <= pfp.parts().len() && pfp.parts().starts_with(ffp.parts())
            }
        })
    }

    fn resolve_dtype_at_parts(cur: &DType, parts: &[Field]) -> Option<DType> {
        let Some((first, rest)) = parts.split_first() else {
            return Some(cur.clone());
        };
        let Field::Name(fname) = first else {
            return None;
        };
        let child = cur.as_struct_fields_opt()?.field(fname)?;
        Self::resolve_dtype_at_parts(&child, rest)
    }

    fn collect_sibling_masks_excluding_list_path(
        cur: &DType,
        rem_lp: &[Field],
        prefix: FieldPath,
        out: &mut Vec<FieldMask>,
        out_all: &mut bool,
    ) {
        let Some((Field::Name(target_name), rest_lp)) = rem_lp.split_first() else {
            return;
        };
        let Some(sf) = cur.as_struct_fields_opt() else {
            return;
        };
        for idx in 0..sf.nfields() {
            let Some(fname) = sf.field_name(idx) else {
                continue;
            };
            let next_prefix = prefix.clone().push(fname.clone());
            if fname != target_name {
                Self::merge_masks(out, out_all, &[FieldMask::Exact(next_prefix)]);
            } else if !rest_lp.is_empty()
                && let Some(child_dt) = sf.field_by_index(idx)
            {
                Self::collect_sibling_masks_excluding_list_path(
                    &child_dt,
                    rest_lp,
                    next_prefix,
                    out,
                    out_all,
                );
            }
        }
    }

    pub(crate) fn masks_to_col_mask(masks: &[FieldMask], root_dt: Option<&DType>) -> ColMask {
        if masks.is_empty() {
            return ColMask::from_indices(Vec::new());
        }
        if masks.iter().any(FieldMask::matches_all) {
            return ColMask::all();
        }
        // When every mask is a single-step top-level struct field `Field::Name(col)` and `root_dt`
        // is `DType::Struct`, represent as fast sorted `FieldId` indices while preserving `ColMask::Masks`
        // whenever nested multi-step paths (`a.b`, `items.<elem>.f_7`) are present!
        if let Some(DType::Struct(sf, _)) = root_dt {
            let mut ids = Vec::with_capacity(masks.len());
            let mut all_top_level = true;
            for m in masks {
                match m {
                    FieldMask::Exact(fp) | FieldMask::Prefix(fp) => match fp.parts() {
                        [Field::Name(name)] => {
                            if let Some(idx) = sf.find(name) {
                                ids.push(FieldId(idx));
                            } else {
                                all_top_level = false;
                                break;
                            }
                        }
                        _ => {
                            all_top_level = false;
                            break;
                        }
                    },
                    FieldMask::All => {
                        return ColMask::all();
                    }
                }
            }
            if all_top_level {
                return ColMask::from_indices(ids);
            }
        }
        ColMask::from_masks(masks.to_vec())
    }
}

#[derive(Default)]
struct ReferencedFieldPaths {
    ordered: Vec<FieldPath>,
    seen: FxHashSet<FieldPath>,
}

impl ReferencedFieldPaths {
    fn insert_path(&mut self, path: FieldPath) {
        if self.seen.insert(path.clone()) {
            self.ordered.push(path);
        }
    }

    fn finish(self) -> Vec<FieldPath> {
        // Keep prefix-minimal paths in deterministic first-seen AST order:
        // drop any path `p` when a strictly shorter prefix of `p` is also present.
        let all = self.ordered;
        let mut minimal = Vec::with_capacity(all.len());
        for p in &all {
            let p_parts = p.parts();
            let covered_by_shorter = all.iter().any(|other| {
                let o_parts = other.parts();
                o_parts.len() < p_parts.len() && p_parts.starts_with(o_parts)
            });
            if !covered_by_shorter {
                minimal.push(p.clone());
            }
        }
        minimal
    }
}

impl NodeFolderContext for ReferencedFieldPaths {
    type NodeTy = BoundExpression;
    type Result = ();
    type Context = Vec<FieldPath>;

    fn visit_down(
        &mut self,
        requested: &Self::Context,
        node: &BoundExpression,
    ) -> VortexResult<FoldDownContext<Self::Context, ()>> {
        if node.is_root() {
            for path in requested {
                self.insert_path(FieldPath::from_iter(path.parts().iter().rev().cloned()));
            }
            return Ok(FoldDownContext::Skip(()));
        }

        if let Some(field_name) = node
            .as_scalar()
            .and_then(|scalar_fn| scalar_fn.as_opt::<GetItem>())
        {
            let appended = requested
                .iter()
                .map(|path| path.clone().push(Field::Name(field_name.clone())))
                .collect();
            return Ok(FoldDownContext::Continue(appended));
        }

        if let Some(selection) = node
            .as_scalar()
            .and_then(|scalar_fn| scalar_fn.as_opt::<Select>())
        {
            let child_fields = node.children()[0]
                .dtype()
                .as_struct_fields_opt()
                .ok_or_else(|| vortex_err!("Select child is not a struct"))?;
            let included_fields = selection.normalize_to_included_fields(child_fields.names())?;
            // Even an empty struct projection inherits its parent's validity.
            if included_fields.is_empty() {
                return Ok(FoldDownContext::Continue(vec![FieldPath::root()]));
            }

            let mut narrowed = Vec::with_capacity(requested.len());
            for path in requested {
                if path.is_root() {
                    narrowed.extend(included_fields.iter().cloned().map(FieldPath::from_name));
                } else if let Some(Field::Name(field_name)) = path.parts().last()
                    && included_fields
                        .iter()
                        .any(|included| included == field_name)
                {
                    narrowed.push(path.clone());
                }
            }

            if narrowed.is_empty() {
                return Ok(FoldDownContext::Skip(()));
            }
            return Ok(FoldDownContext::Continue(narrowed));
        }

        // Propagate element field paths through `ListTransform(list, (param) -> body)` at arbitrary
        // nesting depth, including chained `ListTransform(ListTransform(...))` where `requested`
        // already narrows the output element!
        if let Some(ListTransformOptions::Bound(lambda)) = node
            .as_scalar()
            .and_then(|scalar_fn| scalar_fn.as_opt::<ListTransform>())
            && let Some(param_name) = lambda.params().names().as_ref().first()
        {
            let mut body_requested = Vec::with_capacity(requested.len());
            for base in requested {
                if base.is_root() {
                    body_requested.clear();
                    body_requested.push(FieldPath::root());
                    break;
                }
                if let Some((Field::ElementType, rest)) = base.parts().split_last() {
                    body_requested.push(FieldPath::from(rest.to_vec()));
                } else {
                    body_requested.clear();
                    body_requested.push(FieldPath::root());
                    break;
                }
            }
            let mut body_collector = ReferencedFieldPaths::default();
            if lambda
                .body()
                .clone()
                .fold_context(&body_requested, &mut body_collector)
                .is_ok()
            {
                let body_paths = body_collector.finish();
                let mut narrowed = Vec::new();
                for program in body_paths {
                    match program.parts().split_first() {
                        None => {
                            narrowed.clear();
                            narrowed.push(FieldPath::root());
                            break;
                        }
                        Some((Field::Name(first), rest)) if first == param_name => {
                            if rest.is_empty() {
                                narrowed.clear();
                                narrowed.push(FieldPath::root());
                                break;
                            }
                            // `requested` stores paths reversed (leaf-first, root-last):
                            // emit `rest` reversed followed by `Field::ElementType`!
                            let mut rev_parts: Vec<Field> = rest.iter().rev().cloned().collect();
                            rev_parts.push(Field::ElementType);
                            narrowed.push(FieldPath::from(rev_parts));
                        }
                        Some(_) => {}
                    }
                }
                if !narrowed.is_empty() {
                    return Ok(FoldDownContext::Continue(narrowed));
                }
            }
        }

        Ok(FoldDownContext::Continue(vec![FieldPath::root()]))
    }

    fn visit_up(
        &mut self,
        _node: BoundExpression,
        _requested: &Self::Context,
        _children: Vec<()>,
    ) -> VortexResult<FoldUp<()>> {
        Ok(FoldUp::Continue(()))
    }
}

/// Rebinds `expr` to `target_dtype` whenever nested `FieldMask` pruning (e.g. `Plan::List`
/// element struct pruning) narrowed the decoded array's `DType` relative to the full schema that
/// `expr` was originally bound against.
///
/// Fast-paths with zero allocations (`Cow::Borrowed`) when `expr` contains no `ListTransform`
/// (scalar functions without bound lambdas do not assert exact unreferenced sibling fields on
/// `Root`) or when `expr.is_root_bound_to(target_dtype)`.
pub fn rebind_bound_expr<'a>(
    expr: &'a BoundExpression,
    target_dtype: &DType,
) -> VortexResult<Cow<'a, BoundExpression>> {
    if !expr.contains::<ListTransform>().unwrap_or(false) || expr.is_root_bound_to(target_dtype) {
        return Ok(Cow::Borrowed(expr));
    }
    Ok(Cow::Owned(rebind_bound_expr_inner(expr, target_dtype)?))
}

/// Applies `expr` to `array`, transparently rebinding any nested `ListTransform` lambdas when
/// `array.dtype()` was pruned by deep `FieldMask` pushdown.
pub fn apply_bound_rebound(array: ArrayRef, expr: &BoundExpression) -> VortexResult<ArrayRef> {
    let bound = rebind_bound_expr(expr, array.dtype())?;
    array.apply_bound(&bound)
}

/// Unconditionally rebinds `expr`'s root `DType` (and any nested `ListTransform` lambdas)
/// onto `target_dtype` once at compile time.
pub(crate) fn rebind_bound_expr_to_dtype(
    expr: &BoundExpression,
    target_dtype: &DType,
) -> VortexResult<BoundExpression> {
    rebind_bound_expr_inner(expr, target_dtype)
}

fn rebind_bound_expr_inner(
    expr: &BoundExpression,
    target_dtype: &DType,
) -> VortexResult<BoundExpression> {
    if expr.is_root() {
        return Ok(BoundExpression::new_root(target_dtype.clone()));
    }
    let children: Vec<BoundExpression> = expr
        .children()
        .iter()
        .map(|c| rebind_bound_expr_inner(c, target_dtype))
        .collect::<VortexResult<_>>()?;
    let scalar_fn = expr
        .as_scalar()
        .ok_or_else(|| vortex_err!("Expected scalar node in rebind_bound_expr"))?;

    if let Some(ListTransformOptions::Bound(bound_lambda)) = scalar_fn.as_opt::<ListTransform>()
        && let Some(DType::List(elem_dt, _)) = children.first().map(BoundExpression::dtype)
        && !bound_lambda.is_bound_to(std::slice::from_ref(elem_dt.as_ref()))
    {
        let unbound_lambda = unbind_bound_lambda(bound_lambda)?;
        let rebound_sf = ListTransform.bind(ListTransformOptions::Lambda(unbound_lambda));
        return BoundExpression::try_new(rebound_sf, children);
    }

    BoundExpression::try_new(scalar_fn.clone(), children)
}

fn unbind_bound_lambda(bound_lambda: &BoundLambda) -> VortexResult<Lambda> {
    let param_names = bound_lambda.params().names();
    let body = unbind_lambda_body(bound_lambda.body(), param_names.as_ref())?;
    Lambda::new(param_names.iter().cloned(), body)
}

fn unbind_lambda_body(expr: &BoundExpression, params: &[FieldName]) -> VortexResult<Expression> {
    if expr.is_root() {
        return Ok(Expression::Root);
    }
    if let Some(field_name) = expr.as_opt::<GetItem>()
        && expr.children().len() == 1
        && expr.child(0).is_root()
        && params.contains(field_name)
    {
        return Ok(vortex_expr::var(field_name.clone()));
    }
    let children: Vec<Expression> = expr
        .children()
        .iter()
        .map(|c| unbind_lambda_body(c, params))
        .collect::<VortexResult<_>>()?;
    let scalar_fn = expr
        .as_scalar()
        .ok_or_else(|| vortex_err!("Expected scalar node in unbind_lambda_body"))?;
    if let Some(ListTransformOptions::Bound(inner)) = scalar_fn.as_opt::<ListTransform>() {
        let inner_lambda = unbind_bound_lambda(inner)?;
        return Expression::try_new(
            ListTransform.bind(ListTransformOptions::Lambda(inner_lambda)),
            children,
        );
    }
    Expression::try_new(scalar_fn.clone(), children)
}
