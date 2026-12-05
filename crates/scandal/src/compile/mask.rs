//! Minimal $O(K)$ `FieldMask` & `ColMask` extraction for open `BoundExpression` filters,
//! projections, and aggregates (`GetItem`, `Select`, `ListTransform`, and `DynamicExpression`).

use rustc_hash::FxHashSet;
use vortex_array::dtype::{DType, Field, FieldMask, FieldPath, FieldPathSet};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::traversal::{FoldDownContext, FoldUp, NodeExt, NodeFolderContext};
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};
use vortex_functions::select::Select;

use crate::plan::{AggRequest, ColMask, Emit, FieldId};

/// Minimal column/nested-path masks extracted during Stage 1 compilation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryMasks {
    pub filter_cols: Vec<ColMask>,
    pub project_cols: ColMask,
    pub agg_cols: ColMask,
    pub total_cols: ColMask,
}

impl QueryMasks {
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
                if let Some(explicit) = explicit_project_masks {
                    Self::merge_masks(&mut union_masks, &mut union_all, explicit);
                    (
                        Self::masks_to_col_mask(explicit, root_dt),
                        ColMask::from_indices(Vec::new()),
                    )
                } else {
                    let p_masks = Self::referenced_field_masks(proj_expr);
                    Self::merge_masks(&mut union_masks, &mut union_all, &p_masks);
                    (
                        Self::masks_to_col_mask(&p_masks, root_dt),
                        ColMask::from_indices(Vec::new()),
                    )
                }
            }
            Emit::Aggregate(requests) => {
                let mut a_masks: Vec<FieldMask> = Vec::new();
                let mut a_all = false;
                for req in requests {
                    let r_masks = req.referenced_field_masks();
                    Self::merge_masks(&mut a_masks, &mut a_all, &r_masks);
                }
                Self::merge_masks(&mut union_masks, &mut union_all, &a_masks);
                let agg_cm = if a_all {
                    ColMask::all()
                } else {
                    Self::masks_to_col_mask(&a_masks, root_dt)
                };
                (ColMask::from_indices(Vec::new()), agg_cm)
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
        if let Emit::Aggregate(reqs) = emit {
            for req in reqs {
                if let Some(ref inp) = req.input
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

    fn masks_to_col_mask(masks: &[FieldMask], root_dt: Option<&DType>) -> ColMask {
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

        // Propagate element field paths through `ListTransform(list, (param) -> body)`!
        if let Some(ListTransformOptions::Bound(lambda)) = node
            .as_scalar()
            .and_then(|scalar_fn| scalar_fn.as_opt::<ListTransform>())
            && let Ok(body_paths) = QueryMasks::referenced_field_paths_ordered(lambda.body())
            && let Some(param_name) = lambda.params().names().as_ref().first()
        {
            let mut narrowed = Vec::new();
            for bp in body_paths {
                match bp.parts().split_first() {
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
                        for base in requested {
                            // `requested` stores paths reversed (leaf-first, root-last):
                            // append `rest` reversed, then `Field::ElementType`!
                            let mut rev_parts: Vec<Field> = rest.iter().rev().cloned().collect();
                            rev_parts.push(Field::ElementType);
                            rev_parts.extend(base.parts().iter().cloned());
                            narrowed.push(FieldPath::from(rev_parts));
                        }
                    }
                    Some(_) => {}
                }
            }
            if !narrowed.is_empty() {
                return Ok(FoldDownContext::Continue(narrowed));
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
