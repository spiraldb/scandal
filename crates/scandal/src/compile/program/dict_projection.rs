//! Negative-cost `Plan::Dict` projection pushdown analysis for [`ScanProgram`].

use rustc_hash::FxHashSet;
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{TraversalOrder, pre_order_visit_down};
use vortex_functions::byte_length::ByteLength;
use vortex_functions::is_negative_cost;
use vortex_functions::select::{FieldSelection, Select};

use crate::compile::dict_pushdown::DictPushdownCompiler;
use crate::compile::mask::ScanMasks;
use crate::compile::stats_expr::CompiledConjunct;
use crate::plan::{Emit, Field, FieldId, FieldMask, FieldMaskOps, FieldPath};

use super::ScanProgram;

impl ScanProgram {
    /// Returns `true` if `Plan::Dict` `values` for top-level `field` should be eagerly
    /// canonicalized via `CanonicalSlots` (i.e. `false` when `field` is only consumed via
    /// negative-cost safe pushdown projection subexpressions such as `byte_length`).
    #[inline]
    #[must_use]
    pub fn should_canonicalize_dict_field(&self, field: FieldId) -> bool {
        !self.dict_pushdown_only_cols.contains(&field)
    }

    /// Returns `true` if `Plan::Dict` `values` at `path` should be eagerly canonicalized via
    /// `CanonicalSlots` (`false` when `path` is only consumed via negative-cost safe pushdown
    /// projection subexpressions at any struct nesting depth).
    #[inline]
    #[must_use]
    pub fn should_canonicalize_dict_path(&self, path: &FieldPath) -> bool {
        !self.dict_pushdown_only_paths.contains(path)
    }

    /// Returns `true` if any column or nested path in this program skips eager `Dict::values`
    /// canonicalization in favor of pushdown projection evaluation.
    #[inline]
    #[must_use]
    pub fn has_dict_projection_pushdown(&self) -> bool {
        !self.dict_pushdown_only_paths.is_empty()
    }

    /// Mirrors `v1` `DictReader::is_safe_on_values`: returns `true` when evaluating `node` on all
    /// dictionary `values` (`0..D`) is infallible and (when `nullable_codes` is `true`) null-strict.
    #[must_use]
    pub fn is_safe_dict_values_node(node: &BoundExpression, nullable_codes: bool) -> bool {
        let Some(scalar_fn) = node.as_scalar() else {
            return true;
        };
        let signature = scalar_fn.signature();
        if nullable_codes && !signature.is_strict() {
            return false;
        }
        if signature.is_infallible() {
            return true;
        }
        if scalar_fn.is::<Cast>() && !node.children().is_empty() {
            let child = node.child(0);
            let from = child.dtype();
            let to = node.dtype();
            let null_safe = to.is_nullable() || !from.is_nullable();
            let byte_len_int64_safe = child.as_opt::<ByteLength>().is_some()
                && matches!(to, DType::Primitive(PType::I64 | PType::U64, _));
            return null_safe && (cast_is_infallible_for_values(from, to) || byte_len_int64_safe);
        }
        false
    }

    /// Returns `true` when a single-column expression `col_expr` (where `root()` is the column)
    /// contains at least one negative-cost scalar function (`byte_length`, `ext_storage`, nested
    /// `get_item`), references `root()`, contains no `row_idx`, and every node in `col_expr`
    /// passes [`Self::is_safe_dict_values_node`].
    #[must_use]
    pub fn is_dict_pushable_col_expr(col_expr: &BoundExpression, nullable_codes: bool) -> bool {
        if col_expr.is_root() || col_expr.is::<Literal>() {
            return false;
        }
        let mut refs_root = false;
        let mut has_neg_cost = false;
        let mut all_safe = true;
        let _ = pre_order_visit_down(col_expr, |node: &BoundExpression| {
            if node.is_root() {
                refs_root = true;
                return Ok(TraversalOrder::Continue);
            }
            if let Some(sf) = node.as_scalar() {
                if sf.id().as_ref() == "vortex.row_idx" {
                    all_safe = false;
                    return Ok(TraversalOrder::Stop);
                }
                if !sf.is::<Literal>() && is_negative_cost(sf.id()) {
                    has_neg_cost = true;
                }
            }
            if !Self::is_safe_dict_values_node(node, nullable_codes) {
                all_safe = false;
                return Ok(TraversalOrder::Stop);
            }
            Ok(TraversalOrder::Continue)
        });
        refs_root && has_neg_cost && all_safe
    }

    pub(super) fn compute_dict_pushdown_only_paths(
        emit: &Emit,
        conjuncts: &[CompiledConjunct],
    ) -> (FxHashSet<FieldPath>, FxHashSet<FieldId>) {
        let Emit::Project(proj_expr) = emit else {
            return (FxHashSet::default(), FxHashSet::default());
        };
        let Some(root_dt) = Self::find_expr_root_dtype(proj_expr) else {
            return (FxHashSet::default(), FxHashSet::default());
        };
        let mut pushable = FxHashSet::default();
        let mut non_pushable = FxHashSet::default();
        Self::collect_dict_path_usage(proj_expr, &mut pushable, &mut non_pushable);
        if pushable.is_empty() {
            return (FxHashSet::default(), FxHashSet::default());
        }
        for conj in conjuncts {
            if conj.single_path_expr.is_none() {
                for mask in ScanMasks::referenced_field_masks(&conj.eval) {
                    match mask {
                        FieldMask::All => {
                            Self::mark_non_pushable_subtree(
                                &FieldPath::root(),
                                root_dt,
                                &mut non_pushable,
                            );
                        }
                        FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                            let parts = fp.parts();
                            for k in 1..parts.len() {
                                non_pushable.insert(FieldPath::from(parts[..k].to_vec()));
                            }
                            if let Some(sub_dt) = Self::resolve_path_dtype(root_dt, &fp) {
                                Self::mark_non_pushable_subtree(&fp, &sub_dt, &mut non_pushable);
                            } else {
                                non_pushable.insert(fp);
                            }
                        }
                    }
                }
            }
        }
        pushable.retain(|p| !non_pushable.contains(p));
        let mut cols = FxHashSet::default();
        match root_dt {
            DType::Struct(sf, _) => {
                for fp in &pushable {
                    if let [Field::Name(name)] = fp.parts()
                        && let Some(idx) = sf.find(name)
                    {
                        cols.insert(FieldId(idx));
                    }
                }
            }
            _ => {
                if pushable.contains(&FieldPath::root()) {
                    cols.insert(FieldId(0));
                }
            }
        }
        (pushable, cols)
    }

    fn resolve_path_dtype(root_dt: &DType, path: &FieldPath) -> Option<DType> {
        let mut cur = root_dt.clone();
        for part in path.parts() {
            let Field::Name(name) = part else {
                return None;
            };
            let sf = cur.as_struct_fields_opt()?;
            let idx = sf.find(name)?;
            cur = sf.field_by_index(idx)?;
        }
        Some(cur)
    }

    fn mark_non_pushable_subtree(
        base: &FieldPath,
        dtype: &DType,
        non_pushable: &mut FxHashSet<FieldPath>,
    ) {
        non_pushable.insert(base.clone());
        if let DType::Struct(sf, _) = dtype {
            for (idx, fname) in sf.names().iter().enumerate() {
                let child_fp = base.clone().push(Field::Name(fname.clone()));
                if let Some(ft) = sf.field_by_index(idx) {
                    Self::mark_non_pushable_subtree(&child_fp, &ft, non_pushable);
                } else {
                    non_pushable.insert(child_fp);
                }
            }
        }
    }

    fn collect_dict_path_usage(
        node: &BoundExpression,
        pushable: &mut FxHashSet<FieldPath>,
        non_pushable: &mut FxHashSet<FieldPath>,
    ) {
        if let Some(FieldSelection::Include(fields)) = node.as_opt::<Select>()
            && node.children().len() == 1
            && let Some(base_fp) = FieldMaskOps::pure_field_path(node.child(0))
        {
            let base_parts = base_fp.parts();
            for k in 1..=base_parts.len() {
                pushable.insert(FieldPath::from(base_parts[..k].to_vec()));
            }
            let child_sf = node.child(0).dtype().as_struct_fields_opt();
            for fname in fields.iter() {
                let sub_fp = base_fp.clone().push(Field::Name(fname.clone()));
                if let Some(sf) = child_sf
                    && let Some(idx) = sf.find(fname)
                    && let Some(ft) = sf.field_by_index(idx)
                {
                    Self::mark_non_pushable_subtree(&sub_fp, &ft, non_pushable);
                } else {
                    non_pushable.insert(sub_fp);
                }
            }
            return;
        }
        if let Some((fp, col_expr)) = DictPushdownCompiler::rewrite_single_field_path(node) {
            if Self::is_dict_pushable_col_expr(&col_expr, true) {
                let parts = fp.parts();
                for k in 1..parts.len() {
                    pushable.insert(FieldPath::from(parts[..k].to_vec()));
                }
                pushable.insert(fp);
                return;
            }
            if col_expr.is_root() {
                let parts = fp.parts();
                for k in 1..parts.len() {
                    pushable.insert(FieldPath::from(parts[..k].to_vec()));
                }
                Self::mark_non_pushable_subtree(&fp, node.dtype(), non_pushable);
                return;
            }
        }
        for child in node.children() {
            Self::collect_dict_path_usage(child, pushable, non_pushable);
        }
    }
}
