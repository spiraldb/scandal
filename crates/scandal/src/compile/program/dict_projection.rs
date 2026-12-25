//! Negative-cost `Plan::Dict` projection pushdown predicates and precompiled table for [`ScanProgram`].

use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
use vortex_functions::byte_length::ByteLength;
use vortex_functions::is_negative_cost;

use super::ScanProgram;
use crate::compile::dict_pushdown::DictPushdownCompiler;
use crate::plan::{Field, FieldPath};

/// Precompiled single-path target for pushing a projection subtree through a `DictArray`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompiledDictTarget {
    /// Path from root to the leaf field referenced by this subtree.
    pub(crate) field_path: FieldPath,
    /// Expression rooted at the leaf field (for when the leaf itself is a `DictArray`).
    pub(crate) leaf_expr: BoundExpression,
    pub(crate) leaf_pushable_nullable: bool,
    pub(crate) leaf_pushable_non_nullable: bool,
}

impl CompiledDictTarget {
    /// Returns whether `leaf_expr` is pushable for the given code nullability.
    #[inline]
    #[must_use]
    pub(crate) const fn leaf_pushable(&self, nullable_codes: bool) -> bool {
        if nullable_codes {
            self.leaf_pushable_nullable
        } else {
            self.leaf_pushable_non_nullable
        }
    }

    /// Rewraps `leaf_expr` around an intermediate `DictArray` at `idx_in_path` along `field_path`.
    /// Only invoked on the rare nested-dict-struct path.
    pub(crate) fn rewrap_intermediate(
        &self,
        idx_in_path: usize,
        dict_dtype: &DType,
    ) -> Option<BoundExpression> {
        let mut sub_expr = BoundExpression::new_root(dict_dtype.clone());
        for rem in &self.field_path.parts()[idx_in_path..] {
            let Field::Name(fname) = rem else {
                return None;
            };
            sub_expr = BoundExpression::try_new(GetItem.bind(fname.clone()), [sub_expr]).ok()?;
        }
        self.leaf_expr
            .clone()
            .transform_down(|n| {
                if n.is_root() {
                    // The inserted path has its own root.
                    return Ok(Transformed {
                        order: TraversalOrder::Skip,
                        ..Transformed::yes(sub_expr.clone())
                    });
                }
                Ok(Transformed::no(n))
            })
            .ok()
            .map(Transformed::into_inner)
    }
}

/// Precompiled per-node dict-pushdown table aligned 1-to-1 with a projection [`BoundExpression`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DictProjectionNode {
    pub(crate) target: Option<CompiledDictTarget>,
    /// `true` iff this node or any descendant can potentially push down into a `DictArray`.
    pub(crate) any_pushable_in_subtree: bool,
    pub(crate) children: Box<[DictProjectionNode]>,
}

impl DictProjectionNode {
    /// Compiles a projection expression once into a static dict-pushdown lookup table.
    #[must_use]
    pub(crate) fn compile(node: &BoundExpression) -> Self {
        let target =
            DictPushdownCompiler::rewrite_single_field_path(node).and_then(|(fp, leaf_expr)| {
                let leaf_pushable_nullable =
                    ScanProgram::is_dict_pushable_col_expr(&leaf_expr, true);
                let leaf_pushable_non_nullable =
                    ScanProgram::is_dict_pushable_col_expr(&leaf_expr, false);
                // Nested paths (`parts.len() > 1`) can also trigger negative-cost `GetItem`
                // pushdown if an intermediate struct along `fp` is itself dictionary-encoded.
                let may_push = leaf_pushable_non_nullable || fp.parts().len() > 1;
                may_push.then_some(CompiledDictTarget {
                    field_path: fp,
                    leaf_expr,
                    leaf_pushable_nullable,
                    leaf_pushable_non_nullable,
                })
            });
        let children: Box<[Self]> = node.children().iter().map(Self::compile).collect();
        let any_pushable_in_subtree =
            target.is_some() || children.iter().any(|child| child.any_pushable_in_subtree);
        Self {
            target,
            any_pushable_in_subtree,
            children,
        }
    }
}

impl ScanProgram {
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
}
