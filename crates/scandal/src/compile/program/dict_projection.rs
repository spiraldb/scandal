//! Negative-cost `Plan::Dict` projection pushdown predicates for [`ScanProgram`].

use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{TraversalOrder, pre_order_visit_down};
use vortex_functions::byte_length::ByteLength;
use vortex_functions::is_negative_cost;

use super::ScanProgram;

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
