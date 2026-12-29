//! Null-strict infallible single-column `Plan::Dict` pushdown eligibility over `BoundExpression`.

use vortex_array::dtype::{DType, Field, FieldName, FieldPath};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::cast::{Cast, cast_is_infallible_for_values};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
/// Checks whether a [`BoundExpression`] is eligible for `Plan::Dict` value pushdown, and rewrites
/// single-column / single-field-path predicates from struct root (`$.a.b.col`) to target root (`$`).
#[derive(Debug, Default)]
pub struct DictPushdownCompiler;

impl DictPushdownCompiler {
    /// If `expr` references a single non-empty [`FieldPath`] prefix across all `Root` accesses
    /// (either `$.f_1...f_k` on a `DType::Struct` root, or `$` directly as `FieldPath::root()` on
    /// a single-column non-struct root), returns `(FieldPath, target_rooted_expr)` with every
    /// occurrence of that `GetItem` chain replaced by `BoundExpression::new_root(target_dtype)`.
    #[must_use]
    pub fn rewrite_single_field_path(
        expr: &BoundExpression,
    ) -> Option<(FieldPath, BoundExpression)> {
        let root_dt = Self::find_root_dtype(expr)?;
        match root_dt {
            DType::Struct(..) => {
                let mut chains: Vec<Vec<FieldName>> = Vec::new();
                if !Self::collect_maximal_root_chains(expr, &mut chains) || chains.is_empty() {
                    return None;
                }
                let first = &chains[0];
                let common_len = chains[1..].iter().fold(first.len(), |len, c| {
                    first[..len]
                        .iter()
                        .zip(c.iter())
                        .take_while(|(a, b)| a == b)
                        .count()
                });
                if common_len == 0 {
                    return None;
                }
                let target_parts = &first[..common_len];
                let rewritten = Self::rewrite_prefix_to_root(expr, target_parts)?;
                let fp = target_parts
                    .iter()
                    .cloned()
                    .fold(FieldPath::root(), |acc, name| acc.push(Field::Name(name)));
                Some((fp, rewritten))
            }
            _ => Some((FieldPath::root(), expr.clone())),
        }
    }

    /// Bind a leaf expression to the path below a dictionary-encoded struct.
    pub(crate) fn rewrap_intermediate(
        leaf_expr: BoundExpression,
        remaining: &[Field],
        dict_dtype: &DType,
    ) -> Option<BoundExpression> {
        let mut sub_expr = BoundExpression::new_root(dict_dtype.clone());
        for rem in remaining {
            let Field::Name(fname) = rem else {
                return None;
            };
            sub_expr = BoundExpression::try_new(GetItem.bind(fname.clone()), [sub_expr]).ok()?;
        }
        leaf_expr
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

    /// Extracts `Some(vec![f_1, ..., f_k])` iff `node` is a pure `GetItem` chain rooted at
    /// `BoundExpression::Root` (`Some(vec![])` when `node.is_root()`).
    pub(crate) fn extract_get_item_chain(node: &BoundExpression) -> Option<Vec<FieldName>> {
        if node.is_root() {
            return Some(Vec::new());
        }
        let fname = node.as_opt::<GetItem>()?;
        if node.children().len() != 1 {
            return None;
        }
        let mut chain = Self::extract_get_item_chain(node.child(0))?;
        chain.push(fname.clone());
        Some(chain)
    }

    fn collect_maximal_root_chains(node: &BoundExpression, out: &mut Vec<Vec<FieldName>>) -> bool {
        if let Some(chain) = Self::extract_get_item_chain(node) {
            if chain.is_empty() {
                return false;
            }
            out.push(chain);
            return true;
        }
        node.children()
            .iter()
            .all(|c| Self::collect_maximal_root_chains(c, out))
    }

    fn rewrite_prefix_to_root(
        expr: &BoundExpression,
        target_parts: &[FieldName],
    ) -> Option<BoundExpression> {
        expr.clone()
            .transform_down(|node| {
                if Self::extract_get_item_chain(&node).as_deref() == Some(target_parts) {
                    return Ok(Transformed::yes(BoundExpression::new_root(
                        node.dtype().clone(),
                    )));
                }
                Ok(Transformed::no(node))
            })
            .ok()
            .map(Transformed::into_inner)
    }

    fn find_root_dtype(expr: &BoundExpression) -> Option<&DType> {
        if expr.is_root() {
            return Some(expr.dtype());
        }
        for child in expr.children() {
            if let Some(dt) = Self::find_root_dtype(child) {
                return Some(dt);
            }
        }
        None
    }

    /// Returns `true` iff every scalar operator inside `expr` is infallible (safe to hoist out of
    /// an `OR` branch without risking spurious runtime errors on unguarded rows).
    #[must_use]
    pub fn is_infallible_expr(expr: &BoundExpression) -> bool {
        let mut ok = true;
        let _ = pre_order_visit_down(expr, |node: &BoundExpression| {
            if let Some(scalar_fn) = node.as_scalar() {
                if scalar_fn.is::<Literal>() || scalar_fn.signature().is_infallible() {
                    return Ok(TraversalOrder::Continue);
                }
                if scalar_fn.is::<Cast>() && !node.children().is_empty() {
                    let from = node.child(0).dtype();
                    let to = node.dtype();
                    let null_safe = to.is_nullable() || !from.is_nullable();
                    if null_safe && cast_is_infallible_for_values(from, to) {
                        return Ok(TraversalOrder::Continue);
                    }
                }
                ok = false;
                return Ok(TraversalOrder::Stop);
            }
            Ok(TraversalOrder::Continue)
        });
        ok
    }

}
