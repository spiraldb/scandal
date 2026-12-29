//! Snapshot live comparisons at their current values.
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_expr::bound::{compare_with_mode as bound_cmp_mode, lit as bound_lit};
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder};
use vortex_functions::dynamic::{DynamicComparison, DynamicComparisonExpr};
use vortex_functions::dynamic_expression::{DynamicExpression, input_field_name};
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

use std::sync::Arc;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_functions::dynamic_expression::DynamicExpressionSource;

pub(crate) fn is_dynamic(expr: &BoundExpression) -> bool {
    expr.is::<DynamicComparison>()
        || expr.is::<DynamicExpression>()
        || matches!(expr.as_opt::<ListTransform>(), Some(ListTransformOptions::Bound(lambda)) if is_dynamic(lambda.body()))
        || expr.children().iter().any(is_dynamic)
}

/// Freeze every live input, including those supplied by another source.
pub fn snapshot_dynamic_expr(expr: &BoundExpression) -> VortexResult<BoundExpression> {
    Snapshot::default().freeze(expr)
}

pub(super) fn advice(expr: &BoundExpression) -> VortexResult<BoundExpression> {
    Snapshot {
        advice: true,
        ..Default::default()
    }
    .freeze(expr)
}

struct Predicate {
    source: Arc<dyn DynamicExpressionSource>,
    scope: DType,
    // None while walking the predicate supplied by this source.
    body: Option<BoundExpression>,
}

#[derive(Default)]
pub(crate) struct Snapshot {
    advice: bool,
    predicates: Vec<Predicate>,
    values: rustc_hash::FxHashMap<DynamicComparisonExpr, Option<Scalar>>,
}

impl Snapshot {
    pub(crate) fn freeze(&mut self, expr: &BoundExpression) -> VortexResult<BoundExpression> {
        if !is_dynamic(expr) {
            return Ok(expr.clone());
        }
        self.node(expr)
    }

    fn node(&mut self, node: &BoundExpression) -> VortexResult<BoundExpression> {
        let children = node
            .children()
            .iter()
            .map(|child| self.node(child))
            .collect::<VortexResult<Vec<_>>>()?;
        if let Some(cmp) = node.as_opt::<DynamicComparison>() {
            let Some(value) = self
                .values
                .entry(cmp.clone())
                .or_insert_with(|| cmp.scalar())
                .clone()
            else {
                vortex_ensure!(!self.advice, "no comparison bound");
                return Ok(bound_lit(Scalar::bool(
                    cmp.default(),
                    node.dtype().nullability(),
                )));
            };
            return Ok(bound_cmp_mode(
                cmp.operator(),
                cmp.compare_mode(),
                children[0].clone(),
                bound_lit(value),
            ));
        }
        if let Some(source) = node.as_opt::<DynamicExpression>() {
            let names: FieldNames = (0..children.len()).map(input_field_name).collect();
            let types: Vec<_> = children.iter().map(|c| c.dtype().clone()).collect();
            let scope = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
            // Freeze in the source's scope before substituting each use's arguments.
            let mut body = None;
            for predicate in &self.predicates {
                if Arc::ptr_eq(&predicate.source, source.source()) {
                    vortex_ensure!(predicate.body.is_some(), "recursive dynamic predicate");
                    if predicate.scope == scope {
                        body = predicate.body.clone();
                    }
                }
            }
            let predicate = if let Some(body) = body {
                body
            } else {
                let index = self.predicates.len();
                let current = source.current(&scope)?;
                self.predicates.push(Predicate {
                    source: source.source().clone(),
                    scope,
                    body: None,
                });
                let body = self.node(&current)?.optimize_recursive()?;
                self.predicates[index].body = Some(body.clone());
                body
            };
            let result = predicate
                .transform_down(|sub| {
                    if let Some((name, parent)) = crate::plan::field_step(&sub)
                        && parent.is_root()
                        && let Ok(i) = name.as_ref().parse::<usize>()
                        && let Some(arg) = children.get(i)
                    {
                        return Ok(Transformed {
                            order: TraversalOrder::Skip,
                            ..Transformed::yes(arg.clone())
                        });
                    }
                    vortex_ensure!(!sub.is_root(), "unbound dynamic predicate input");
                    Ok(Transformed::no(sub))
                })?
                .into_inner();
            return Ok(if !self.advice && result.dtype() != node.dtype() {
                vortex_expr::bound::cast(result, node.dtype().clone())
            } else {
                result
            });
        }
        if let Some(ListTransformOptions::Bound(lambda)) = node.as_opt::<ListTransform>() {
            let body = self.node(lambda.body())?;
            let function = crate::fields::mask::unbind_lambda(lambda, &body)?;
            return BoundExpression::try_new(
                ListTransform.bind(ListTransformOptions::Lambda(function)),
                children,
            );
        }
        if children.is_empty() {
            return Ok(node.clone());
        }
        node.clone().with_children(children)
    }
}
