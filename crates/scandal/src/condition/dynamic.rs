//! Snapshot live comparisons at their current values.
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{ScalarFnRef, ScalarFnVTableExt};
use vortex_expr::BoundLambda;
use vortex_expr::bound::{compare_with_mode as bound_cmp_mode, lit as bound_lit};
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder};
use vortex_functions::dynamic::{DynamicComparison, DynamicComparisonExpr};
use vortex_functions::dynamic_expression::{DynamicExpression, input_field_name};
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

use rustc_hash::FxHashMap;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_functions::dynamic_expression::DynamicExpressionOptions;

pub(crate) fn is_dynamic(expr: &BoundExpression) -> bool {
    expr.is::<DynamicComparison>()
        || expr.is::<DynamicExpression>()
        || matches!(expr.as_opt::<ListTransform>(), Some(ListTransformOptions::Bound(lambda)) if is_dynamic(lambda.body()))
        || expr.children().iter().any(is_dynamic)
}

// Vortex caches a source's current expression in the options of each use.
// Give a reader its own caches so a stored body cannot retain an obsolete
// dependency and form an ownership cycle.
pub(super) fn for_reader(expr: BoundExpression) -> VortexResult<BoundExpression> {
    if !is_dynamic(&expr) {
        return Ok(expr);
    }
    expr.transform_down(|node| {
        let function = if let Some(options) = node.as_opt::<DynamicExpression>() {
            DynamicExpression.bind(DynamicExpressionOptions::new(options.source().clone()))
        } else if let Some(ListTransformOptions::Bound(lambda)) = node.as_opt::<ListTransform>() {
            list_transform(lambda, &for_reader(lambda.body().clone())?)?
        } else {
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(BoundExpression::try_new(
            function,
            node.children().iter().cloned(),
        )?))
    })
    .map(Transformed::into_inner)
}

fn list_transform(lambda: &BoundLambda, body: &BoundExpression) -> VortexResult<ScalarFnRef> {
    let function = crate::fields::mask::unbind_lambda(lambda, body)?;
    Ok(ListTransform.bind(ListTransformOptions::Lambda(function)))
}

/// Freeze every live input, including those supplied by another source.
pub fn snapshot_dynamic_expr(expr: &BoundExpression) -> VortexResult<BoundExpression> {
    Snapshot::default().freeze(expr)
}

struct Body {
    generation: u64,
    scope: DType,
    expr: Option<VortexResult<BoundExpression>>,
}

/// Sources name values independently of the operators and arguments at their uses.
/// A missing map value marks a predicate being walked, so cycles fail closed.
#[derive(Default)]
pub(crate) struct Snapshot {
    predicates: FxHashMap<DynamicExpressionOptions, Body>,
    values: FxHashMap<DynamicComparisonExpr, Option<Scalar>>,
}

impl Snapshot {
    // Dependencies include the predicates returned by another source. A new
    // predicate can replace them all. Unversioned comparisons supply their
    // own scalar as a version, so reuse that reading when rebuilding.
    pub(super) fn update(&self) -> Option<Self> {
        if self
            .predicates
            .iter()
            .any(|(s, b)| s.source().generation() != b.generation)
        {
            return Some(Self::default());
        }
        let mut changed = false;
        let mut values = smallvec::SmallVec::<[_; 2]>::new();
        for (cmp, old) in &self.values {
            let value = cmp.scalar();
            changed |= value != *old;
            values.push((cmp, value));
        }
        changed.then(|| Self {
            values: values.into_iter().map(|(k, v)| (k.clone(), v)).collect(),
            ..Self::default()
        })
    }

    pub(super) fn advice(&mut self, expr: &BoundExpression) -> BoundExpression {
        #[cfg(test)]
        super::tests::REBUILDS.set(super::tests::REBUILDS.get() + 1);
        self.node(expr, true)
            .map(super::decimal::lower)
            .unwrap_or_else(|_| bound_lit(true))
    }

    pub(crate) fn freeze(&mut self, expr: &BoundExpression) -> VortexResult<BoundExpression> {
        if !is_dynamic(expr) {
            return Ok(expr.clone());
        }
        self.node(expr, false)
    }

    fn node(&mut self, node: &BoundExpression, advice: bool) -> VortexResult<BoundExpression> {
        let children = node
            .children()
            .iter()
            .map(|child| self.node(child, advice))
            .collect::<VortexResult<Vec<_>>>()?;
        if let Some(cmp) = node.as_opt::<DynamicComparison>() {
            let Some(value) = self
                .values
                .entry(
                    cmp.with_operator(CompareOperator::Eq, false)
                        .with_compare_mode(CompareMode::TOTAL_ORDER),
                )
                .or_insert_with(|| cmp.scalar())
                .clone()
            else {
                vortex_ensure!(!advice, "no comparison bound");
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
            // A source can simplify its body using the input types. Bind against
            // nullable fields before substituting the arguments at each use.
            let names: FieldNames = (0..children.len()).map(input_field_name).collect();
            let types: Vec<_> = children.iter().map(|c| c.dtype().as_nullable()).collect();
            let scope = DType::Struct(StructFields::new(names, types), Nullability::NonNullable);
            let body = self
                .predicates
                .entry(source.clone())
                .or_insert_with(|| Body {
                    generation: source.source().generation(),
                    expr: Some(source.current(&scope)),
                    scope: scope.clone(),
                });
            vortex_ensure!(body.scope == scope, "incompatible dynamic inputs");
            let raw = body
                .expr
                .take()
                .ok_or_else(|| vortex_err!("recursive dynamic predicate"))?;
            let frozen = match &raw {
                Ok(expr) => self.node(expr, advice),
                Err(e) => Err(e.clone()),
            };
            self.predicates.get_mut(source).unwrap().expr = Some(raw);
            let predicate = frozen?;
            let result = predicate
                .transform_down(|sub| {
                    if let Some((name, parent)) = crate::plan::field_step(&sub)
                        && parent.is_root()
                        && let Ok(i) = name.as_ref().parse::<usize>()
                        && let Some(arg) = children.get(i)
                    {
                        vortex_ensure!(
                            sub.dtype().eq_ignore_nullability(arg.dtype()),
                            "incompatible dynamic inputs"
                        );
                        return Ok(Transformed {
                            order: TraversalOrder::Skip,
                            ..Transformed::yes(arg.clone())
                        });
                    }
                    vortex_ensure!(!sub.is_root(), "unbound dynamic predicate input");
                    Ok(Transformed::no(sub))
                })?
                .into_inner()
                .optimize_recursive()?;
            return Ok(if !advice && result.dtype() != node.dtype() {
                vortex_expr::bound::cast(result, node.dtype().clone())
            } else {
                result
            });
        }
        if let Some(ListTransformOptions::Bound(lambda)) = node.as_opt::<ListTransform>() {
            let body = self.node(lambda.body(), advice)?;
            return BoundExpression::try_new(list_transform(lambda, &body)?, children);
        }
        if children.is_empty() {
            return Ok(node.clone());
        }
        node.clone().with_children(children)
    }
}
